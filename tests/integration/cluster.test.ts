import test, { type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { Cluster } from 'ioredis'
import { createCluster } from 'redis'
import { SwrNoCache, SwrWriteBatch, type SwrEvent } from '../../src/index.ts'
import { createRedisKeys } from '../../src/keys.ts'
import { createTestClient } from '../helpers/client.ts'
import { uniquePrefix } from '../helpers/redis.ts'

const host = process.env.REDIS_HOST || '127.0.0.1'
const port = Number(process.env.REDIS_CLUSTER_PORT)

async function connectIoredis(t: TestContext, keyPrefix?: string) {
  const cluster = new Cluster([{ host, port }], {
    lazyConnect: true,
    enableAutoPipelining: true,
    clusterRetryStrategy: () => null,
    ...(keyPrefix && { keyPrefix }),
  })
  cluster.on('error', () => {})
  t.after(() => cluster.disconnect())
  await cluster.connect()
  return cluster
}

const clusters = [
  ['ioredis', connectIoredis],
  [
    'node-redis',
    async (t: TestContext, keyPrefix: string) => {
      const cluster = createCluster({ rootNodes: [{ socket: { host, port } }], keyPrefix })
      cluster.on('error', () => {})
      t.after(() => cluster.destroy())
      await cluster.connect()
      return cluster
    },
  ],
] as const

for (const [label, connect] of clusters) {
  test(
    `Integration (${label} Cluster): scripts and multi-key writes route by slot`,
    { skip: !port && 'set REDIS_CLUSTER_PORT to run Cluster coverage', timeout: 5000 },
    async (t) => {
      const keyPrefix = uniquePrefix('cluster-client')
      const redis = await connect(t, keyPrefix)
      const observer = await connectIoredis(t)
      const prefix = uniquePrefix('cluster')
      const { data: dataKey } = createRedisKeys(prefix)
      // A leading `}` would leave an empty hash tag if the tag started at the key.
      const ids = ['}a', '{b}', 'c', 'd', 'e', 'f']
      const key = (id: string) => id
      const fetched: string[] = []
      const errors: string[] = []
      const waiting = Promise.withResolvers<void>()
      const swr = createTestClient({
        redis,
        prefix,
        ttl: 5,
        pollInterval: 0.005,
        onEvent: (event: SwrEvent) => {
          if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
          if (event.type === 'error') errors.push(event.reason)
        },
      })
      const cache = swr.cache({
        key,
        memory: false,
        fetch: async (id) => {
          fetched.push(id)
          if (id === 'skip') return new SwrNoCache('skipped')
          if (id !== 'batch') return `value-${id}`
          return new SwrWriteBatch({
            primary: 'batch',
            secondary: ids.map((other) => ({ key: key(other), value: `batch-${other}` })),
          })
        },
      })

      // The secondaries land in several slots, so reading them back proves each SET was routed.
      assert.equal(await cache.get('batch'), 'batch')
      assert.deepEqual(
        await Promise.all(ids.map((id) => cache.get(id))),
        ids.map((id) => `batch-${id}`),
      )
      // The client keyPrefix applies exactly once on every node.
      for (const id of ids) {
        assert.equal(await observer.exists(keyPrefix + dataKey(id)), 1)
        assert.equal(await observer.exists(dataKey(id)), 0)
      }
      assert.equal(await cache.get('skip'), 'skipped')

      // A second client holds the lock until this one is waiting on it.
      const fetchStarted = Promise.withResolvers<void>()
      const holder = createTestClient({ redis, prefix, ttl: 5 }).cache({
        key,
        memory: false,
        fetch: async () => {
          fetchStarted.resolve()
          await waiting.promise
          return 'held'
        },
      })
      const held = holder.get('wait')
      await fetchStarted.promise
      assert.deepEqual(await Promise.all([held, cache.get('wait')]), ['held', 'held'])
      await cache.set('wait', 'set')
      assert.equal(await cache.get('wait'), 'set')

      await swr.invalidateKeys(ids.map(key))
      assert.deepEqual(
        await Promise.all(ids.map((id) => cache.get(id))),
        ids.map((id) => `value-${id}`),
      )
      assert.deepEqual(fetched.sort(), ['batch', 'skip', ...ids].sort())
      await swr.drain()
      assert.deepEqual(errors, [])
    },
  )
}
