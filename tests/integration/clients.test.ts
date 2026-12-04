import test from 'node:test'
import assert from 'node:assert/strict'
import { setTimeout } from 'node:timers/promises'
import { SwrNoCache, type SwrEvent } from '../../src/index.ts'
import { createRedisKeys } from '../../src/keys.ts'
import { DEFAULTS } from '../../src/options.ts'
import { createTestClient } from '../helpers/client.ts'
import {
  connectNodeRedis,
  connectRedis,
  integrationClients,
  uniquePrefix,
} from '../helpers/redis.ts'

const { lock: toLockKey } = createRedisKeys(DEFAULTS.prefix)

for (const [client, connect] of integrationClients) {
  test(
    `Integration (${client}): cache scripts recover after SCRIPT FLUSH`,
    { timeout: 5000 },
    async (t) => {
      const observer = await connectRedis(t)
      if (!observer) return
      const redis = await connect(t, uniquePrefix('script-flush'))
      if (!redis) return

      let waiting = Promise.withResolvers<void>()
      const fetched: string[] = []
      const cache = createTestClient({
        redis,
        pollInterval: 0.005,
        onEvent: (event) => {
          if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
        },
      }).cache({
        key: (id: string) => `flush:${id}`,
        memory: false,
        fetch: async (id) => {
          fetched.push(id)
          return id.startsWith('skip') ? new SwrNoCache(`value-${id}`) : `value-${id}`
        },
      })

      // Acquire, commit, release, wait snapshot, and set-and-clear, each run once per round.
      const round = async (n: number) => {
        assert.equal(await cache.get(`fetch${n}`), `value-fetch${n}`)
        assert.equal(await cache.get(`fetch${n}`), `value-fetch${n}`)
        assert.equal(await cache.get(`skip${n}`), `value-skip${n}`)
        waiting = Promise.withResolvers<void>()
        await redis.set(toLockKey(cache.key(`wait${n}`)), Buffer.from('other-owner'))
        const pending = cache.get(`wait${n}`)
        await waiting.promise
        await cache.set(`wait${n}`, 'committed')
        assert.equal(await pending, 'committed')
        await cache.invalidate(`fetch${n}`)
        assert.equal(await cache.get(`fetch${n}`), `value-fetch${n}`)
      }

      await round(1)
      assert.equal(await observer.script('FLUSH'), 'OK')
      await round(2)
      assert.deepEqual(fetched, ['fetch1', 'skip1', 'fetch1', 'fetch2', 'skip2', 'fetch2'])
    },
  )
}

for (const [holder, waiter] of [
  ['ioredis', 'node-redis'],
  ['node-redis', 'ioredis'],
] as const) {
  test(
    `Integration: ${holder} fetches once while ${waiter} with the same keyPrefix waits for its value`,
    { timeout: 5000 },
    async (t) => {
      const keyPrefix = uniquePrefix('mixed-client')
      const ioredis = await connectRedis(t, { keyPrefix })
      if (!ioredis) return
      const nodeRedis = await connectNodeRedis(t, { keyPrefix })
      if (!nodeRedis) return
      const clients = { ioredis, 'node-redis': nodeRedis.client }

      const prefix = uniquePrefix('mixed')
      const fetchStarted = Promise.withResolvers<void>()
      const waiting = Promise.withResolvers<void>()
      let fetches = 0
      const holding = createTestClient({ redis: clients[holder], prefix, ttl: 5 }).cache({
        key: 'shared',
        fetch: async () => {
          fetches++
          fetchStarted.resolve()
          await waiting.promise
          return { from: holder }
        },
      })
      const waitingCache = createTestClient({
        redis: clients[waiter],
        prefix,
        ttl: 5,
        pollInterval: 0.005,
        onEvent: (event: SwrEvent) => {
          if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
        },
      }).cache({
        key: 'shared',
        fetch: async () => assert.fail('the waiter must not fetch'),
      })

      const held = holding.get()
      await fetchStarted.promise
      const [heldValue, waitedValue] = await Promise.all([held, waitingCache.get()])

      assert.deepEqual(heldValue, { from: holder })
      assert.deepEqual(waitedValue, { from: holder })
      assert.equal(fetches, 1)
      const keys = createRedisKeys(prefix)
      assert.ok(await ioredis.getBuffer(keys.data('shared')))
      assert.equal(await ioredis.get(keys.lock('shared')), null)
    },
  )
}

test(
  'Integration (ioredis): clients with enableAutoPipelining coordinate gets, sets, and invalidations',
  { timeout: 5000 },
  async (t) => {
    const redis = await connectRedis(t, {
      keyPrefix: uniquePrefix('auto-pipelining'),
      enableAutoPipelining: true,
    })
    if (!redis) return

    const fetches = new Map<string, number>()
    const options = { redis, ttl: 5, pollInterval: 0.005 }
    const cacheOptions = {
      key: (id: string) => `auto:${id}`,
      memory: false as const,
      fetch: async (id: string) => {
        fetches.set(id, (fetches.get(id) ?? 0) + 1)
        await setTimeout(20)
        return `value-${id}`
      },
    }
    const swrB = createTestClient(options)
    const a = createTestClient(options).cache(cacheOptions)
    const b = swrB.cache(cacheOptions)
    const ids = ['1', '2', '3', '4']

    const results = await Promise.all(
      Array.from({ length: 40 }, (_, i) => (i % 2 === 0 ? a : b).get(ids[i % ids.length]!)),
    )
    assert.deepEqual(
      results,
      Array.from({ length: 40 }, (_, i) => `value-${ids[i % ids.length]}`),
    )
    assert.deepEqual([...fetches.values()], [1, 1, 1, 1])

    await Promise.all([a.set('1', 'set-1'), b.set('2', 'set-2')])
    assert.deepEqual(await Promise.all([b.get('1'), a.get('2')]), ['set-1', 'set-2'])

    await Promise.all([a.invalidate('1'), swrB.invalidateKeys([b.key('2'), b.key('3')])])
    assert.deepEqual(await Promise.all(ids.map((id) => b.get(id))), [
      'value-1',
      'value-2',
      'value-3',
      'value-4',
    ])
    assert.deepEqual(Object.fromEntries(fetches), { 1: 2, 2: 2, 3: 2, 4: 1 })
  },
)
