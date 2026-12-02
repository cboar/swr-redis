import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrWriteBatch } from '../../src/index.ts'
import { createRedisKeys } from '../../src/keys.ts'
import { connectRedis, uniquePrefix } from '../helpers/redis.ts'
import { createTestClient } from '../helpers/client.ts'

test(
  'Integration: ioredis keyPrefix applies to data keys, lock keys, batch commits, polling, and invalidation',
  { timeout: 5000 },
  async (t) => {
    const keyPrefix = uniquePrefix('it-prefix')
    const swrPrefix = uniquePrefix('tenant-a')
    const { data: dataKey, lock: lockKey } = createRedisKeys(swrPrefix)
    const observer = await connectRedis(t)
    if (!observer) return
    const redis = await connectRedis(t, { keyPrefix })
    if (!redis) return

    const waiting = Promise.withResolvers<void>()
    const swr = createTestClient({
      redis,
      prefix: swrPrefix,
      ttl: 30,
      pollInterval: 0.005,
      onEvent: (event) => {
        if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
      },
    })
    let fetches = 0
    const orders = swr.cache({
      key: (id: string) => `order${id}`,
      fetch: async () => {
        fetches++
        return new SwrWriteBatch({
          primary: 'primary',
          secondary: [{ key: 'order:next', value: 'next', ttl: 60 }],
        })
      },
    })

    assert.equal(await orders.get(''), 'primary')
    assert.equal(await orders.get(':next'), 'next')
    assert.equal(fetches, 1)
    assert.ok(await observer.getBuffer(`${keyPrefix}${dataKey('order')}`))
    assert.ok(await observer.getBuffer(`${keyPrefix}${dataKey('order:next')}`))
    assert.equal(await observer.getBuffer(dataKey('order')), null)
    assert.equal(await observer.get(`${keyPrefix}${lockKey('order')}`), null)
    const nextTtl = await observer.ttl(`${keyPrefix}${dataKey('order:next')}`)
    // 60s fresh plus the primary's resolved stale window (30 * 4).
    assert.ok(nextTtl > 170 && nextTtl <= 180, `Expected ~180s, got ${nextTtl}`)

    // `SWR2:?:<ns>:*` matches one namespace's data and lock keys, and no other namespace's.
    await createTestClient({ redis, prefix: uniquePrefix('tenant-b') })
      .cache({ key: 'order', fetch: async () => 'other tenant' })
      .get()
    await observer.set(`${keyPrefix}${lockKey('order')}`, 'other-owner', 'PX', 5000)
    const ns = Buffer.from(swrPrefix).toString('base64url')
    assert.deepEqual(
      (await observer.keys(`${keyPrefix}SWR2:?:${ns}:*`)).sort(),
      [dataKey('order'), dataKey('order:next'), lockKey('order')].map((k) => keyPrefix + k).sort(),
    )
    await observer.unlink(`${keyPrefix}${lockKey('order')}`)

    // A waiter polls the prefixed data and lock keys with one script and resolves on commit.
    await observer.set(`${keyPrefix}${lockKey('polled')}`, 'other-owner', 'PX', 5000)
    const polled = swr.cache<string>({
      key: 'polled',
      fetch: async () => assert.fail('waiter must not fetch'),
    })
    const pending = polled.get()
    await waiting.promise
    await polled.set(undefined, 'committed')
    assert.equal(await pending, 'committed')

    // invalidate and invalidateKeys unlink the prefixed data and lock keys.
    await observer.set(`${keyPrefix}${lockKey('order')}`, 'other-owner', 'PX', 5000)
    await orders.invalidate('')
    assert.equal(await observer.getBuffer(`${keyPrefix}${dataKey('order')}`), null)
    assert.equal(await observer.get(`${keyPrefix}${lockKey('order')}`), null)
    assert.ok(await observer.getBuffer(`${keyPrefix}${dataKey('order:next')}`))
    await swr.invalidateKeys(['order:next', 'polled'])
    for (const key of ['order:next', 'polled']) {
      assert.equal(await observer.getBuffer(`${keyPrefix}${dataKey(key)}`), null)
    }
    assert.deepEqual(await observer.keys(`${keyPrefix}SWR2:?:${ns}:*`), [])
    assert.equal(await orders.get(''), 'primary')
    assert.equal(fetches, 2)
  },
)
