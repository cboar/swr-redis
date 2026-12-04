import { integrationClients, uniquePrefix } from '../helpers/redis.ts'
import { createRedisKeys } from '../../src/keys.ts'
import { COOLDOWN_MARKER } from '../../src/lock.ts'
import { DEFAULTS } from '../../src/options.ts'
import test from 'node:test'
import assert from 'node:assert/strict'
import { encodeEnvelope } from '../helpers/envelope.ts'
import { busyAcquires } from '../helpers/acquire.ts'
import { createTestClient } from '../helpers/client.ts'
import { recordEvents } from '../helpers/events.ts'

const { data: toDataKey, lock: toLockKey } = createRedisKeys(DEFAULTS.prefix)

for (const [client, connect] of integrationClients) {
  test(
    `Integration (${client}): cache coordinates 50 simultaneous cold misses with real Redis`,
    { timeout: 5000 },
    async (t) => {
      const redis = await connect(t, uniquePrefix('concurrency'))
      if (!redis) return
      const testId = 'shared'
      let upstreamFetchCount = 0
      let allWaiting: Promise<void> | undefined
      const options = { redis, ttl: 5, stale: 25, pollInterval: 0.015 }
      const fetchValue = async (id: string) => {
        upstreamFetchCount++
        await allWaiting
        return `data-for-${id}-fetch-${upstreamFetchCount}`
      }

      const workerA = createTestClient(options).cache({
        key: (id: string) => `stress:${id}`,
        fetch: fetchValue,
      })
      const workerB = createTestClient(options).cache({
        key: (id: string) => `stress:${id}`,
        fetch: fetchValue,
      })
      // Both clients share the connection, so its replies count every waiter.
      allWaiting = busyAcquires(redis, 49)

      const testKey = workerA.key(String(testId))
      const promises = Array.from({ length: 50 }, (_, index) =>
        (index % 2 === 0 ? workerA : workerB).get(String(testId)),
      )
      const results = await Promise.all(promises)

      assert.equal(results.length, 50)
      for (const result of results) {
        assert.equal(result, `data-for-${testId}-fetch-1`)
      }

      assert.equal(upstreamFetchCount, 1)
      assert.equal(await redis.get(toLockKey(testKey)), null)
    },
  )

  for (const phase of ['cold', 'stale'] as const) {
    test(
      `Integration (${client}): a failed ${phase} fetch leaves a cooldown marker that another process ${phase === 'cold' ? 'waits out before the next attempt' : 'answers with stale data'}`,
      { timeout: 5000 },
      async (t) => {
        const redis = await connect(t, uniquePrefix('cooldown'))
        if (!redis) return
        const lockKey = toLockKey('cooling')
        if (phase === 'stale') {
          const now = Date.now()
          const timing = {
            cachedAtMs: now - 2000,
            freshUntilMs: now - 1000,
            expiresAtMs: now + 60_000,
          }
          await redis.set(toDataKey('cooling'), encodeEnvelope({ value: 'stale', ...timing }))
        }
        const failure = new Error('source down')
        const { events, labels, onEvent } = recordEvents()
        // The stale phase never waits for expiry; the cold phase waits it out once.
        const cooldownMs = phase === 'cold' ? 1000 : 5000
        const options = {
          redis,
          failureCooldown: cooldownMs / 1000,
          pollInterval: 0.015,
          staleWait: Infinity,
        }
        const failingSwr = createTestClient(options)
        const failing = failingSwr.cache({
          key: 'cooling',
          fetch: async () => {
            throw failure
          },
        })
        let fetches = 0
        const other = createTestClient({ ...options, onEvent }).cache({
          key: 'cooling',
          fetch: async () => {
            fetches++
            return 'recovered'
          },
        })

        if (phase === 'cold') await assert.rejects(failing.get(), (err) => err === failure)
        else {
          // An attached winner serves stale data after its refresh fails.
          assert.equal(await failing.get(), 'stale')
          await failingSwr.drain()
        }
        assert.equal(await redis.get(lockKey), COOLDOWN_MARKER)
        const pttl = await redis.pttl(lockKey)
        assert.ok(
          pttl > 0 && pttl <= cooldownMs,
          `expected the marker to expire within ${cooldownMs}ms, got ${pttl}`,
        )

        if (phase === 'cold') {
          // The other process waits out the marker, then fetches as a cold caller.
          assert.equal(await other.get(), 'recovered')
          assert.deepEqual(labels(), ['fetch:miss:ok', 'get:fetch'])
          const get = events[1]
          assert.ok(get?.type === 'get' && get.durationMs >= pttl / 2, 'waited out the marker')
          assert.equal(fetches, 1)
          assert.equal(await redis.get(lockKey), null)
        } else {
          assert.equal(await other.get(), 'stale')
          assert.equal(fetches, 0)
          assert.equal(await redis.get(lockKey), COOLDOWN_MARKER)
        }
      },
    )
  }
}
