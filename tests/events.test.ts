import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrRedisError, SwrTimeoutError, SwrWriteBatch, type SwrEvent } from '../src/index.ts'
import { createRedisKeys } from '../src/keys.ts'
import { DEFAULTS } from '../src/options.ts'
import { createFakeRedis } from './fake-redis.ts'
import { tick, useRedisClock } from './helpers/clock.ts'
import { createTestClient } from './helpers/client.ts'
import { recordEvents } from './helpers/events.ts'

const { lock: toLockKey } = createRedisKeys(DEFAULTS.prefix)

test('Events: each call reports one get and each source call one fetch, stamped with the cache name', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  const { events, labels, onEvent } = recordEvents()
  const swr = createTestClient({
    redis,
    memory: true,
    runtime: 'serverless',
    onEvent,
  })
  const named = swr.cache({
    name: 'users',
    key: (id: string) => `u:${id}`,
    ttl: 5,
    fetch: async (id) => id,
  })
  const unnamed = swr.cache({ key: 'plain', fetch: async () => 'ok' })

  await named.get('1')
  await named.get('1')
  await named.get('1', { memory: false })
  redis.advanceTime(6000)
  await named.get('1', { memory: false })
  await unnamed.get()

  assert.deepEqual(labels(), [
    'fetch:miss:ok',
    'get:fetch',
    'get:memory',
    'get:redis',
    'fetch:stale:ok',
    'get:fetch',
    'fetch:miss:ok',
    'get:fetch',
  ])
  assert.deepEqual(
    events.map((e) => [e.cache, e.key]),
    [...Array(6).fill(['users', 'u:1']), [undefined, 'plain'], [undefined, 'plain']],
  )
  assert.deepEqual(events[0], {
    type: 'fetch',
    cache: 'users',
    key: 'u:1',
    durationMs: 0,
    trigger: 'miss',
    direct: false,
    ok: true,
  })
  assert.deepEqual(events[1], {
    type: 'get',
    cache: 'users',
    key: 'u:1',
    durationMs: 0,
    ok: true,
    source: 'fetch',
    stale: false,
  })
})

test('Events: failures', { timeout: 5000 }, async (t) => {
  const record = async (
    run: (
      redis: ReturnType<typeof createFakeRedis>,
      onEvent: (e: SwrEvent) => void,
    ) => Promise<unknown>,
  ) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    const recorder = recordEvents()
    await run(redis, recorder.onEvent)
    return recorder
  }
  const failing = () => {
    throw new Error('boom')
  }

  // With staleWait 0 the caller gets stale data first and the refresh reports its failure when it
  // settles.
  const failure = new Error('transient')
  const stale = await record(async (redis, onEvent) => {
    const swr = createTestClient({ redis, onEvent })
    const cache = swr.cache<string>({
      key: 'k',
      ttl: 1,
      fetch: async () => {
        throw failure
      },
    })
    await cache.set(undefined, 'stale')
    redis.advanceTime(1500)
    assert.equal(await cache.get(), 'stale')
    await swr.drain()
  })
  // A microtask-fast failure can settle before the caller returns.
  assert.deepEqual(stale.labels().sort(), ['fetch:stale:failed', 'get:redis:stale'])
  const fetch = stale.events.find((e) => e.type === 'fetch')
  assert.equal(fetch && !fetch.ok && fetch.err, failure)

  // A fetchTimeout fails the fetch. Only a caller without stale data fails too.
  t.mock.timers.enable({ apis: ['setTimeout'] })
  for (const [phase, expected] of [
    ['cold', ['fetch:miss:failed', 'get:failed']],
    ['stale', ['fetch:stale:failed', 'get:redis:stale']],
  ] as const) {
    const { events, labels } = await record(async (redis, onEvent) => {
      const entered = Promise.withResolvers<void>()
      const swr = createTestClient({ redis, onEvent, fetchTimeout: 1 })
      const cache = swr.cache<string>({
        key: 'k',
        ttl: 1,
        fetch: (_ctx, { signal }) => {
          entered.resolve()
          return new Promise((_resolve, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason))
          })
        },
      })
      if (phase === 'stale') {
        await cache.set(undefined, 'stale')
        redis.advanceTime(1500)
      }
      const result =
        phase === 'cold'
          ? assert.rejects(cache.get(), SwrTimeoutError)
          : cache.get().then((value) => assert.equal(value, 'stale'))
      await entered.promise
      await tick(t, redis, 1000)
      await result
      await swr.drain()
    })
    assert.deepEqual(labels().sort(), expected)
    for (const event of events) {
      if (event.type === 'get' && event.ok) continue
      assert.ok('err' in event && event.err instanceof SwrTimeoutError, phase)
      assert.equal(event.err.phase, 'fetch')
    }
  }
  t.mock.timers.reset()

  const lost = await record((redis, onEvent) => {
    redis.swrCommitAndRelease = async () => '0'
    return createTestClient({ redis, onEvent })
      .cache({ key: 'k', fetch: async () => 'v' })
      .get()
  })
  assert.deepEqual(lost.labels(), ['fetch:miss:ok', 'error:lock_lost', 'get:fetch'])
  assert.deepEqual(lost.events[1], { type: 'error', reason: 'lock_lost', key: 'k' })

  for (const failureStrategy of ['availability', 'protect-source'] as const) {
    // A failed commit falls back to the fetched value under either strategy. No secondary is sent.
    const { labels } = await record(async (redis, onEvent) => {
      redis.swrCommitAndRelease = async () => failing()
      const cache = createTestClient({ redis, onEvent, failureStrategy }).cache({
        key: 'p',
        fetch: async () =>
          new SwrWriteBatch({
            primary: 'v',
            secondary: [
              { key: 's1', value: 1 },
              { key: 's2', value: 2 },
            ],
          }),
      })
      assert.equal(await cache.get(), 'v')
    })
    assert.deepEqual(labels(), ['fetch:miss:ok', 'error:redis', 'get:fetch'], failureStrategy)
  }

  // A Redis read failure is reported, then falls back to a direct fetch or, under protect-source,
  // fails the call.
  for (const [failureStrategy, expected] of [
    ['availability', ['error:redis', 'fetch:miss:direct:ok', 'get:direct']],
    ['protect-source', ['error:redis', 'get:failed']],
  ] as const) {
    const { events, labels } = await record(async (redis, onEvent) => {
      redis.getBuffer = async () => failing()
      const cache = createTestClient({ redis, onEvent, failureStrategy }).cache({
        key: 'k',
        fetch: async () => 'v',
      })
      if (failureStrategy === 'availability') assert.equal(await cache.get(), 'v')
      else await assert.rejects(cache.get(), SwrRedisError)
    })
    assert.deepEqual(labels(), expected, failureStrategy)
    if (failureStrategy === 'protect-source') {
      const get = events[1]
      assert.ok(get?.type === 'get' && !get.ok && get.err instanceof SwrRedisError)
    }
  }
})

test('Events: observer failures are isolated', async () => {
  // Sync throws and async rejections never reach the cache or leak unhandled rejections.
  const redis = createFakeRedis(1000)
  redis.swrCommitAndRelease = async () => {
    throw new Error('commit failed')
  }
  const throwing = createTestClient({
    redis,
    onEvent: (event) => {
      if (event.type === 'fetch') throw new Error('sync boom')
      return Promise.reject(new Error('async boom')) as unknown as void
    },
  }).cache({ key: 'isolated', fetch: async () => 'value' })
  assert.equal(await throwing.get(), 'value')
  assert.equal(await redis.get(toLockKey('isolated')), null)
  await new Promise<void>((resolve) => setImmediate(resolve))
})

test('Events: heartbeat renewal failures report Redis errors stamped with key and cache', async () => {
  const redis = createFakeRedis()
  const failure = new Error('renew failed')
  redis.swrExtendLock = async () => {
    throw failure
  }
  const { events, onEvent } = recordEvents()
  const cache = createTestClient({ redis, onEvent, lockTtl: 0.02 }).cache({
    name: 'slow',
    key: 'renew',
    fetch: async () => {
      await new Promise((resolve) => setTimeout(resolve, 60))
      return 'v'
    },
  })
  assert.equal(await cache.get(), 'v')
  const errors = events.filter((e) => e.type === 'error')
  const renewals = errors.filter((e) => e.reason === 'redis')
  assert.ok(renewals.length >= 1)
  for (const event of renewals) {
    assert.deepEqual(event, {
      type: 'error',
      reason: 'redis',
      cache: 'slow',
      key: 'renew',
      err: failure,
    })
  }
  // Without renewals the short lock expires before the commit, which is rejected.
  assert.deepEqual(errors.at(-1), {
    type: 'error',
    reason: 'lock_lost',
    cache: 'slow',
    key: 'renew',
  })
})
