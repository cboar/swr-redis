import test from 'node:test'
import { getEventListeners } from 'node:events'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { pollDelayMs } from '../src/timing.ts'
import { createRedisKeys } from '../src/keys.ts'
import { DEFAULTS } from '../src/options.ts'
import { SwrTimeoutError, type SwrEvent } from '../src/index.ts'
import { encodeEnvelope } from './helpers/envelope.ts'
import { holdLock, interceptAcquire } from './helpers/acquire.ts'
import { interceptPoll, pollReply } from './helpers/poll.ts'
import { COOLDOWN_MARKER } from '../src/lock.ts'
import { createFakeRedis } from './fake-redis.ts'
import { tick, useRedisClock } from './helpers/clock.ts'
import { createTestClient } from './helpers/client.ts'

const { data: dataKey, lock: lockKey } = createRedisKeys(DEFAULTS.prefix)
const envelope = (value: string | null, freshUntilMs: number, expiresAtMs = 10_000) =>
  encodeEnvelope({ value, cachedAtMs: 1000, freshUntilMs, expiresAtMs })

test('pollDelayMs: adds up to 30% jitter and never sleeps past the remaining wait budget', (t) => {
  let random = 0
  t.mock.method(Math, 'random', () => random)
  assert.equal(pollDelayMs(100, 1000, 0), 100)
  random = 0.999999
  assert.equal(pollDelayMs(100, 1000, 0), 130)
  assert.equal(pollDelayMs(100, 1000, 950), 50)
  assert.equal(pollDelayMs(100, 1000, 1200), 1)
})

test(
  'Cold winner and waiter: one fetch commits and the waiter resolves from Redis',
  { timeout: 2000 },
  async (t) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    const waiting = Promise.withResolvers<void>()
    let fetches = 0
    const cache = createTestClient({
      redis,
      pollInterval: 0.001,
      onEvent: (event) => {
        if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
      },
    }).cache({
      key: 'cold',
      fetch: async (_ctx, { cacheWrite }) => {
        assert.equal(cacheWrite, 'attempt')
        fetches++
        entered.resolve()
        await release.promise
        return 'winner'
      },
    })
    const winner = cache.get()
    await entered.promise
    const waiter = cache.get()
    await waiting.promise
    release.resolve()
    assert.deepEqual(await Promise.all([winner, waiter]), ['winner', 'winner'])
    assert.equal(fetches, 1)
    assert.equal(await redis.get(lockKey('cold')), null)
  },
)

test(
  'Cold polling: sleeps first, polls with one script per tick, and reads the value once',
  { timeout: 2000 },
  async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    t.mock.method(Math, 'random', () => 0)
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    await holdLock(redis, lockKey('passive'), 5000)
    const evals = redis.evalCallCount
    const sets = redis.setCallCount
    let dataReads = 0
    let pollSnapshots = 0
    let lockGets = 0
    const getBuffer = redis.getBuffer.bind(redis)
    const get = redis.get.bind(redis)
    redis.getBuffer = async (key) => {
      dataReads++
      return getBuffer(key)
    }
    interceptPoll(redis, (poll, ...args) => {
      pollSnapshots++
      return poll(...args)
    })
    redis.get = async (key) => {
      lockGets++
      return get(key)
    }
    const waiting = Promise.withResolvers<void>()
    const events: SwrEvent[] = []
    const cache = createTestClient({
      redis,
      pollInterval: 0.01,
      onEvent: (event) => {
        events.push(event)
        if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
      },
    }).cache({ key: 'passive', fetch: async () => assert.fail('passive waiter must not fetch') })
    const pending = cache.get()
    await waiting.promise
    assert.equal(dataReads, 1)
    assert.equal(pollSnapshots, 0)
    await tick(t, redis, 9)
    assert.equal(pollSnapshots, 0)
    await tick(t, redis, 1)
    assert.equal(pollSnapshots, 1)
    await tick(t, redis, 10)
    assert.equal(pollSnapshots, 2)
    assert.equal(lockGets, 0)
    assert.equal(dataReads, 1, 'polls read only the header')
    assert.equal(redis.evalCallCount - evals, 1 + pollSnapshots)
    assert.equal(redis.setCallCount - sets, 0)
    await redis.set(dataKey('passive'), envelope('committed', 5000))
    await redis.unlink(lockKey('passive'))
    await tick(t, redis, 10)
    assert.equal(await pending, 'committed')
    assert.equal(pollSnapshots, 3)
    assert.equal(dataReads, 2, 'the resolving poll reads the value')
    assert.equal(redis.evalCallCount - evals, 1 + pollSnapshots)
    assert.equal(redis.setCallCount - sets, 1, 'the test write')
    assert.deepEqual(events, [
      { type: 'miss', key: 'passive', action: 'wait' },
      { type: 'wait', key: 'passive', outcome: 'resolved', durationMs: 30 },
    ])
  },
)

test(
  'Lock takeover: a waiter takes over an expired lock, fetches once, and releases it',
  { timeout: 2000 },
  async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    t.mock.method(Math, 'random', () => 0)
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    await holdLock(redis, lockKey('takeover'), 30, 'crashed')
    const waiting = Promise.withResolvers<void>()
    let fetches = 0
    const events: SwrEvent[] = []
    const cache = createTestClient({
      redis,
      pollInterval: 0.01,
      failureStrategy: 'protect-source',
      onEvent: (event) => {
        events.push(event)
        if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
      },
    }).cache({
      key: 'takeover',
      fetch: async (_ctx, { cacheWrite }) => {
        assert.equal(cacheWrite, 'attempt')
        fetches++
        return 'taken-over'
      },
    })
    const pending = cache.get()
    await waiting.promise
    // The first two polls see the lock held; it expires at 30ms.
    for (let elapsed = 0; elapsed < 30; elapsed += 10) await tick(t, redis, 10)
    assert.equal(await pending, 'taken-over')
    assert.equal(fetches, 1)
    assert.equal(await redis.get(lockKey('takeover')), null)
    assert.ok(await redis.getBuffer(dataKey('takeover')))
    assert.deepEqual(events, [
      { type: 'miss', key: 'takeover', action: 'wait' },
      { type: 'wait', key: 'takeover', outcome: 'lock_takeover', durationMs: 30 },
      { type: 'refresh', key: 'takeover', trigger: 'lock_takeover', durationMs: 0 },
    ])
  },
)

for (const failureStrategy of ['availability', 'protect-source'] as const) {
  test(
    `Waiting limit under ${failureStrategy}: a cold waiter rejects with SwrTimeoutError('wait') after fetchTimeout without calling the source`,
    { timeout: 2000 },
    async (t) => {
      t.mock.timers.enable({ apis: ['setTimeout'] })
      t.mock.method(Math, 'random', () => 0)
      const redis = createFakeRedis(1000)
      useRedisClock(t, redis)
      await holdLock(redis, lockKey('timeout'), 5000)
      let pollSnapshots = 0
      interceptPoll(redis, (poll, ...args) => {
        pollSnapshots++
        return poll(...args)
      })
      const waiting = Promise.withResolvers<void>()
      const events: SwrEvent[] = []
      const cache = createTestClient({
        redis,
        failureStrategy,
        fetchTimeout: 0.03,
        pollInterval: 0.01,
        onEvent: (event) => {
          events.push(event)
          if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
        },
      }).cache({ key: 'timeout', fetch: async () => assert.fail('waiters never call the source') })
      const result = assert.rejects(
        cache.get(),
        (error) =>
          error instanceof SwrTimeoutError && error.key === 'timeout' && error.phase === 'wait',
      )
      await waiting.promise
      for (let elapsed = 0; elapsed < 30; elapsed += 10) await tick(t, redis, 10)
      await result
      assert.equal(pollSnapshots, 3)
      assert.equal(await redis.get(lockKey('timeout')), 'owner')
      assert.equal(events.length, 3)
      assert.deepEqual(events.slice(0, 2), [
        { type: 'miss', key: 'timeout', action: 'wait' },
        { type: 'wait', key: 'timeout', outcome: 'timeout', durationMs: 30 },
      ])
      const error = events[2]
      assert.ok(error?.type === 'error' && error.reason === 'timeout')
      assert.equal(error.severity, 'error')
      assert.equal(error.durationMs, 30)
    },
  )
}

for (const recovers of [true, false]) {
  test(
    `Waiting through a cooldown: cold waiters keep polling, then one becomes the next attempt and ${recovers ? 'the other reads its value' : 'fails while the other times out'}`,
    { timeout: 2000 },
    async (t) => {
      t.mock.timers.enable({ apis: ['setTimeout'] })
      t.mock.method(Math, 'random', () => 0)
      const redis = createFakeRedis(1000)
      useRedisClock(t, redis)
      const failure = new Error('source failure')
      const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()]
      const entered = [Promise.withResolvers<void>(), Promise.withResolvers<void>()]
      let waiters = 0
      const allWaiting = Promise.withResolvers<void>()
      let fetches = 0
      const events: SwrEvent[] = []
      // The waiting limit (80ms) ends before a second marker written at 50ms expires (100ms).
      const cache = createTestClient({
        redis,
        fetchTimeout: 0.08,
        failureCooldown: 0.05,
        pollInterval: 0.01,
        onEvent: (event) => {
          events.push(event)
          if (event.type === 'miss' && event.action === 'wait' && ++waiters === 2) {
            allWaiting.resolve()
          }
        },
      }).cache({
        key: 'cooling',
        fetch: async () => {
          const attempt = fetches++
          entered[attempt]!.resolve()
          await gates[attempt]!.promise
          if (attempt === 0 || !recovers) throw failure
          return 'recovered'
        },
      })

      const first = cache.get()
      await entered[0]!.promise
      const waiting = Promise.allSettled([cache.get(), cache.get()])
      await allWaiting.promise
      gates[0]!.resolve()
      await assert.rejects(first, (err) => err === failure)
      assert.equal(await redis.get(lockKey('cooling')), COOLDOWN_MARKER)

      for (let elapsed = 0; elapsed < 40; elapsed += 10) await tick(t, redis, 10)
      assert.equal(fetches, 1, 'nobody fetches while the marker is held')
      // The marker expires at 50ms.
      await tick(t, redis, 10)
      await entered[1]!.promise
      assert.equal(fetches, 2)
      gates[1]!.resolve()
      await setImmediate()
      for (let elapsed = 50; elapsed < 80; elapsed += 10) await tick(t, redis, 10)

      const results = await waiting
      assert.equal(fetches, 2)
      if (recovers) {
        assert.deepEqual(
          results.map((r) => r.status === 'fulfilled' && r.value),
          ['recovered', 'recovered'],
        )
        assert.equal(await redis.get(lockKey('cooling')), null)
      } else {
        const reasons = results.map((r) => r.status === 'rejected' && r.reason)
        assert.equal(reasons.filter((reason) => reason === failure).length, 1)
        assert.equal(
          reasons.filter((reason) => reason instanceof SwrTimeoutError && reason.phase === 'wait')
            .length,
          1,
        )
        assert.equal(await redis.get(lockKey('cooling')), COOLDOWN_MARKER)
      }
      assert.deepEqual(events.flatMap((e) => (e.type === 'wait' ? [e.outcome] : [])).sort(), [
        'lock_takeover',
        recovers ? 'resolved' : 'timeout',
      ])
      assert.deepEqual(
        events.flatMap((e) => (e.type === 'error' ? [`${e.reason}:${e.severity}`] : [])),
        recovers
          ? ['fetch_cold_failure:error']
          : ['fetch_cold_failure:error', 'fetch_cold_failure:error', 'timeout:error'],
      )
    },
  )
}

for (const { name, freshUntilMs, expiresAtMs, accepted, inMemory } of [
  {
    name: 'fresh writer deadline',
    freshUntilMs: 5000,
    expiresAtMs: 10_000,
    accepted: true,
    inMemory: true,
  },
  {
    name: 'exact freshness boundary',
    freshUntilMs: 1000,
    expiresAtMs: 5000,
    accepted: true,
    inMemory: false,
  },
  {
    name: 'exact expiry boundary',
    freshUntilMs: 900,
    expiresAtMs: 1000,
    accepted: false,
    inMemory: false,
  },
  { name: 'past expiry', freshUntilMs: 800, expiresAtMs: 999, accepted: false, inMemory: false },
]) {
  test(`Cold poll stored deadlines: ${name}`, { timeout: 2000 }, async (t) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    await holdLock(redis, lockKey('deadline'), 5000)
    const stored = envelope(null, freshUntilMs, expiresAtMs)
    let pollCalls = 0
    interceptPoll(redis, async (poll, ...args) => {
      pollCalls++
      // The first poll observes `stored` while the lock is still held; the second a replacement.
      if (pollCalls === 1) await redis.set(dataKey('deadline'), stored)
      if (pollCalls === 2) {
        await redis.set(dataKey('deadline'), envelope('replacement', 5000))
        await redis.unlink(lockKey('deadline'))
      }
      return poll(...args)
    })
    const cache = createTestClient({
      redis,
      memory: true,
      pollInterval: 0.001,
    }).cache({
      key: 'deadline',
      ttl: () => assert.fail('read must not resolve reader TTL'),
      fetch: async () => assert.fail('waiter must not fetch'),
    })
    assert.equal(await cache.get(), accepted ? null : 'replacement')

    let reads = 0
    const getBuffer = redis.getBuffer.bind(redis)
    redis.getBuffer = async (key) => {
      reads++
      return getBuffer(key)
    }
    await redis.set(dataKey('deadline'), stored)
    if (accepted && !inMemory) {
      redis.getBuffer = async () => {
        reads++
        return envelope('redis', 5000)
      }
    }
    assert.equal(
      await cache.get(),
      accepted && inMemory ? null : accepted ? 'redis' : 'replacement',
    )
    assert.equal(reads, accepted && !inMemory ? 1 : 0)
  })
}

test(
  'Cold poll: fresh writer entry beyond memory cap stays eligible for Redis reads only',
  { timeout: 2000 },
  async (t) => {
    const redis = createFakeRedis(4000)
    useRedisClock(t, redis)
    await holdLock(redis, lockKey('cap'), 5000)
    const stored = envelope(null, 5000, 11_000)
    let reads = 0
    redis.getBuffer = async () => {
      reads++
      return reads === 1 ? null : stored
    }
    interceptPoll(redis, async () => pollReply(stored))
    const cache = createTestClient({
      redis,
      memory: { maxTtl: 1 },
      pollInterval: 0.001,
    }).cache({
      key: 'cap',
      ttl: () => assert.fail('read TTL'),
      fetch: async () => assert.fail('unexpected fetch'),
    })
    assert.equal(await cache.get(), null)
    const before = reads
    assert.equal(await cache.get(), null)
    assert.equal(reads, before + 1)
  },
)

for (const { name, freshUntilMs, expected } of [
  { name: 'accepts fresh writer deadline', freshUntilMs: 7001, expected: null },
  { name: 'rejects exact freshness boundary', freshUntilMs: 7000, expected: 'stale' },
  { name: 'rejects already stale writer deadline', freshUntilMs: 6900, expected: 'stale' },
]) {
  test(`Stale poll: ${name}`, { timeout: 2000 }, async (t) => {
    const redis = createFakeRedis(7000)
    useRedisClock(t, redis)
    const key = 'stale-deadline'
    await redis.set(dataKey(key), envelope('stale', 6000, 20_000))
    await holdLock(redis, lockKey(key), 5000)
    const replacement = envelope(null, freshUntilMs, 10_000)
    let pollSnapshots = 0
    interceptPoll(redis, async (poll, ...args) => {
      pollSnapshots++
      if (pollSnapshots === 1) {
        await redis.set(dataKey(key), replacement)
        await redis.unlink(lockKey(key))
      }
      return poll(...args)
    })
    const cache = createTestClient({
      redis,
      staleWait: 10,
      pollInterval: 0.001,
    }).cache({
      key,
      ttl: () => assert.fail('stored deadlines bypass reader TTL'),
      fetch: async () => assert.fail('loser must not fetch'),
    })
    assert.equal(await cache.get(), expected)
    // One poll resolves or falls back with no extra poll.
    assert.equal(pollSnapshots, 1)
  })
}

for (const waiter of ['stale', 'cold'] as const) {
  test(
    `Poll gap: a ${waiter} waiter whose GET loses the entry the script saw polls again, ignoring the free lock`,
    { timeout: 2000 },
    async (t) => {
      const redis = createFakeRedis(7000)
      useRedisClock(t, redis)
      const key = `gap:${waiter}`
      if (waiter === 'stale') await redis.set(dataKey(key), envelope('stale', 6000, 20_000))
      await holdLock(redis, lockKey(key), 5000)
      const fresh = envelope('fresh', 9000, 20_000)
      let acquires = 0
      interceptAcquire(redis, (acquire, ...args) => {
        acquires++
        return acquire(...args)
      })
      let pollSnapshots = 0
      interceptPoll(redis, async (poll, ...args) => {
        // The script sees a fresh entry and a free lock; the GET still reads the old data key.
        if (++pollSnapshots === 1) return pollReply(fresh)
        await redis.set(dataKey(key), fresh)
        await redis.unlink(lockKey(key))
        return poll(...args)
      })
      const events: SwrEvent[] = []
      const cache = createTestClient({
        redis,
        staleWait: 10,
        pollInterval: 0.001,
        onEvent: (event) => events.push(event),
      }).cache({ key, fetch: async () => assert.fail('waiter must not fetch') })
      assert.equal(await cache.get(), 'fresh')
      assert.equal(pollSnapshots, 2)
      assert.equal(acquires, 1)
      assert.deepEqual(
        events.map((event) => (event.type === 'wait' ? event.outcome : event.type)),
        [waiter === 'stale' ? 'hit' : 'miss', 'resolved'],
      )
    },
  )
}

for (const scenario of ['timeout', 'unlocked'] as const) {
  test(
    `Stale poll with cached undefined preserves stale policy on ${scenario}`,
    { timeout: 2000 },
    async (t) => {
      if (scenario === 'timeout') {
        t.mock.timers.enable({ apis: ['setTimeout'] })
        t.mock.method(Math, 'random', () => 0)
      }
      const redis = createFakeRedis(7000)
      useRedisClock(t, redis)
      const key = `stale-undef:${scenario}`
      await redis.set(
        dataKey(key),
        encodeEnvelope({
          value: undefined,
          cachedAtMs: 1000,
          freshUntilMs: 6000,
          expiresAtMs: 20_000,
        }),
      )
      await holdLock(redis, lockKey(key), 5000)

      const waiting = Promise.withResolvers<void>()
      let acquireCalls = 0
      let fetches = 0
      const events: SwrEvent[] = []
      interceptAcquire(redis, (acquire, ...args) => {
        acquireCalls++
        return acquire(...args)
      })

      if (scenario === 'unlocked') {
        interceptPoll(redis, async (poll, ...args) => {
          await redis.unlink(lockKey(key))
          return poll(...args)
        })
      }

      const cache = createTestClient({
        redis,
        staleWait: 0.03,
        pollInterval: scenario === 'timeout' ? 0.01 : 0.001,
        onEvent: (event) => {
          events.push(event)
          if (event.type === 'hit' && event.stale && !event.startedRevalidation) waiting.resolve()
        },
      }).cache<string | undefined>({
        key,
        fetch: async () => `fetched-${++fetches}`,
      })

      const pending = cache.get()
      if (scenario === 'timeout') {
        await waiting.promise
        for (let elapsed = 0; elapsed < 30; elapsed += 10) await tick(t, redis, 10)
      }
      assert.equal(await pending, undefined)
      assert.equal(acquireCalls, 1, 'stale waiter must not attempt lock steal')
      assert.equal(fetches, 0)
      assert.deepEqual(
        events.map((event) => (event.type === 'wait' ? event.outcome : event.type)),
        ['hit', scenario === 'timeout' ? 'timeout' : 'stale_fallback'],
      )
    },
  )
}

test(
  'Poll sleep: abort cancels even when another listener stops propagation',
  { timeout: 2000 },
  async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    await holdLock(redis, lockKey('suppressed'), 60_000)
    const waiting = Promise.withResolvers<void>()
    const cache = createTestClient({
      redis,
      pollInterval: 0.1,
      onEvent: (event) => {
        if (event.type === 'miss' && event.action === 'wait') waiting.resolve()
      },
    }).cache({ key: 'suppressed', fetch: async () => assert.fail('aborted waiter must not fetch') })

    const controller = new AbortController()
    const { signal } = controller
    // Registered first, so it runs before the poll sleep's listener.
    signal.addEventListener('abort', (event) => event.stopImmediatePropagation())
    const pending = cache.get(undefined, { signal })
    await waiting.promise

    // A normal wake disposes of its listener before the next sleep registers another.
    await tick(t, redis, 200)
    assert.equal(getEventListeners(signal, 'abort').length, 2)

    const reason = new Error('stop waiting')
    controller.abort(reason)
    await assert.rejects(
      Promise.race([pending, setImmediate()]),
      (err) => err === reason,
      'the waiter should reject on abort before the next poll timer fires',
    )
  },
)
