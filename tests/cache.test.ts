import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrNoCache, SwrValidationError, type SwrEvent } from '../src/index.ts'
import { createRedisKeys } from '../src/keys.ts'
import { COOLDOWN_MARKER } from '../src/lock.ts'
import { DEFAULTS } from '../src/options.ts'
import { createFakeRedis } from './fake-redis.ts'
import { decodeEnvelope, encodeEnvelope } from './helpers/envelope.ts'
import { useRedisClock } from './helpers/clock.ts'
import { createTestClient } from './helpers/client.ts'

const { data: toDataKey, lock: toLockKey } = createRedisKeys(DEFAULTS.prefix)

test('Redis keys: lone surrogates in prefixes and keys are rejected so they cannot collide with U+FFFD', async () => {
  const redis = createFakeRedis()
  const swr = createTestClient({ redis })
  assert.throws(
    () => createTestClient({ redis, prefix: 'acct:\uD800' }),
    (err: unknown) => err instanceof SwrValidationError && err.message.includes('prefix'),
  )
  for (const bad of ['acct:\uD800', 'acct:\uDFFF', '\uDC00acct']) {
    const cache = swr.cache({ key: (id: string) => id, fetch: async () => 'x' })
    await assert.rejects(cache.get(bad), SwrValidationError)
    await assert.rejects(cache.set(bad, 'x'), SwrValidationError)
    assert.throws(() => swr.cache({ key: bad, fetch: async () => 'x' }), SwrValidationError)
  }
  const ok = createTestClient({ redis, prefix: 'acct:\uFFFD' }).cache({
    key: (id: string) => id,
    fetch: async () => 'ok',
  })
  assert.equal(await ok.get('acct:\uFFFD'), 'ok')
  assert.equal(await ok.get('acct:\uD83D\uDE00'), 'ok')
})

// Redis Cluster hashes only the text between the first `{` and the next `}`, when nonempty.
function hashTag(name: string) {
  const open = name.indexOf('{')
  const close = name.indexOf('}', open + 1)
  return open !== -1 && close > open + 1 ? name.slice(open + 1, close) : name
}

test('Redis keys: the hash tag holds the escaped namespace and the key, and the type letter follows it', () => {
  const pinned: [prefix: string, key: string, data: string][] = [
    ['default', 'user:42', 'SWR2:{default|user:42}:D'],
    ['my-app:prod', 'user:42', 'SWR2:{my-app:prod|user:42}:D'],
    ['a|b', 'k', 'SWR2:{a%7Cb|k}:D'],
    ['a%7C', 'k', 'SWR2:{a%257C|k}:D'],
    ['{x}', 'k', 'SWR2:{{x%7D|k}:D'],
    ['p', 'a|b', 'SWR2:{p|a|b}:D'],
    ['p', '{}', 'SWR2:{p|{}}:D'],
    ['p', 'a{b', 'SWR2:{p|a{b}:D'],
    ['p', '}x', 'SWR2:{p|}x}:D'],
  ]
  for (const [prefix, key, data] of pinned) {
    const keys = createRedisKeys(prefix)
    assert.equal(keys.data(key), data)
    assert.equal(keys.lock(key), `${data.slice(0, -1)}L`)
  }
  // Escaping `%` keeps prefixes that would otherwise escape to the same text apart.
  assert.notEqual(createRedisKeys('a|').data('k'), createRedisKeys('a%7C').data('k'))
})

test('Redis keys: data and lock share a Cluster slot for any key and most client keyPrefixes', () => {
  const keyPrefixes = ['', 'app:', '{tenant}:', 'a{b', 'a}b', '}{']
  const prefixes = ['default', 'a:b', 'a|b', '%', '{', '}', '{}', 'x{y}z']
  const userKeys = ['user:42', 'a|b', '{', '}', '{}', 'a{b', '}x', 'a{b}c', '{x}', '}{']
  for (const keyPrefix of keyPrefixes) {
    for (const prefix of prefixes) {
      const keys = createRedisKeys(prefix)
      for (const key of userKeys) {
        const data = keyPrefix + keys.data(key)
        const lock = keyPrefix + keys.lock(key)
        assert.notEqual(hashTag(data), data, `${keyPrefix} ${prefix} ${key}`)
        assert.equal(hashTag(data), hashTag(lock), `${keyPrefix} ${prefix} ${key}`)
      }
    }
  }
  // An empty first tag in the client keyPrefix makes Redis hash the whole name.
  const keys = createRedisKeys('default')
  assert.notEqual(hashTag(`x{}${keys.data('k')}`), hashTag(`x{}${keys.lock('k')}`))
})

test('Redis keys: client prefixes isolate entries without delimiter collisions', async () => {
  const redis = createFakeRedis()
  const pairs: readonly [string, string][] = [
    ['a', 'b:c'],
    ['a:b', 'c'],
    ['a', 'b|c'],
    ['a|b', 'c'],
  ]
  for (const [index, [prefix, key]] of pairs.entries()) {
    const cache = createTestClient({ redis, prefix }).cache({
      key,
      fetch: async () => index,
    })
    assert.equal(await cache.get(), index)
    assert.equal(await cache.get(), index)
  }
})

for (const { value, ttl } of [
  { value: null, ttl: 0.25 },
  { value: 'found', ttl: 2.1 },
]) {
  test(`TTL callback: cold fetch resolves value ${String(value)} once and writes ms-precision PX`, async (t) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    const inputs: unknown[] = []
    const cache = createTestClient({ redis, stale: ({ ttl }) => ttl }).cache<string | null, string>(
      {
        key: (id) => `ttl:${id}`,
        fetch: async () => value,
        ttl: (input) => {
          inputs.push(input)
          return ttl
        },
      },
    )
    assert.equal(await cache.get('id'), value)
    assert.deepEqual(inputs, [{ context: 'id', key: 'ttl:id', value }])
    assert.deepEqual(decodeEnvelope((await redis.getBuffer(toDataKey('ttl:id')))!), {
      value,
      cachedAtMs: 1000,
      freshUntilMs: 1000 + ttl * 1000,
      expiresAtMs: 1000 + ttl * 2000,
    })
    assert.equal(await redis.pttl(toDataKey('ttl:id')), Math.ceil(ttl * 2000))
    assert.equal(await redis.get(toLockKey('ttl:id')), null)
    assert.equal(await cache.get('id'), value)
    assert.equal(inputs.length, 1)
  })

  test(`TTL callback: set value ${String(value)} resolves context and writes ms-precision PX`, async (t) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    const inputs: unknown[] = []
    const cache = createTestClient({
      redis,
      stale: ({ ttl }) => ttl,
      memory: true,
    }).cache<string | null, string>({
      key: (id) => `set:${id}`,
      fetch: async () => assert.fail('set must populate'),
      ttl: (input) => {
        inputs.push(input)
        return ttl
      },
    })
    await cache.set('id', value)
    assert.deepEqual(inputs, [{ context: 'id', key: 'set:id', value }])
    assert.equal(await cache.get('id'), value)
    assert.equal(inputs.length, 1)
    assert.equal(await redis.pttl(toDataKey('set:id')), Math.ceil(ttl * 2000))
    const stored = decodeEnvelope((await redis.getBuffer(toDataKey('set:id')))!)
    assert.equal(stored.freshUntilMs, 1000 + ttl * 1000)
    assert.equal(stored.expiresAtMs, 1000 + ttl * 2000)
  })
}

test('TTL callback: stale refresh resolves its new value lifetime with static undefined context', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  const inputs: unknown[] = []
  let calls = 0
  const swr = createTestClient({ redis })
  const cache = swr.cache<string | null>({
    key: 'static-ttl',
    stale: ({ ttl }) => ttl * 2,
    fetch: async () => (++calls === 1 ? null : 'recovered'),
    ttl: (input) => {
      inputs.push(input)
      return input.value === null ? 0.2 : 5
    },
  })
  assert.equal(await cache.get(), null)
  redis.advanceTime(300)
  assert.equal(await cache.get(), null)
  await swr.drain()
  assert.equal(await cache.get(), 'recovered')
  assert.deepEqual(inputs, [
    { context: undefined, key: 'static-ttl', value: null },
    { context: undefined, key: 'static-ttl', value: 'recovered' },
  ])
  assert.deepEqual(decodeEnvelope((await redis.getBuffer(toDataKey('static-ttl')))!), {
    value: 'recovered',
    cachedAtMs: 1300,
    freshUntilMs: 6300,
    expiresAtMs: 16_300,
  })
})

test('stale: 0 hard cutoff is a cold miss at the exact fractional deadline while Redis still holds the key', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  let calls = 0
  const failure = new Error('source unavailable')
  const cache = createTestClient({ redis }).cache({
    key: 'hard-cutoff',
    ttl: () => 0.25,
    stale: 0,
    fetch: async () => {
      if (++calls > 1) throw failure
      return null
    },
  })
  assert.equal(await cache.get(), null)
  assert.equal(await redis.pttl(toDataKey('hard-cutoff')), 250)
  // Simulate Redis expiry lagging the header (command latency or reader clock skew).
  await redis.pexpire(toDataKey('hard-cutoff'), 5000)
  redis.advanceTime(249)
  assert.equal(await cache.get(), null)
  assert.equal(calls, 1)
  redis.advanceTime(1)
  assert.ok(await redis.getBuffer(toDataKey('hard-cutoff')))
  // A stale hit would return null with the default staleWait 0; a cold miss surfaces the failure.
  await assert.rejects(cache.get(), (error) => error === failure)
  assert.equal(await redis.get(toLockKey('hard-cutoff')), COOLDOWN_MARKER)
})

for (const phase of ['cold', 'stale', 'set'] as const) {
  test(`Lifetime validation: ${phase} rejects invalid ttl and stale callback results before changing Redis or memory`, async (t) => {
    const invalidResults = [-1, NaN, Infinity, -Infinity, '5', undefined, null]
    for (const [option, invalid] of [
      ...[0, ...invalidResults].map((invalid) => ['ttl', invalid] as const),
      ...invalidResults.map((invalid) => ['stale', invalid] as const),
    ] as unknown as ['ttl' | 'stale', number][]) {
      const redis = createFakeRedis(1000)
      useRedisClock(t, redis)
      let invalidResult = phase === 'cold'
      const resolve = (name: 'ttl' | 'stale') => () =>
        invalidResult && option === name ? invalid : 1
      const cache = createTestClient({
        redis,
        memory: true,
        runtime: 'serverless',
      }).cache({
        key: 'invalid-ttl',
        ttl: resolve('ttl'),
        stale: resolve('stale'),
        fetch: async () => 'existing',
      })
      if (phase !== 'cold') await cache.set(undefined, 'existing')
      const before = await redis.getBuffer(toDataKey('invalid-ttl'))
      if (phase === 'stale') redis.advanceTime(1500)
      invalidResult = true
      await assert.rejects(
        phase === 'set' ? cache.set(undefined, 'replacement') : cache.get(),
        SwrValidationError,
        `${option}=${String(invalid)}`,
      )
      assert.deepEqual(await redis.getBuffer(toDataKey('invalid-ttl')), before)
      // A failure after the fetch still cools the key down.
      const lock = phase === 'set' ? null : COOLDOWN_MARKER
      assert.equal(await redis.get(toLockKey('invalid-ttl')), lock)
      if (phase === 'set') {
        assert.equal(await cache.get(), 'existing')
        assert.equal(await cache.get(undefined, { memory: false }), 'existing')
      }
    }
  })

  test(`TTL callback throws: ${phase} follows fetch failure semantics without mutation`, async (t) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    const failure = new Error('TTL callback failed')
    let shouldThrow = phase === 'cold'
    const cache = createTestClient({
      redis,
      memory: true,
      runtime: 'serverless',
    }).cache({
      key: 'throw-ttl',
      ttl: () => {
        if (shouldThrow) throw failure
        return 1
      },
      fetch: async () => 'existing',
    })
    if (phase !== 'cold') await cache.set(undefined, 'existing')
    const before = await redis.getBuffer(toDataKey('throw-ttl'))
    if (phase === 'stale') redis.advanceTime(1500)
    shouldThrow = true
    if (phase === 'stale') assert.equal(await cache.get(), 'existing')
    else
      await assert.rejects(
        phase === 'set' ? cache.set(undefined, 'new') : cache.get(),
        (error) => error === failure,
      )
    assert.deepEqual(await redis.getBuffer(toDataKey('throw-ttl')), before)
    const lock = phase === 'set' ? null : COOLDOWN_MARKER
    assert.equal(await redis.get(toLockKey('throw-ttl')), lock)
    if (phase === 'set') assert.equal(await cache.get(), 'existing')
  })
}

// With the default staleWait 0 a stale read returns the stored value and refreshes in the background,
// so fresh, stale, and expired reads are distinguishable by result and fetch count.
for (const { name, now, expected, fetches } of [
  { name: 'before freshness boundary', now: 1999, expected: 'writer', fetches: 0 },
  { name: 'at freshness boundary', now: 2000, expected: 'writer', fetches: 1 },
  { name: 'before expiry boundary', now: 3999, expected: 'writer', fetches: 1 },
  { name: 'at expiry boundary', now: 4000, expected: 'origin', fetches: 1 },
]) {
  test(`Redis read stored deadlines: ${name} ignores reader TTL`, async (t) => {
    const redis = createFakeRedis(now)
    useRedisClock(t, redis)
    await redis.set(
      toDataKey('writer-owned'),
      encodeEnvelope({ value: 'writer', cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 4000 }),
    )
    let calls = 0
    const swr = createTestClient({ redis })
    const cache = swr.cache({
      key: 'writer-owned',
      ttl: () => assert.fail('reader TTL must not run'),
      stale: ({ ttl }) => ttl * 19,
      fetch: async () => {
        calls++
        return new SwrNoCache('origin')
      },
    })
    assert.equal(await cache.get(), expected)
    await swr.drain()
    assert.equal(calls, fetches)
  })
}

test('Oversized dynamic resolved Redis TTL (including stale) throws SwrValidationError without mutating existing entry', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  const swr = createTestClient({ redis, memory: true, stale: ({ ttl }) => ttl })
  const seed = swr.cache({ key: 'oversized-ttl', ttl: 10, fetch: async () => 'existing' })
  await seed.set(undefined, 'existing')
  const before = await redis.getBuffer(toDataKey('oversized-ttl'))

  const oversized = swr.cache({
    key: 'oversized-ttl',
    ttl: () => Math.floor(Number.MAX_SAFE_INTEGER / 2000) + 1,
    fetch: async () => 'replacement',
  })
  await assert.rejects(oversized.set(undefined, 'replacement'), SwrValidationError)
  assert.deepEqual(await redis.getBuffer(toDataKey('oversized-ttl')), before)
  assert.equal(await seed.get(), 'existing')
})

test('getWithMeta reports source and timing across fetch, memory, Redis, and stale hits', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  let calls = 0
  const swr = createTestClient({
    redis,
    memory: true,
    ttl: 2,
    stale: ({ ttl }) => ttl * 2,
  })
  const cache = swr.cache({ key: 'meta', fetch: async () => `v${++calls}` })
  const expectedTiming = { cachedAtMs: 1000, freshUntilMs: 3000, expiresAtMs: 7000 }

  assert.deepEqual(await cache.getWithMeta(), {
    value: 'v1',
    source: 'fetch',
    timing: expectedTiming,
  })

  redis.advanceTime(500)
  assert.deepEqual(await cache.getWithMeta(), {
    value: 'v1',
    source: 'memory',
    timing: expectedTiming,
  })

  assert.deepEqual(await cache.getWithMeta(undefined, { memory: false }), {
    value: 'v1',
    source: 'redis',
    timing: expectedTiming,
  })

  redis.advanceTime(2000)
  assert.deepEqual(await cache.getWithMeta(), {
    value: 'v1',
    source: 'redis',
    timing: expectedTiming,
  })
  await swr.drain()
})

test('getWithMeta omits timing for uncached SwrNoCache and reports fallback fetches as direct', async () => {
  const redis = createFakeRedis()
  const swr = createTestClient({ redis })
  const noCache = swr.cache({
    key: 'no-cache',
    fetch: async () => new SwrNoCache('uncached'),
  })
  assert.deepEqual(await noCache.getWithMeta(), {
    value: 'uncached',
    source: 'fetch',
  })

  redis.getBuffer = async () => {
    throw new Error('redis down')
  }
  const fallback = swr.cache({ key: 'fallback', fetch: async () => 'direct' })
  assert.deepEqual(await fallback.getWithMeta(), {
    value: 'direct',
    source: 'direct',
  })
  const noCacheFallback = swr.cache({
    key: 'no-cache-fallback',
    fetch: async () => new SwrNoCache('direct-nc'),
  })
  assert.deepEqual(await noCacheFallback.getWithMeta(), { value: 'direct-nc', source: 'direct' })
})

test('invalidateKeys: sends one UNLINK per key and reports only the failed key after all settle', async () => {
  const redis = createFakeRedis()
  const events: SwrEvent[] = []
  const swr = createTestClient({ redis, onEvent: (event) => events.push(event) })
  for (const key of ['a', 'b', 'c']) await redis.set(toDataKey(key), Buffer.from(key))
  const failure = new Error('UNLINK failed')
  const sent: string[][] = []
  const unlink = redis.unlink.bind(redis)
  redis.unlink = async (...keys) => {
    const names = keys.flat()
    sent.push(names)
    if (names[0] === toDataKey('b')) throw failure
    return unlink(names)
  }

  await swr.invalidateKeys(['a', 'b', 'c'])
  assert.deepEqual(
    sent,
    ['a', 'b', 'c'].map((key) => [toDataKey(key), toLockKey(key)]),
  )
  assert.equal(await redis.getBuffer(toDataKey('a')), null)
  assert.ok(await redis.getBuffer(toDataKey('b')))
  assert.equal(await redis.getBuffer(toDataKey('c')), null)
  assert.deepEqual(events, [
    {
      type: 'error',
      reason: 'redis_error_fallback',
      severity: 'warn',
      key: 'b',
      keys: ['b'],
      err: failure,
    },
  ])
})
