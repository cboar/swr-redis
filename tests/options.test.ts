import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrValidationError } from '../src/index.ts'
import {
  DEFAULTS,
  MAX_TIMER_MS,
  resolveCacheOptions,
  resolveClientOptions,
  resolveCompression,
} from '../src/options.ts'
import type { SwrSharedOptions } from '../src/types.ts'
import { createFakeRedis } from './fake-redis.ts'
import { createTestClient } from './helpers/client.ts'
import { useRedisClock } from './helpers/clock.ts'
import { testCodec } from './helpers/envelope.ts'
import { setup, valueAndSource } from './helpers/setup.ts'

const INVALID_OPTION_CASES = [
  ...(
    [0, -10, NaN, Infinity, -Infinity, Math.floor(Number.MAX_SAFE_INTEGER / 1000) + 1] as const
  ).map((ttl) => ({
    label: `ttl=${String(ttl)}`,
    options: { ttl },
    expectedFragment: 'ttl',
  })),
  {
    label: 'same-layer oversized ttl + stale',
    options: {
      ttl: Math.floor(Number.MAX_SAFE_INTEGER / 2000) + 1,
      stale: Math.floor(Number.MAX_SAFE_INTEGER / 2000) + 1,
    },
    expectedFragment: 'ttl',
  },
  {
    label: 'oversized stale',
    options: { stale: Math.floor(Number.MAX_SAFE_INTEGER / 1000) + 1 },
    expectedFragment: 'ttl',
  },
  ...([-1, NaN, Infinity, -Infinity] as const).map((stale) => ({
    label: `stale=${String(stale)}`,
    options: { stale },
    expectedFragment: 'stale must',
  })),
  ...([0, -1, NaN, Infinity, -Infinity, MAX_TIMER_MS / 1000 + 0.001] as const).map((lockTtl) => ({
    label: `lockTtl=${String(lockTtl)}`,
    options: { lockTtl },
    expectedFragment: 'lockTtl',
  })),
  ...([0, -1, NaN, Infinity, -Infinity, MAX_TIMER_MS / 1000 + 0.001] as const).map(
    (fetchTimeout) => ({
      label: `fetchTimeout=${String(fetchTimeout)}`,
      options: { fetchTimeout },
      expectedFragment: 'fetchTimeout',
    }),
  ),
  ...([-1, NaN, -Infinity, MAX_TIMER_MS / 1000 + 0.001] as const).map((staleWait) => ({
    label: `staleWait=${String(staleWait)}`,
    options: { staleWait },
    expectedFragment: 'staleWait',
  })),
  ...([-1, NaN, Infinity, -Infinity, MAX_TIMER_MS / 1000 + 0.001] as const).map(
    (failureCooldown) => ({
      label: `failureCooldown=${String(failureCooldown)}`,
      options: { failureCooldown },
      expectedFragment: 'failureCooldown',
    }),
  ),
  ...([0, -1, NaN, Infinity, MAX_TIMER_MS / 1000 + 0.001] as const).map((pollInterval) => ({
    label: `pollInterval=${String(pollInterval)}`,
    options: { pollInterval },
    expectedFragment: 'pollInterval',
  })),
  ...([-1, 10, 1.5, NaN, Infinity] as const).map((level) => ({
    label: `compression.level=${String(level)}`,
    options: { compression: { level } },
    expectedFragment: 'compression.level',
  })),
  ...([-1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1] as const).map((minBytes) => ({
    label: `compression.minBytes=${String(minBytes)}`,
    options: { compression: { minBytes } },
    expectedFragment: 'compression.minBytes',
  })),
]

test('invalid options are rejected on the client and on a cache', () => {
  const redis = createFakeRedis()
  const baseClient = createTestClient({ redis })

  for (const { label, options, expectedFragment } of INVALID_OPTION_CASES) {
    assert.throws(
      () => createTestClient({ redis, ...options }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes(expectedFragment),
      `Expected client validation failure for ${label}`,
    )

    assert.throws(
      () => baseClient.cache({ key: 'k', fetch: async () => 'v', ...options }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes(expectedFragment),
      `Expected cache override validation failure for ${label}`,
    )
  }
})

test('empty prefixes, cache names and keys are rejected', async () => {
  const redis = createFakeRedis()
  const rejects = (fragment: string) => (err: unknown) =>
    err instanceof SwrValidationError && err.message.includes(fragment)

  assert.throws(() => createTestClient({ redis, prefix: '' }), rejects('prefix'))
  const swr = createTestClient({ redis })
  assert.throws(() => swr.cache({ name: '', key: 'k', fetch: async () => 'v' }), rejects('name'))
  assert.throws(() => swr.cache({ key: '', fetch: async () => 'v' }), rejects('key'))
  const dynamic = swr.cache({ key: () => '', fetch: async () => 'v' })
  assert.throws(() => dynamic.key(), rejects('key'))
  await assert.rejects(dynamic.get(), rejects('key'))
  await assert.rejects(swr.invalidateKeys(['']), rejects('key'))
})

// setup() wires its own client, so these two cover the wiring of createSwrClientFrom.
test('a client built outside setup() invalidates the keys it is given', async () => {
  const redis = createFakeRedis()
  const swr = createTestClient({ redis })
  let fetches = 0
  const cache = swr.cache({ key: 'k', fetch: async () => ++fetches })
  await cache.get()

  await swr.invalidateKeys(['k'])
  assert.equal(await cache.get(), 2)
})

test('a serverless client built outside setup() hands a refresh to waitUntil', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  const tracked: Promise<unknown>[] = []
  const swr = createTestClient({
    redis,
    runtime: 'serverless',
    ttl: 1,
    waitUntil: (promise) => tracked.push(promise),
  })
  const cache = swr.cache({ key: 'k', fetch: async () => 'new' })
  await cache.set(undefined, 'old')
  redis.advanceTime(1500)

  // Without waitUntil, a serverless caller waits for its refresh.
  assert.equal(await cache.get(), 'old')
  assert.equal(tracked.length, 1)
  await swr.drain()
})

test('invalidateKeys checks every key before evicting any', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true })
  const cache = swr.cache({ key: 'a', fetch: source() })
  await cache.set(undefined, 'kept')
  // Only memory still holds it, so a get shows whether memory was evicted.
  await peer.invalidate('a')

  await assert.rejects(swr.invalidateKeys(['a', '']), SwrValidationError)
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'kept', source: 'memory' })
})

test('ttl and stale merged across client and cache stay under the Redis TTL cap', () => {
  const redis = createFakeRedis()
  const halfMaxPlusOne = Math.floor(Number.MAX_SAFE_INTEGER / 2000) + 1

  const clientWithHighTtl = createTestClient({ redis, ttl: halfMaxPlusOne })
  assert.throws(
    () =>
      clientWithHighTtl.cache({
        key: 'cross-ttl-high-stale',
        stale: halfMaxPlusOne,
        fetch: async () => 'v',
      }),
    SwrValidationError,
  )
  clientWithHighTtl.cache({
    key: 'cross-ttl-no-stale',
    stale: 0,
    fetch: async () => 'v',
  })

  const clientWithHighStale = createTestClient({
    redis,
    stale: Math.floor(Number.MAX_SAFE_INTEGER / 2000),
  })
  assert.throws(
    () =>
      clientWithHighStale.cache({
        key: 'cross-mult-high-ttl',
        ttl: halfMaxPlusOne,
        fetch: async () => 'v',
      }),
    SwrValidationError,
  )
  clientWithHighStale.cache({
    key: 'cross-mult-max-ttl',
    ttl: Math.floor(Number.MAX_SAFE_INTEGER / 2000),
    fetch: async () => 'v',
  })

  // A callback ttl is always positive, so an oversized stale alone fails every write.
  assert.throws(
    () =>
      createTestClient({ redis }).cache({
        key: 'callback-ttl-oversized-stale',
        ttl: () => 1,
        stale: Math.floor(Number.MAX_SAFE_INTEGER / 1000) + 1,
        fetch: async () => 'v',
      }),
    SwrValidationError,
  )
})

for (const { name, options } of [
  { name: 'omitted', options: {} },
  { name: 'false', options: { memory: false } },
] as const) {
  test(`memory ${name} reads Redis every time`, async (t) => {
    const { swr, source } = setup(t, options)
    const cache = swr.cache({ key: 'k', fetch: source('v') })

    await cache.get()
    assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'v', source: 'redis' })
  })
}

test('invalid memory options are rejected', () => {
  const redis = createFakeRedis()

  for (const maxEntries of [0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(
      () => createTestClient({ redis, memory: { maxEntries } }),
      (err: unknown) =>
        err instanceof SwrValidationError && err.message.includes('memory.maxEntries'),
      `Expected failure for memory.maxEntries=${String(maxEntries)}`,
    )
  }

  for (const maxTtl of [0, -5, NaN, Infinity, -Infinity]) {
    assert.throws(
      () => createTestClient({ redis, memory: { maxTtl } }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes('memory.maxTtl'),
      `Expected failure for memory.maxTtl=${String(maxTtl)}`,
    )
  }
})

test('boundary values are accepted on the client and on a cache', () => {
  const redis = createFakeRedis()

  const boundaryOptions = [
    {
      ttl: 0.1,
      stale: 0,
      lockTtl: 0.05,
      fetchTimeout: 0.05,
      staleWait: 0,
      failureCooldown: 0,
      pollInterval: 0.001,
      compression: false,
    },
    {
      ttl: 1,
      stale: 1,
      compression: true,
    },
    {
      ttl: Math.floor(Number.MAX_SAFE_INTEGER / 1000),
      stale: 0,
    },
    {
      compression: { level: 0, minBytes: 0 },
    },
    {
      compression: { level: 9, minBytes: Number.MAX_SAFE_INTEGER },
      pollInterval: MAX_TIMER_MS / 1000,
      lockTtl: MAX_TIMER_MS / 1000,
      fetchTimeout: MAX_TIMER_MS / 1000,
      staleWait: Infinity,
      failureCooldown: MAX_TIMER_MS / 1000,
    },
  ]

  for (const [idx, options] of boundaryOptions.entries()) {
    const client = createTestClient({
      redis,
      memory: { maxEntries: 1, maxTtl: 0.1 },
      ...options,
    })
    client.cache({
      key: `boundary-${idx}`,
      fetch: async () => 'ok',
      ...options,
    })
  }

  // A dynamic ttl callback is accepted without being invoked at registration time.
  createTestClient({ redis }).cache({
    key: 'dynamic-ttl-config',
    ttl: () => assert.fail('ttl callback must not run at registration'),
    fetch: async () => 'ok',
  })
})

test('a cache inherits the client ttl and stale unless it sets its own', async (t) => {
  const { swr, source } = setup(t, { ttl: 0.2, stale: 0 })
  let calls = 0
  const inherited = swr.cache({ key: 'inherited', fetch: source(null) })
  const overridden = swr.cache({
    key: 'overridden',
    ttl: ({ value }) => {
      calls++
      assert.equal(value, null)
      return 1
    },
    stale: 3,
    fetch: source(null),
  })

  assert.deepEqual((await inherited.getWithMeta()).timing, {
    cachedAtMs: 1000,
    freshUntilMs: 1200,
    expiresAtMs: 1200,
  })
  assert.deepEqual((await overridden.getWithMeta()).timing, {
    cachedAtMs: 1000,
    freshUntilMs: 2000,
    expiresAtMs: 5000,
  })
  assert.equal(calls, 1)
})

test('the default stale window is four times the ttl', async (t) => {
  const { swr, source } = setup(t, { ttl: 2 })
  const cache = swr.cache({ key: 'k', fetch: source(null) })

  assert.deepEqual((await cache.getWithMeta()).timing, {
    cachedAtMs: 1000,
    freshUntilMs: 3000,
    expiresAtMs: 11_000,
  })
})

test('a per-call staleWait is validated even when memory serves the call', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const cache = swr.cache({ key: 'k', fetch: source('value') })
  assert.equal(await cache.get(), 'value')
  for (const staleWait of [-1, NaN, -Infinity, MAX_TIMER_MS / 1000 + 0.001]) {
    await assert.rejects(
      cache.get(undefined, { staleWait }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes('staleWait'),
      `staleWait=${staleWait}`,
    )
  }
  for (const staleWait of [0, 0.5, Infinity]) {
    assert.equal(await cache.get(undefined, { staleWait }), 'value')
  }
})

test('timing options merge field by field, and zero disables staleWait and cooldown', () => {
  const client = resolveClientOptions({
    codec: testCodec,
    fetchTimeout: 5,
    staleWait: 0.25,
    failureCooldown: 0,
  })
  const cache = resolveCacheOptions(client, {
    key: 'k',
    fetch: async () => 'v',
    staleWait: 0,
    lockTtl: 0.5,
  })
  assert.equal(cache.fetchTimeoutMs, 5000)
  assert.equal(cache.staleWaitMs, 0)
  assert.equal(cache.failureCooldownMs, 0)
  assert.equal(cache.lockTtlMs, 500)

  const defaults = resolveCacheOptions(resolveClientOptions({ codec: testCodec }), {
    key: 'k',
    fetch: async () => 'v',
    staleWait: Infinity,
  })
  assert.equal(defaults.fetchTimeoutMs, DEFAULTS.fetchTimeout * 1000)
  assert.equal(defaults.staleWaitMs, Infinity)
  assert.equal(defaults.failureCooldownMs, DEFAULTS.failureCooldown * 1000)
  assert.equal(defaults.lockTtlMs, DEFAULTS.lockTtl * 1000)
})

test('a cache inherits the client compression unless it sets its own', () => {
  const client = resolveClientOptions({ codec: testCodec, compression: false })
  const cache = (compression?: SwrSharedOptions['compression']) =>
    resolveCacheOptions(client, { key: 'k', fetch: async () => 'v', compression }).compression

  assert.deepEqual(cache(), resolveCompression(false))
  assert.deepEqual(cache({ level: 9 }), resolveCompression({ level: 9 }))
})
