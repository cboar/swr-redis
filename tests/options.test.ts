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
import { createSwrPaginatedCache } from '../src/pagination/index.ts'
import type { SwrSharedOptions } from '../src/types.ts'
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
  ...([-1, 20, 1.5, NaN, Infinity] as const).map((level) => ({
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
  const client = resolveClientOptions({ codec: testCodec })
  for (const { label, options, expectedFragment } of INVALID_OPTION_CASES) {
    assert.throws(
      () => resolveClientOptions({ codec: testCodec, ...options }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes(expectedFragment),
      `Expected client validation failure for ${label}`,
    )

    assert.throws(
      () => resolveCacheOptions(client, { key: 'k', fetch: async () => 'v', ...options }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes(expectedFragment),
      `Expected cache override validation failure for ${label}`,
    )
  }
})

test('empty prefixes, cache names and keys are rejected', async (t) => {
  const { swr } = setup(t)
  const rejects = (fragment: string) => (err: unknown) =>
    err instanceof SwrValidationError && err.message.includes(fragment)

  assert.throws(() => resolveClientOptions({ codec: testCodec, prefix: '' }), rejects('prefix'))
  assert.throws(() => swr.cache({ name: '', key: 'k', fetch: async () => 'v' }), rejects('name'))
  assert.throws(() => swr.cache({ key: '', fetch: async () => 'v' }), rejects('key'))
  const dynamic = swr.cache({ key: () => '', fetch: async () => 'v' })
  assert.throws(() => dynamic.key(), rejects('key'))
  await assert.rejects(dynamic.get(), rejects('key'))
  await assert.rejects(swr.invalidateKeys(['']), rejects('key'))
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
  const halfMaxPlusOne = Math.floor(Number.MAX_SAFE_INTEGER / 2000) + 1
  const fetch = async () => 'v'

  const clientWithHighTtl = resolveClientOptions({ codec: testCodec, ttl: halfMaxPlusOne })
  assert.throws(
    () => resolveCacheOptions(clientWithHighTtl, { key: 'k', stale: halfMaxPlusOne, fetch }),
    SwrValidationError,
  )
  resolveCacheOptions(clientWithHighTtl, { key: 'k', stale: 0, fetch })

  const clientWithHighStale = resolveClientOptions({
    codec: testCodec,
    stale: Math.floor(Number.MAX_SAFE_INTEGER / 2000),
  })
  assert.throws(
    () => resolveCacheOptions(clientWithHighStale, { key: 'k', ttl: halfMaxPlusOne, fetch }),
    SwrValidationError,
  )
  resolveCacheOptions(clientWithHighStale, {
    key: 'k',
    ttl: Math.floor(Number.MAX_SAFE_INTEGER / 2000),
    fetch,
  })

  // A callback ttl is always positive, so an oversized stale alone fails every write.
  assert.throws(
    () =>
      resolveCacheOptions(resolveClientOptions({ codec: testCodec }), {
        key: 'k',
        ttl: () => 1,
        stale: Math.floor(Number.MAX_SAFE_INTEGER / 1000) + 1,
        fetch,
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
  for (const maxEntries of [0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(
      () => resolveClientOptions({ codec: testCodec, memory: { maxEntries } }),
      (err: unknown) =>
        err instanceof SwrValidationError && err.message.includes('memory.maxEntries'),
      `Expected failure for memory.maxEntries=${String(maxEntries)}`,
    )
  }

  const client = resolveClientOptions({ codec: testCodec, memory: true })
  for (const maxTtl of [0, -5, NaN, -Infinity]) {
    for (const resolve of [
      () => resolveClientOptions({ codec: testCodec, memory: { maxTtl } }),
      () => resolveCacheOptions(client, { key: 'k', fetch: async () => 'ok', memory: { maxTtl } }),
    ]) {
      assert.throws(
        resolve,
        (err: unknown) =>
          err instanceof SwrValidationError && err.message.includes('memory.maxTtl'),
        `Expected failure for memory.maxTtl=${String(maxTtl)}`,
      )
    }
  }
})

test('invalid pagination options are rejected', (t) => {
  const { swr } = setup(t)
  const options = { key: () => 'items', fetch: async () => [], pageSize: 2 }
  for (const [fragment, invalid] of [
    ['pageSize', { pageSize: 1.5 }],
    ['prefetchPages', { prefetchPages: -1 }],
    ['ttl', { ttl: -1 }],
    ['stale', { stale: -1 }],
  ] as const) {
    assert.throws(
      () => createSwrPaginatedCache(swr, { ...options, ...invalid }),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes(fragment),
      `Expected failure for ${fragment}`,
    )
  }
})

test('invalid pagination ranges and empty keys are rejected by get', async (t) => {
  const { swr } = setup(t)
  const fetch = async () => []
  const cache = createSwrPaginatedCache(swr, { key: () => 'items', fetch, pageSize: 2 })
  const emptyKey = createSwrPaginatedCache(swr, { key: () => '', fetch, pageSize: 2 })
  for (const [label, get] of [
    ['negative offset', () => cache.get(undefined, { offset: -1, limit: 1 })],
    ['zero limit', () => cache.get(undefined, { offset: 0, limit: 0 })],
    ['unsafe end', () => cache.get(undefined, { offset: Number.MAX_SAFE_INTEGER, limit: 1 })],
    ['empty key', () => emptyKey.get(undefined, { offset: 0, limit: 1 })],
  ] as const) {
    await assert.rejects(get(), SwrValidationError, `Expected failure for ${label}`)
  }
})

test('a client not created by createSwrClient is rejected', (t) => {
  const { swr } = setup(t)

  assert.throws(
    () =>
      createSwrPaginatedCache(
        { ...swr },
        { key: () => 'items', fetch: async () => [], pageSize: 2 },
      ),
    SwrValidationError,
  )
})

test('boundary values are accepted on the client and on a cache', () => {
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
      compression: { level: 19, minBytes: Number.MAX_SAFE_INTEGER },
      pollInterval: MAX_TIMER_MS / 1000,
      lockTtl: MAX_TIMER_MS / 1000,
      fetchTimeout: MAX_TIMER_MS / 1000,
      staleWait: Infinity,
      failureCooldown: MAX_TIMER_MS / 1000,
    },
  ]

  for (const options of boundaryOptions) {
    const client = resolveClientOptions({
      codec: testCodec,
      memory: { maxEntries: 1, maxTtl: 0.1 },
      ...options,
    })
    resolveCacheOptions(client, { key: 'k', fetch: async () => 'ok', ...options })
  }
  const withInfiniteMaxTtl = resolveClientOptions({
    codec: testCodec,
    memory: { maxTtl: Infinity },
  })
  resolveCacheOptions(withInfiniteMaxTtl, {
    key: 'k',
    fetch: async () => 'ok',
    memory: { maxTtl: Infinity },
  })

  // A dynamic ttl callback is accepted without being invoked at registration time.
  resolveCacheOptions(resolveClientOptions({ codec: testCodec }), {
    key: 'k',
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
    memory: { maxTtl: 3 },
  })
  const cache = resolveCacheOptions(client, {
    key: 'k',
    fetch: async () => 'v',
    staleWait: 0,
    lockTtl: 0.5,
    memory: {},
  })
  assert.equal(cache.fetchTimeoutMs, 5000)
  assert.equal(cache.staleWaitMs, 0)
  assert.equal(cache.failureCooldownMs, 0)
  assert.equal(cache.lockTtlMs, 500)
  assert.equal(cache.memoryEnabled, true)
  assert.equal(cache.memoryMaxTtlMs, 3000)
  const unbounded = resolveCacheOptions(client, {
    key: 'k',
    fetch: async () => 'v',
    memory: { maxTtl: Infinity },
  })
  assert.equal(unbounded.memoryMaxTtlMs, Infinity)

  const plainClient = resolveClientOptions({ codec: testCodec })
  const defaults = resolveCacheOptions(plainClient, {
    key: 'k',
    fetch: async () => 'v',
    staleWait: Infinity,
  })
  assert.equal(defaults.fetchTimeoutMs, DEFAULTS.fetchTimeout * 1000)
  assert.equal(defaults.staleWaitMs, Infinity)
  assert.equal(defaults.failureCooldownMs, DEFAULTS.failureCooldown * 1000)
  assert.equal(defaults.lockTtlMs, DEFAULTS.lockTtl * 1000)

  const noClientMemory = resolveCacheOptions(plainClient, {
    key: 'k',
    fetch: async () => 'v',
    memory: { maxTtl: 5 },
  })
  assert.equal(noClientMemory.memoryEnabled, false)
})

test('a cache inherits the client compression unless it sets its own', () => {
  const client = resolveClientOptions({ codec: testCodec, compression: false })
  const cache = (compression?: SwrSharedOptions['compression']) =>
    resolveCacheOptions(client, { key: 'k', fetch: async () => 'v', compression }).compression

  assert.deepEqual(cache(), resolveCompression(false))
  assert.deepEqual(cache({ level: 9 }), resolveCompression({ level: 9 }))
})
