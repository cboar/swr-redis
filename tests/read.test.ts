import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrNoCache, SwrValidationError } from '../src/index.ts'
import { setup, valueAndSource } from './helpers/setup.ts'

test('getWithMeta reports source and timing for fetch, memory, Redis and stale hits', async (t) => {
  const { swr, source, tick } = setup(t, { memory: true, ttl: 2, stale: ({ ttl }) => ttl * 2 })
  const cache = swr.cache({ key: 'k', fetch: source('v', 'unused') })
  const timing = { cachedAtMs: 1000, freshUntilMs: 3000, expiresAtMs: 7000 }

  assert.deepEqual(await cache.getWithMeta(), { value: 'v', source: 'fetch', timing })
  await tick(500)
  assert.deepEqual(await cache.getWithMeta(), { value: 'v', source: 'memory', timing })
  assert.deepEqual(await cache.getWithMeta(undefined, { memory: false }), {
    value: 'v',
    source: 'redis',
    timing,
  })
  await tick(2000)
  assert.deepEqual(await cache.getWithMeta(), { value: 'v', source: 'redis', timing })
})

test('a reader follows the stored freshness, not its own ttl', async (t) => {
  const { swr, peer, source } = setup(t)
  await peer.fresh('k', 'writer', { freshUntilMs: Date.now() + 1 })
  const cache = swr.cache({
    key: 'k',
    ttl: () => assert.fail('a reader does not resolve its ttl'),
    fetch: source(),
  })

  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'writer', source: 'redis' })
})

test('an entry at its expiresAtMs is a cold miss while Redis still holds it', async (t) => {
  const { swr, peer, source } = setup(t)
  // Redis keeps it 1 ms longer, as with expiry lagging the header.
  await peer.expired('k', 'writer')
  const cache = swr.cache({ key: 'k', fetch: source('origin') })

  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'origin', source: 'fetch' })
})

for (const { value, ttl } of [
  { value: null, ttl: 0.25 },
  { value: 'found', ttl: 2.1 },
]) {
  test(`a cold fetch of ${value} resolves the ttl callback once`, async (t) => {
    const { swr, source } = setup(t, { stale: ({ ttl }) => ttl })
    const inputs: unknown[] = []
    const cache = swr.cache({
      key: (id: string) => `ttl:${id}`,
      ttl: (input) => {
        inputs.push(input)
        return ttl
      },
      fetch: source(value),
    })

    assert.deepEqual(await cache.getWithMeta('id'), {
      value,
      source: 'fetch',
      timing: { cachedAtMs: 1000, freshUntilMs: 1000 + ttl * 1000, expiresAtMs: 1000 + ttl * 2000 },
    })
    assert.equal((await cache.getWithMeta('id')).source, 'redis')
    assert.deepEqual(inputs, [{ context: 'id', key: 'ttl:id', value }])
  })

  test(`set of ${value} resolves the ttl callback with its context`, async (t) => {
    const { swr, source } = setup(t, { stale: ({ ttl }) => ttl })
    const inputs: unknown[] = []
    const cache = swr.cache({
      key: (id: string) => `set:${id}`,
      ttl: (input) => {
        inputs.push(input)
        return ttl
      },
      fetch: source(),
    })

    await cache.set('id', value)
    assert.deepEqual(inputs, [{ context: 'id', key: 'set:id', value }])
    assert.deepEqual(await cache.getWithMeta('id'), {
      value,
      source: 'redis',
      timing: { cachedAtMs: 1000, freshUntilMs: 1000 + ttl * 1000, expiresAtMs: 1000 + ttl * 2000 },
    })
  })
}

test('set expires the Redis key with the entry', async (t) => {
  const { swr, peer, source, tick } = setup(t, { ttl: 2, stale: 2 })
  const cache = swr.cache({ key: 'k', fetch: source() })

  await cache.set(undefined, 'v')
  assert.equal(await peer.read('k'), 'v')
  // Half a second past the 4 s lifetime.
  await tick(4500)
  assert.equal(await peer.read('k'), null)
})

test('a stale refresh resolves the lifetime of its new value', async (t) => {
  const { swr, source, tick } = setup(t)
  const inputs: unknown[] = []
  const cache = swr.cache({
    key: 'k',
    stale: ({ ttl }) => ttl * 2,
    ttl: (input) => {
      inputs.push(input)
      return input.value === null ? 0.2 : 5
    },
    fetch: source(null, 'recovered'),
  })

  await cache.get()
  await tick(300)
  assert.equal(await cache.get(), null)
  await swr.drain()
  assert.deepEqual(await cache.getWithMeta(), {
    value: 'recovered',
    source: 'redis',
    timing: { cachedAtMs: 1300, freshUntilMs: 6300, expiresAtMs: 16_300 },
  })
  assert.deepEqual(inputs, [
    { context: undefined, key: 'k', value: null },
    { context: undefined, key: 'k', value: 'recovered' },
  ])
})

const invalidResults = [
  ...[0, -1, NaN, Infinity, -Infinity, '5', undefined, null].map((result) => ['ttl', result]),
  ...[-1, NaN, Infinity, -Infinity, '5', undefined, null].map((result) => ['stale', result]),
] as ['ttl' | 'stale', number][]

function lifetimeCallbacks(option: 'ttl' | 'stale', invalid: number) {
  const state = { invalid: false }
  const resolve = (name: 'ttl' | 'stale') => () => (state.invalid && option === name ? invalid : 1)
  return { state, ttl: resolve('ttl'), stale: resolve('stale') }
}

test('an invalid ttl or stale result fails a cold fetch and cools down', async (t) => {
  const { swr, peer, source } = setup(t)
  for (const [i, [option, invalid]] of invalidResults.entries()) {
    const { state, ttl, stale } = lifetimeCallbacks(option, invalid)
    state.invalid = true
    const cache = swr.cache({ key: `k${i}`, ttl, stale, fetch: source('v') })

    await assert.rejects(cache.get(), SwrValidationError, `${option}=${String(invalid)}`)
    assert.equal(await peer.read(`k${i}`), null)
    assert.equal(await peer.lockState(`k${i}`), 'cooldown')
  }
})

test('an invalid ttl or stale result fails a stale refresh and keeps the entry', async (t) => {
  const { swr, peer, source } = setup(t, { runtime: 'serverless' })
  for (const [i, [option, invalid]] of invalidResults.entries()) {
    const { state, ttl, stale } = lifetimeCallbacks(option, invalid)
    state.invalid = true
    await peer.stale(`k${i}`, 'old')
    const cache = swr.cache({ key: `k${i}`, ttl, stale, fetch: source('v') })

    await assert.rejects(cache.get(), SwrValidationError, `${option}=${String(invalid)}`)
    assert.equal(await peer.read(`k${i}`), 'old')
    assert.equal(await peer.lockState(`k${i}`), 'cooldown')
  }
})

test('an invalid ttl or stale result fails set without changing the entry', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true })
  for (const [i, [option, invalid]] of invalidResults.entries()) {
    const { state, ttl, stale } = lifetimeCallbacks(option, invalid)
    const cache = swr.cache({ key: `k${i}`, ttl, stale, fetch: source() })
    await cache.set(undefined, 'old')
    state.invalid = true

    await assert.rejects(cache.set(undefined, 'new'), SwrValidationError)
    assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'old', source: 'memory' })
    assert.equal(await peer.read(`k${i}`), 'old')
  }
})

function throwingTtl() {
  const err = new Error('ttl failed')
  const state = { throws: false }
  const ttl = () => {
    if (state.throws) throw err
    return 1
  }
  return { err, state, ttl }
}

test('a throwing ttl callback fails a cold fetch and cools down', async (t) => {
  const { swr, peer, source } = setup(t)
  const { err, state, ttl } = throwingTtl()
  state.throws = true
  const cache = swr.cache({ key: 'k', ttl, fetch: source('v') })

  await assert.rejects(cache.get(), (e) => e === err)
  assert.equal(await peer.read('k'), null)
  assert.equal(await peer.lockState('k'), 'cooldown')
})

test('a throwing ttl callback in a stale refresh serves stale and cools down', async (t) => {
  const { swr, peer, source } = setup(t, { runtime: 'serverless' })
  const { state, ttl } = throwingTtl()
  state.throws = true
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', ttl, fetch: source('v') })

  assert.equal(await cache.get(), 'old')
  assert.equal(await peer.read('k'), 'old')
  assert.equal(await peer.lockState('k'), 'cooldown')
})

test('a throwing ttl callback fails set without changing the entry', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true })
  const { err, state, ttl } = throwingTtl()
  const cache = swr.cache({ key: 'k', ttl, fetch: source() })
  await cache.set(undefined, 'old')
  state.throws = true

  await assert.rejects(cache.set(undefined, 'new'), (e) => e === err)
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'old', source: 'memory' })
  assert.equal(await peer.lockState('k'), 'free')
})

test('SwrNoCache values are returned without caching, ttl or encoding', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true, valueMode: 'original' })
  const samples = [{ ok: false }, null, undefined, 0]
  const fetch = source(
    ...samples.flatMap((value) => [new SwrNoCache(value), new SwrNoCache(value)]),
  )
  const cache = swr.cache({
    key: (id: number) => `k${id}`,
    ttl: () => assert.fail('SwrNoCache resolves no ttl'),
    codec: {
      encode: () => assert.fail('SwrNoCache is not encoded'),
      decode: () => assert.fail('SwrNoCache is not decoded'),
    },
    fetch,
  })

  for (const [id, value] of samples.entries()) {
    assert.deepEqual(await cache.getWithMeta(id), { value, source: 'fetch' })
    assert.deepEqual(await cache.getWithMeta(id), { value, source: 'fetch' })
    assert.equal(await peer.read(`k${id}`), null)
    assert.equal(await peer.lockState(`k${id}`), 'free')
  }
})

test('a cold waiter fetches itself when the winner returns SwrNoCache', async (t) => {
  const { swr, source, tick } = setup(t, { timers: true })
  const fetch = source(source.HOLD, 'cached')
  const cache = swr.cache({ key: 'k', fetch })

  const winner = cache.get()
  const call = await fetch.held()
  const waiter = cache.get()
  await setImmediate()
  call.resolve(new SwrNoCache('uncached'))
  await tick(1)
  assert.deepEqual(await Promise.all([winner, waiter]), ['uncached', 'cached'])
  assert.equal((await cache.getWithMeta()).source, 'redis')
})

test('a background SwrNoCache refresh keeps the stale entry and frees the lock', async (t) => {
  const { swr, peer, source } = setup(t)
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source(new SwrNoCache('transient')) })

  assert.equal(await cache.get(), 'old')
  await swr.drain()
  assert.equal(await peer.read('k'), 'old')
  assert.equal(await peer.lockState('k'), 'free')
})

test('a waited-for SwrNoCache refresh returns its value and keeps the stale entry', async (t) => {
  const { swr, peer, source } = setup(t, { runtime: 'serverless' })
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source(new SwrNoCache('transient')) })

  assert.equal(await cache.get(), 'transient')
  assert.equal(await peer.read('k'), 'old')
  assert.equal(await peer.lockState('k'), 'free')
})

test('a stale waiter keeps stale when the refresh returns SwrNoCache', async (t) => {
  const { swr, peer, source, tick } = setup(t, {
    timers: true,
    runtime: 'serverless',
    staleWait: 10,
  })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const winner = cache.get()
  const call = await fetch.held()
  const waiter = cache.get()
  await setImmediate()
  call.resolve(new SwrNoCache('transient'))
  await tick(1)
  assert.deepEqual(await Promise.all([winner, waiter]), ['transient', 'old'])
  assert.equal(await peer.lockState('k'), 'free')
})

test('a direct fallback reports source direct and no timing', async (t) => {
  const { swr, redis, source } = setup(t)
  redis.fail('get')
  const cache = swr.cache({ key: 'k', fetch: source('v', new SwrNoCache('nc')) })

  assert.deepEqual(await cache.getWithMeta(), { value: 'v', source: 'direct' })
  assert.deepEqual(await cache.getWithMeta(), { value: 'nc', source: 'direct' })
})
