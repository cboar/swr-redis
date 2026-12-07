import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrWriteBatch } from '../src/index.ts'
import { setup, valueAndSource } from './helpers/setup.ts'

test('caches with the same key share one memory entry', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const a = swr.cache({ key: 'k', fetch: source('v') })
  const b = swr.cache({ key: 'k', fetch: source() })

  assert.equal(await a.get(), 'v')
  assert.deepEqual(await valueAndSource(b.getWithMeta()), { value: 'v', source: 'memory' })
})

test('writes through one cache reach the memory another cache reads', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const a = swr.cache({ key: 'k', fetch: source('v1', 'v2', 'v3') })
  const b = swr.cache({ key: 'k', fetch: source() })
  await a.get()

  await b.set(undefined, 'manual')
  assert.deepEqual(await valueAndSource(a.getWithMeta()), { value: 'manual', source: 'memory' })
  await b.invalidate()
  assert.equal(await a.get(), 'v2')
  await swr.invalidateKeys(['k'])
  assert.equal(await a.get(), 'v3')
})

test('caches on one client share one LRU budget', async (t) => {
  const { swr, source } = setup(t, { memory: { maxEntries: 2 } })
  const a = swr.cache({ key: (id: string) => `a:${id}`, fetch: source('A1') })
  const b = swr.cache({ key: (id: string) => `b:${id}`, fetch: source('B1', 'B2') })

  await a.get('1')
  await b.get('1')
  await a.get('1')
  await b.get('2')
  assert.equal((await a.getWithMeta('1')).source, 'memory')
  assert.equal((await b.getWithMeta('1')).source, 'redis')
})

test('memory keeps a Redis read only until maxTtl after the entry was cached', async (t) => {
  const { swr, peer, source, tick } = setup(t, { memory: { maxEntries: 10, maxTtl: 2 } })
  const now = Date.now()
  await peer.fresh('k', 'v', { freshUntilMs: now + 10_000, expiresAtMs: now + 20_000 })
  await tick(1500)
  const cache = swr.cache({
    key: 'k',
    ttl: () => assert.fail('a reader does not resolve its own ttl'),
    fetch: source(),
  })

  assert.equal((await cache.getWithMeta()).source, 'redis')
  await tick(400)
  assert.equal((await cache.getWithMeta()).source, 'memory')
  await tick(200)
  assert.equal((await cache.getWithMeta()).source, 'redis')
})

test('memory drops an entry at its stored freshness before maxTtl', async (t) => {
  const { swr, peer, source, tick } = setup(t, { memory: { maxEntries: 10, maxTtl: 0.5 } })
  await peer.fresh('k', 'v', { freshUntilMs: Date.now() + 50 })
  const cache = swr.cache({ key: 'k', fetch: source('new') })

  await cache.get()
  await tick(40)
  assert.equal((await cache.getWithMeta()).source, 'memory')
  await tick(20)
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'v', source: 'redis' })
})

for (const { scope, cacheOptions, getOptions } of [
  { scope: 'cache', cacheOptions: { memory: false }, getOptions: undefined },
  { scope: 'request', cacheOptions: {}, getOptions: { memory: false } },
] as const) {
  test(`a ${scope} memory opt-out reads Redis and leaves memory empty`, async (t) => {
    const { swr, source } = setup(t, { memory: true })
    const opted = swr.cache({ key: 'k', ...cacheOptions, fetch: source('v') })
    const shared = swr.cache({ key: 'k', fetch: source() })

    assert.equal((await opted.getWithMeta(undefined, getOptions)).source, 'fetch')
    assert.equal((await opted.getWithMeta(undefined, getOptions)).source, 'redis')
    assert.equal((await shared.getWithMeta()).source, 'redis')
    assert.equal((await shared.getWithMeta()).source, 'memory')
    assert.equal((await opted.getWithMeta(undefined, getOptions)).source, 'redis')
  })

  test(`a ${scope} memory opt-out commit evicts its primary and secondaries`, async (t) => {
    const { swr, peer, source } = setup(t, { memory: true })
    const batch = (tag: string) =>
      new SwrWriteBatch({ primary: `p-${tag}`, secondary: [{ key: 'sec', value: `sec-${tag}` }] })
    const shared = swr.cache({ key: (id: string) => id, fetch: source(batch('old')) })
    const opted = swr.cache({
      key: (id: string) => id,
      ...cacheOptions,
      fetch: source(batch('new')),
    })
    await shared.get('p')
    // Memory still holds both entries, so only the opted-out cache fetches.
    await peer.invalidate('p')

    assert.equal(await opted.get('p', getOptions), 'p-new')
    assert.deepEqual(await valueAndSource(shared.getWithMeta('sec')), {
      value: 'sec-new',
      source: 'redis',
    })
    assert.deepEqual(await valueAndSource(shared.getWithMeta('p')), {
      value: 'p-new',
      source: 'redis',
    })
  })
}

test('set and invalidate on an opted-out cache evict shared memory', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const shared = swr.cache({ key: 'k', fetch: source('v1', 'v2') })
  const opted = swr.cache({ key: 'k', memory: false, fetch: source() })
  await shared.get()

  await opted.set(undefined, 'manual')
  assert.deepEqual(await valueAndSource(shared.getWithMeta()), {
    value: 'manual',
    source: 'redis',
  })
  await opted.invalidate()
  assert.deepEqual(await valueAndSource(shared.getWithMeta()), { value: 'v2', source: 'fetch' })
})

function countingCodec() {
  const codec = {
    decodes: 0,
    encode: (value: string) => Buffer.from(value),
    decode: (bytes: Uint8Array) => {
      codec.decodes++
      return Buffer.from(bytes).toString()
    },
  }
  return codec
}

const batch = () => new SwrWriteBatch({ primary: 'p', secondary: [{ key: 'sec', value: 's' }] })

test('with memory, a batch decodes its primary and its secondaries', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const codec = countingCodec()
  const cache = swr.cache({ key: 'k', codec, fetch: source(batch()) })

  await cache.get()
  assert.equal(codec.decodes, 2)
})

test('without memory, a batch decodes only the primary the caller receives', async (t) => {
  const { swr, source } = setup(t)
  const codec = countingCodec()
  const cache = swr.cache({ key: 'k', codec, fetch: source(batch()) })

  await cache.get()
  assert.equal(codec.decodes, 1)
})

test('without memory, set decodes its value once to check the codec', async (t) => {
  const { swr, source } = setup(t)
  const codec = countingCodec()
  const cache = swr.cache({ key: 'k', codec, fetch: source() })

  await cache.set(undefined, 'v')
  assert.equal(codec.decodes, 1)
})

test('valueMode original decodes nothing on write', async (t) => {
  const { swr, source } = setup(t, { memory: true, valueMode: 'original' })
  const codec = countingCodec()
  const cache = swr.cache({ key: 'k', codec, fetch: source(batch()) })

  await cache.get()
  await cache.set(undefined, 'v')
  assert.equal(codec.decodes, 0)
})

const bytes = {
  encode: (value: unknown) => value as Uint8Array,
  decode: <T>(data: Uint8Array) => data as T,
}

test('memory keeps a compact copy of a small value read from Redis', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true, codec: bytes })
  await peer.fresh('k', Uint8Array.of(1, 2, 3, 4))
  const cache = swr.cache({ key: 'k', codec: bytes, fetch: source() })

  // The decoded value is a view into the whole reply.
  const read = await cache.getWithMeta()
  assert.deepEqual(read.value, Uint8Array.of(1, 2, 3, 4))
  assert.equal(read.value.buffer.byteLength, 4)
  const hit = await cache.getWithMeta()
  assert.equal(hit.source, 'memory')
  assert.equal(hit.value, read.value)
})

test('memory keeps a compact copy of a small value a fetch encodes', async (t) => {
  const { swr, source } = setup(t, { memory: true, codec: bytes })
  const large = new Uint8Array(1024)
  large.set([1, 2, 3, 4])
  const cache = swr.cache({ key: 'k', codec: bytes, fetch: source(large.subarray(0, 4)) })

  const fetched = await cache.getWithMeta()
  assert.deepEqual(fetched.value, Uint8Array.of(1, 2, 3, 4))
  assert.equal(fetched.value.buffer.byteLength, 4)
  const hit = await cache.getWithMeta()
  assert.equal(hit.source, 'memory')
  assert.equal(hit.value, fetched.value)
})

test('set stores a decoded copy, so later changes to the input stay out', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const cache = swr.cache({ key: 'k', fetch: source() })
  const value = { tags: ['original'] }

  await cache.set(undefined, value)
  value.tags.push('changed')
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), {
    value: { tags: ['original'] },
    source: 'memory',
  })
})

test('a stale Redis read does not take a memory slot from a fresh entry', async (t) => {
  const { swr, peer, source } = setup(t, { memory: { maxEntries: 1 } })
  const cache = swr.cache({ key: (id: string) => id, fetch: source() })
  await cache.set('fresh', 'v')
  await peer.stale('stale', 'old')
  await peer.holdLock('stale')

  assert.equal(await cache.get('stale'), 'old')
  assert.equal((await cache.getWithMeta('fresh')).source, 'memory')
})

test('a delayed read cannot repopulate after a completed local write', async (t) => {
  const { swr, redis, peer, source } = setup(t, { memory: true })
  await peer.fresh('k', 'old')
  const read = redis.pause('get', 'after')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await read.entered
  await cache.set(undefined, 'new')
  read.release()
  assert.equal(await pending, 'old')
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'new', source: 'memory' })
})

test('set() during a slow fetch wins and the fetch evicts', async (t) => {
  const { swr, peer, source, events } = setup(t, { memory: true })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const slow = cache.get()
  const call = await fetch.held()
  await cache.set(undefined, 'manual')
  call.resolve('fetched')
  assert.equal(await slow, 'fetched')
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'error:lock_lost', 'get:fetch'])
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), {
    value: 'manual',
    source: 'redis',
  })
  assert.equal(await peer.lockState('k'), 'free')
})

test('a background batch refresh replaces a fresh secondary in memory', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true })
  const cache = swr.cache({
    key: (id: string) => id,
    fetch: source(
      new SwrWriteBatch({ primary: 'p-new', secondary: [{ key: 'sec', value: 'sec-new' }] }),
    ),
  })
  await peer.stale('p', 'p-old')
  await cache.set('sec', 'sec-old')

  assert.equal(await cache.get('p'), 'p-old')
  await swr.drain()
  assert.deepEqual(await valueAndSource(cache.getWithMeta('sec')), {
    value: 'sec-new',
    source: 'memory',
  })
  assert.deepEqual(await valueAndSource(cache.getWithMeta('p')), {
    value: 'p-new',
    source: 'memory',
  })
})
