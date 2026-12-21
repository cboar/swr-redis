import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { BSON, ObjectId } from 'bson'
import { SwrCacheError, SwrNoCache, SwrWriteBatch } from '../src/index.ts'
import { bsonCodec, type BsonCodecOptions } from '../src/codecs/bson.ts'
import { jsonCodec } from '../src/codecs/json.ts'
import { msgpackrCodec } from '../src/codecs/msgpackr.ts'
import { encodeEnvelope, testCodec } from './helpers/envelope.ts'
import { setup, valueAndSource } from './helpers/setup.ts'

const bson = bsonCodec({ BSON, deserialize: { promoteBuffers: true } })

for (const { name, codec, value } of [
  {
    name: 'bson keeps ObjectId, Date and Buffer',
    codec: bson,
    value: {
      id: new ObjectId(),
      date: new Date('2026-01-01T00:00:00Z'),
      data: Buffer.from('hello'),
      nested: [null, true, 1.25, 'text', { count: 2 }],
    },
  },
  { name: 'bson keeps a top-level null', codec: bson, value: null },
  { name: 'bson keeps a top-level undefined', codec: bson, value: undefined },
  {
    name: 'msgpackr keeps Map, BigInt and Buffer',
    codec: msgpackrCodec(),
    value: { map: new Map([[1, 'one']]), big: 2n ** 60n, data: Buffer.from('hello') },
  },
  { name: 'json keeps a top-level undefined', codec: jsonCodec(), value: undefined },
]) {
  test(`${name} through Redis`, async (t) => {
    const { swr, source } = setup(t, { codec })
    const cache = swr.cache({ key: 'k', fetch: source(value) })

    await cache.get()
    assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value, source: 'redis' })
  })
}

test('msgpackr decodes a Buffer from a view with a nonzero offset', () => {
  const value = { data: Buffer.from('hello') }
  const bytes = msgpackrCodec().encode(value)
  const padded = new Uint8Array(bytes.byteLength + 2)
  padded.set(bytes, 2)

  assert.deepEqual(msgpackrCodec().decode(padded.subarray(2)), value)
})

test('jsonCodec passes the replacer and reviver to JSON', () => {
  const codec = jsonCodec({
    replacer: (key, value) => (key === 'secret' ? undefined : value),
    reviver: (key, value) => (key === 'at' ? new Date(value as string) : value),
  })
  const at = new Date('2026-01-01T00:00:00Z')

  assert.deepEqual(codec.decode(codec.encode({ at, secret: 'hidden' })), { at })
})

test('bsonCodec takes type options from `from` and lets `deserialize` override them', () => {
  type TypeOptions = NonNullable<BsonCodecOptions['deserialize']>
  const seen: (TypeOptions | undefined)[] = []
  const fake: BsonCodecOptions['BSON'] = {
    serialize: () => new Uint8Array(0),
    deserialize: (_bytes, options) => {
      seen.push(options)
      return { v: undefined }
    },
  }
  const inherited: TypeOptions = {
    promoteLongs: false,
    promoteValues: false,
    promoteBuffers: true,
    useBigInt64: true,
    bsonRegExp: true,
  }
  const from = { bsonOptions: { ...inherited, ignoreUndefined: true } }
  const bytes = new Uint8Array(0)

  bsonCodec({ BSON: fake, from }).decode(bytes)
  bsonCodec({ BSON: fake, from, deserialize: { promoteLongs: true, useBigInt64: false } }).decode(
    bytes,
  )
  bsonCodec({ BSON: fake }).decode(bytes)
  assert.deepEqual(seen, [inherited, { ...inherited, promoteLongs: true, useBigInt64: false }, {}])
})

test('a cache codec overrides the client codec', async (t) => {
  const { swr, peer, source } = setup(t, { codec: jsonCodec() })
  const counts = {
    encode: (value: Map<string, number>) => Buffer.from(JSON.stringify([...value])),
    decode: (bytes: Uint8Array) =>
      new Map<string, number>(JSON.parse(Buffer.from(bytes).toString())),
  }
  const plain = swr.cache({ key: 'plain', fetch: source({ text: 'hello' }) })
  const mapped = swr.cache({ key: 'mapped', codec: counts, fetch: source(new Map([['a', 42]])) })

  await plain.get()
  await mapped.get()
  assert.deepEqual(await peer.read('plain'), { text: 'hello' })
  assert.deepEqual(await valueAndSource(mapped.getWithMeta()), {
    value: new Map([['a', 42]]),
    source: 'redis',
  })
})

test('class-based codecs keep their this binding on every path', async (t) => {
  class PrefixCodec {
    readonly prefix: string
    constructor(prefix: string) {
      this.prefix = prefix
    }
    encode(value: unknown) {
      return Buffer.from(this.prefix + JSON.stringify(value))
    }
    decode<T>(bytes: Uint8Array): T {
      return JSON.parse(Buffer.from(bytes).toString().slice(this.prefix.length))
    }
  }
  const { swr, source } = setup(t, { codec: new PrefixCodec('client:') })
  const labels = swr.cache({
    key: (id: string) => `label:${id}`,
    codec: new PrefixCodec('label:'),
    fetch: source(),
  })
  const counts = swr.cache({ key: (id: string) => `count:${id}`, fetch: source() })
  // The secondary without a codec uses this cache's, here the client's.
  const primary = swr.cache({
    key: 'primary',
    fetch: source(
      new SwrWriteBatch({
        primary: { ok: true },
        secondary: [
          { key: labels.key('a'), value: 'heading', codec: new PrefixCodec('label:') },
          { key: counts.key('a'), value: 3 },
        ],
      }),
    ),
  })

  assert.deepEqual(await primary.get(), { ok: true })
  assert.deepEqual(await primary.get(), { ok: true })
  assert.equal(await labels.get('a'), 'heading')
  assert.equal(await counts.get('a'), 3)
  await labels.set('b', 'explicit')
  assert.equal(await labels.get('b'), 'explicit')
})

function countingCodec() {
  const codec = {
    decodes: 0,
    encode: (value: unknown) => testCodec.encode(value),
    decode: (bytes: Uint8Array) => {
      codec.decodes++
      return testCodec.decode(bytes)
    },
  }
  return codec
}

test('valueMode decoded returns the codec output from fetch, memory and Redis', async (t) => {
  const { swr, source } = setup(t, { codec: jsonCodec(), memory: true })
  const at = new Date('2026-01-01T00:00:00Z')
  const cache = swr.cache({ key: 'k', fetch: source({ at }) })
  const decoded = { at: at.toISOString() }

  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: decoded, source: 'fetch' })
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: decoded, source: 'memory' })
  assert.deepEqual(await valueAndSource(cache.getWithMeta(undefined, { memory: false })), {
    value: decoded,
    source: 'redis',
  })
})

test('valueMode decoded returns the codec output for SwrNoCache and direct fetches', async (t) => {
  const { swr, redis, source } = setup(t, { codec: jsonCodec() })
  const at = new Date('2026-01-01T00:00:00Z')
  const decoded = { at: at.toISOString() }
  const cache = swr.cache({ key: 'k', fetch: source(new SwrNoCache({ at }), { at }) })

  assert.deepEqual(await cache.get(), decoded)
  redis.fail('get')
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: decoded, source: 'direct' })
})

test('valueMode original returns the fetched object without decoding', async (t) => {
  const { swr, source } = setup(t, { memory: true, valueMode: 'original' })
  const codec = countingCodec()
  const fetched = { tag: 'v' }
  const cache = swr.cache({ key: 'k', codec, fetch: source(fetched) })

  assert.equal(await cache.get(), fetched)
  assert.equal(await cache.get(), fetched)
  assert.equal(codec.decodes, 0)
})

test('an expired entry is not decoded', async (t) => {
  const { swr, peer, source } = setup(t, { valueMode: 'original' })
  await peer.expired('k', 'old')
  const codec = countingCodec()
  const cache = swr.cache({ key: 'k', codec, fetch: source('new') })

  assert.equal(await cache.get(), 'new')
  assert.equal(codec.decodes, 0)
})

const unreadable = new Error('cannot decode')
const failing = {
  encode: (value: string) => testCodec.encode(value),
  decode: (bytes: Uint8Array) => {
    const value = testCodec.decode(bytes) as string
    if (value === 'corrupt') throw unreadable
    return value
  },
}

test('a corrupt payload on the first read rejects without fetching', async (t) => {
  const { swr, peer, source, events } = setup(t)
  await peer.fresh('k', 'corrupt')
  const cache = swr.cache({ key: 'k', codec: failing, fetch: source() })

  await assert.rejects(cache.get(), (e) => e === unreadable)
  assert.deepEqual(events.errors(), [
    { type: 'error', reason: 'unreadable', key: 'k', err: unreadable },
  ])
  assert.deepEqual(events.labels(), ['error:unreadable', 'get:failed'])
  await assert.rejects(cache.get(), (e) => e === unreadable)
})

test('a corrupt payload seen by a cold waiter rejects without fetching', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', codec: failing, fetch: source() })

  const pending = assert.rejects(cache.get(), (e) => e === unreadable)
  await setImmediate()
  await peer.commit('k', 'corrupt')
  await tick(1)
  await pending
  assert.deepEqual(events.labels(), ['error:unreadable', 'get:failed'])
})

test('a corrupt payload seen by a stale waiter serves stale', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', codec: failing, fetch: source() })

  const pending = cache.get()
  await setImmediate()
  await peer.commit('k', 'corrupt')
  await tick(1)
  assert.equal(await pending, 'old')
  assert.deepEqual(events.errors(), [
    { type: 'error', reason: 'unreadable', key: 'k', err: unreadable },
  ])
  assert.deepEqual(events.labels(), ['error:unreadable', 'get:redis:stale'])
})

test('a corrupt payload on a re-read stops a later outage from serving memory', async (t) => {
  const { swr, redis, peer, source, tick } = setup(t, { memory: { maxTtl: 2 } })
  await peer.fresh('k', 'v', {
    freshUntilMs: Date.now() + 10_000,
    expiresAtMs: Date.now() + 20_000,
  })
  const cache = swr.cache({ key: 'k', codec: failing, fetch: source('direct') })
  await cache.get()
  await peer.fresh('k', 'corrupt', {
    freshUntilMs: Date.now() + 10_000,
    expiresAtMs: Date.now() + 20_000,
  })
  await tick(2000)
  await assert.rejects(cache.get(), (e) => e === unreadable)
  redis.fail('get')

  assert.deepEqual(await valueAndSource(cache.getWithMeta()), {
    value: 'direct',
    source: 'direct',
  })
})

test('a payload that does not decompress is unreadable and not refetched', async (t) => {
  const { swr, peer, source, events } = setup(t)
  const now = Date.now()
  const buffer = encodeEnvelope(
    { value: 'raw', cachedAtMs: now, freshUntilMs: now + 1000, expiresAtMs: now + 2000 },
    testCodec,
    false,
  )
  // Marks the raw payload as compressed.
  buffer[4] = 2
  await peer.raw('k', buffer)
  const cache = swr.cache({ key: 'k', fetch: source() })

  await assert.rejects(cache.get(), { code: 'ZSTD_error_prefix_unknown' })
  assert.deepEqual(events.labels(), ['error:unreadable', 'get:failed'])
})

const unknownFormat = () => {
  const now = Date.now()
  const buffer = encodeEnvelope({
    value: 'newer format',
    cachedAtMs: now - 2000,
    freshUntilMs: now - 1000,
    expiresAtMs: now + 5000,
  })
  buffer[0] = 2
  return buffer
}

test('an entry in an unknown format reads as a miss and is overwritten', async (t) => {
  const { swr, peer, source, events } = setup(t)
  // Inside the stale window, so a readable entry would be served stale.
  await peer.raw('k', unknownFormat())
  const cache = swr.cache({ key: 'k', fetch: source('fetched') })

  assert.equal(await cache.get(), 'fetched')
  assert.deepEqual(events.labels(), ['error:unreadable', 'fetch:miss:ok', 'get:fetch'])
  assert.deepEqual(events.errors(), [
    {
      type: 'error',
      reason: 'unreadable',
      key: 'k',
      err: new SwrCacheError('Unknown cache entry format for key "k"'),
    },
  ])
  assert.equal(await peer.read('k'), 'fetched')
})

test('a waiter skips an entry in an unknown format until the owner commits', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true })
  await peer.raw('k', unknownFormat())
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await tick(1)
  await tick(1)
  assert.deepEqual(events.labels(), ['error:unreadable'])
  await peer.commit('k', 'committed')
  await tick(1)
  assert.equal(await pending, 'committed')
  assert.deepEqual(events.labels(), ['error:unreadable', 'get:redis'])
})

const rejection = new Error('Cannot encode')
const rejected = { tag: 'new', reject: true }
const rejecting = {
  encode: (value: { tag: string; reject?: boolean }) => {
    if (value.reject) throw rejection
    return testCodec.encode(value)
  },
  decode: (bytes: Uint8Array) => testCodec.decode(bytes) as { tag: string; reject?: boolean },
}

test('an encode error in set rejects and keeps the old entry', async (t) => {
  const { swr, peer, source } = setup(t, { memory: true })
  await peer.fresh('k', { tag: 'old' })
  const cache = swr.cache({ key: 'k', codec: rejecting, fetch: source() })
  await cache.get()

  await assert.rejects(cache.set(undefined, rejected), (e) => e === rejection)
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), {
    value: { tag: 'old' },
    source: 'memory',
  })
  assert.deepEqual(await peer.read('k'), { tag: 'old' })
})

test('an encode error in a cold fetch rejects, writes nothing and cools down', async (t) => {
  const { swr, peer, source, events } = setup(t)
  const cache = swr.cache({ key: 'k', codec: rejecting, fetch: source(rejected) })

  await assert.rejects(cache.get(), (e) => e === rejection)
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'get:failed'])
  assert.equal(await peer.read('k'), null)
  assert.equal(await peer.lockState('k'), 'cooldown')
})

test('an encode error in a stale refresh serves stale and cools down', async (t) => {
  const { swr, peer, source, events } = setup(t, { runtime: 'serverless' })
  await peer.stale('k', { tag: 'old' })
  const cache = swr.cache({ key: 'k', codec: rejecting, fetch: source(rejected) })

  assert.deepEqual(await cache.get(), { tag: 'old' })
  assert.deepEqual(events.labels(), ['fetch:stale:failed', 'get:redis:stale'])
  assert.deepEqual(await peer.read('k'), { tag: 'old' })
  assert.equal(await peer.lockState('k'), 'cooldown')
})

test('an encode error in a batch secondary fails the whole batch', async (t) => {
  const { swr, peer, source, events } = setup(t)
  const cache = swr.cache({
    key: 'k',
    codec: rejecting,
    fetch: source(
      new SwrWriteBatch({
        primary: { tag: 'new' },
        secondary: [{ key: 'k:sec', value: rejected, codec: rejecting }],
      }),
    ),
  })

  await assert.rejects(cache.get(), (e) => e === rejection)
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'get:failed'])
  assert.equal(await peer.read('k'), null)
  assert.equal(await peer.read('k:sec'), null)
  assert.equal(await peer.lockState('k'), 'cooldown')
})
