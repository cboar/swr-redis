import test from 'node:test'
import assert from 'node:assert/strict'
import { BSON, ObjectId } from 'bson'
import { SwrNoCache, SwrWriteBatch, type SwrCodec, type SwrEvent } from '../src/index.ts'
import { ENVELOPE_HEADER_SIZE, readEnvelopeHeader } from '../src/envelope.ts'
import { bsonCodec, type BsonModule, type BsonTypeOptions } from '../src/codecs/bson.ts'
import { jsonCodec } from '../src/codecs/json.ts'
import { msgpackrCodec } from '../src/codecs/msgpackr.ts'
import { createRedisKeys } from '../src/keys.ts'
import { COOLDOWN_MARKER } from '../src/lock.ts'
import { DEFAULTS } from '../src/options.ts'
import { createFakeRedis } from './fake-redis.ts'
import { decodeEnvelope, encodeEnvelope } from './helpers/envelope.ts'
import { useRedisClock } from './helpers/clock.ts'
import { createTestClient } from './helpers/client.ts'
import { interceptPoll } from './helpers/poll.ts'

const mapCodec: SwrCodec<Map<string, number>> = {
  encode: (value) => Buffer.from(JSON.stringify([...value])),
  decode: (bytes) => new Map(JSON.parse(Buffer.from(bytes).toString())),
}

test('BSON codec preserves documented data types through Redis with memory bypassed', async () => {
  let calls = 0
  const value = {
    id: new ObjectId(),
    date: new Date('2026-01-01T00:00:00Z'),
    data: Buffer.from('hello'),
    nested: [null, true, 1.25, 'text', { count: 2 }],
  }
  const swr = createTestClient({
    redis: createFakeRedis(),
    codec: bsonCodec({ BSON, deserialize: { promoteBuffers: true } }),
    memory: false,
  })
  const cache = swr.cache({
    key: 'data',
    fetch: async () => {
      calls++
      return value
    },
  })
  assert.deepEqual(await cache.get(), value)
  const hit = await cache.get()
  assert.deepEqual(hit, value)
  assert.ok(Buffer.isBuffer(hit.data))
  assert.ok(hit.id instanceof ObjectId)
  assert.ok(hit.date instanceof Date)
  assert.equal(calls, 1)

  for (const empty of [null, undefined]) {
    let emptyCalls = 0
    const emptyCache = swr.cache({
      key: `empty:${String(empty)}`,
      fetch: async () => {
        emptyCalls++
        return empty
      },
    })
    assert.equal(await emptyCache.get(), empty)
    assert.equal(await emptyCache.get(), empty)
    assert.equal(emptyCalls, 1)
  }
})

test('msgpackr codec round-trips through Redis and decodes Buffers from non-Buffer views', async () => {
  const value = { map: new Map([[1, 'one']]), big: 2n ** 60n, data: Buffer.from('hello') }
  const codec = msgpackrCodec()
  let calls = 0
  const cache = createTestClient({ redis: createFakeRedis(), codec, memory: false }).cache({
    key: 'msgpackr',
    fetch: async () => {
      calls++
      return value
    },
  })
  await cache.get()
  const hit = await cache.get()
  assert.equal(calls, 1)
  assert.deepEqual(hit, value)
  assert.ok(Buffer.isBuffer(hit.data))

  const bytes = codec.encode(value)
  const padded = new Uint8Array(bytes.byteLength + 2)
  padded.set(bytes, 2)
  const decoded = msgpackrCodec().decode<typeof value>(padded.subarray(2))
  assert.deepEqual(decoded, value)
  assert.ok(Buffer.isBuffer(decoded.data))
})

test('JSON codec preserves top-level undefined through Redis and passes replacer and reviver', async () => {
  let calls = 0
  const cache = createTestClient({
    redis: createFakeRedis(),
    codec: jsonCodec(),
    memory: false,
  }).cache({
    key: 'empty',
    fetch: async () => {
      calls++
      return undefined
    },
  })
  assert.equal(await cache.get(), undefined)
  assert.equal(await cache.get(), undefined)
  assert.equal(calls, 1)

  const custom = jsonCodec({
    replacer: (key, value) => (key === 'secret' ? undefined : value),
    reviver: (key, value) => (key === 'at' ? new Date(value as string) : value),
  })
  assert.deepEqual(
    custom.decode(custom.encode({ at: new Date('2026-01-01T00:00:00Z'), secret: 'hidden' })),
    { at: new Date('2026-01-01T00:00:00Z') },
  )
})

test('BSON codec takes type options from `from`, lets `deserialize` override them, and defaults to none', () => {
  let seen: BsonTypeOptions | undefined
  const BSON: BsonModule = {
    serialize: () => new Uint8Array(0),
    deserialize: (_bytes, options) => {
      seen = options
      return { v: undefined }
    },
  }
  const inherited: BsonTypeOptions = {
    promoteLongs: false,
    promoteValues: false,
    promoteBuffers: true,
    useBigInt64: true,
    bsonRegExp: true,
  }
  const bytes = new Uint8Array(0)
  const from = { bsonOptions: { ...inherited, ignoreUndefined: true } }
  bsonCodec({ BSON, from }).decode(bytes)
  assert.deepEqual(seen, inherited)
  bsonCodec({
    BSON,
    from,
    deserialize: { promoteLongs: true, useBigInt64: false },
  }).decode(bytes)
  assert.deepEqual(seen, { ...inherited, promoteLongs: true, useBigInt64: false })
  bsonCodec({ BSON }).decode(bytes)
  assert.deepEqual(seen, {})
})

test("Value modes: 'decoded' returns codec output on every path, 'original' returns the fetched object", async () => {
  const at = new Date('2026-01-01T00:00:00Z')
  let decodes = 0
  const json = jsonCodec()
  const codec: SwrCodec<unknown> = {
    encode: json.encode,
    decode: (bytes) => {
      decodes++
      return json.decode(bytes)
    },
  }

  const redis = createFakeRedis()
  const decoded = createTestClient({ redis, codec, memory: true })
  const cache = decoded.cache({ key: 'dated', fetch: async () => ({ at }) })
  const decodedValue = { at: at.toISOString() }
  for (const [source, options] of [
    ['fetch', {}],
    ['memory', {}],
    ['redis', { memory: false }],
  ] as const) {
    const result = await cache.getWithMeta(undefined, options)
    assert.equal(result.source, source)
    assert.deepEqual(result.value, decodedValue, source)
  }
  const noCache = decoded.cache({ key: 'skip', fetch: async () => new SwrNoCache({ at }) })
  assert.deepEqual(await noCache.get(), decodedValue)

  const down = createFakeRedis()
  down.getBuffer = async () => {
    throw new Error('Redis down')
  }
  const direct = createTestClient({ redis: down, codec, memory: true }).cache({
    key: 'dated',
    fetch: async () => ({ at }),
  })
  assert.deepEqual(await direct.getWithMeta(), { value: decodedValue, source: 'direct' })

  decodes = 0
  const fetched = { at }
  const original = createTestClient({
    redis: createFakeRedis(),
    codec,
    memory: true,
    valueMode: 'original',
  }).cache({ key: 'dated', fetch: async () => fetched })
  assert.equal(await original.get(), fetched)
  assert.equal(await original.get(), fetched)
  assert.equal(decodes, 0)
})

test('Envelope header v1: fixed field offsets, compression by payload size, and readers skip what they may ignore', () => {
  const smallEnv = { value: 'hi', cachedAtMs: 1000, freshUntilMs: 6000, expiresAtMs: 26000 }
  const smallBuf = encodeEnvelope(smallEnv)
  assert.ok(smallBuf.byteLength > ENVELOPE_HEADER_SIZE)
  assert.equal(smallBuf[0], 1, 'formatVersion')
  assert.equal(smallBuf[1], 0, 'flags')
  assert.equal(smallBuf.readUInt16BE(2), ENVELOPE_HEADER_SIZE, 'headerLength')
  assert.equal(smallBuf[4], 0, 'compression: none')
  assert.deepEqual([...smallBuf.subarray(5, 8)], [0, 0, 0], 'reserved bytes')
  assert.equal(smallBuf.readDoubleBE(8), 6000, 'freshUntilMs')
  assert.equal(smallBuf.readDoubleBE(16), 26000, 'expiresAtMs')
  assert.equal(smallBuf.readDoubleBE(24), 1000, 'cachedAtMs')
  assert.deepEqual(readEnvelopeHeader(smallBuf), {
    headerLength: ENVELOPE_HEADER_SIZE,
    deflated: false,
    timing: {
      cachedAtMs: 1000,
      freshUntilMs: 6000,
      expiresAtMs: 26000,
    },
  })
  assert.deepEqual(decodeEnvelope<string>(smallBuf), smallEnv)

  const largePayload = 'a'.repeat(1000)
  const compressedEnv = {
    value: largePayload,
    cachedAtMs: 2000,
    freshUntilMs: 7000,
    expiresAtMs: 27000,
  }
  const compressedBuf = encodeEnvelope(compressedEnv)
  assert.equal(compressedBuf[4], 0x01)
  assert.equal(readEnvelopeHeader(compressedBuf)!.deflated, true)
  assert.ok(compressedBuf.byteLength < 200)
  assert.deepEqual(decodeEnvelope<string>(compressedBuf), compressedEnv)

  // Disabling compression writes raw payloads even when large
  const rawLargeEnv = {
    value: largePayload,
    cachedAtMs: 3000,
    freshUntilMs: 8000,
    expiresAtMs: 28000,
  }
  const rawLargeBuf = encodeEnvelope(rawLargeEnv, undefined, false)
  assert.equal(readEnvelopeHeader(rawLargeBuf)!.deflated, false)
  assert.ok(rawLargeBuf.byteLength > 1000)
  assert.deepEqual(decodeEnvelope<string>(rawLargeBuf), rawLargeEnv)

  // Custom minBytes threshold and level: 0
  const levelZeroEnv = {
    value: largePayload,
    cachedAtMs: 4000,
    freshUntilMs: 9000,
    expiresAtMs: 29000,
  }
  const levelZero = encodeEnvelope(levelZeroEnv, undefined, { level: 0 })
  assert.equal(readEnvelopeHeader(levelZero)!.deflated, false)
  assert.deepEqual(decodeEnvelope<string>(levelZero), levelZeroEnv)

  const lowThresholdEnv = {
    value: 'medium-payload-repeating-repeating-repeating',
    cachedAtMs: 5000,
    freshUntilMs: 10000,
    expiresAtMs: 30000,
  }
  const lowThreshold = encodeEnvelope(lowThresholdEnv, undefined, { level: 6, minBytes: 10 })
  assert.equal(readEnvelopeHeader(lowThreshold)!.deflated, true)
  assert.deepEqual(decodeEnvelope<string>(lowThreshold), lowThresholdEnv)

  // Ignorable flags, nonzero reserved bytes, and trailing header bytes (past a u8 length) are skipped.
  const trailing = Buffer.alloc(300 - ENVELOPE_HEADER_SIZE, 0xee)
  for (const base of [smallBuf, compressedBuf]) {
    const extended = Buffer.concat([
      base.subarray(0, ENVELOPE_HEADER_SIZE),
      trailing,
      base.subarray(ENVELOPE_HEADER_SIZE),
    ])
    extended.writeUInt16BE(300, 2)
    extended[1] = 0xf0
    extended.fill(0xff, 5, 8)
    assert.deepEqual(decodeEnvelope(extended), decodeEnvelope(base))
  }
})

test('Custom codec handles empty payloads and nonzero-offset Uint8Array views cleanly', () => {
  const emptyCodec: SwrCodec<string> = {
    encode: () => new Uint8Array(0),
    decode: (bytes) => {
      assert.equal(bytes.byteLength, 0)
      return 'empty-ok'
    },
  }
  const emptyEnv = { value: 'empty-ok', cachedAtMs: 10, freshUntilMs: 20, expiresAtMs: 30 }
  const emptyBuf = encodeEnvelope(emptyEnv, emptyCodec)
  assert.equal(emptyBuf.byteLength, ENVELOPE_HEADER_SIZE)
  assert.equal(readEnvelopeHeader(emptyBuf)!.deflated, false)
  assert.deepEqual(decodeEnvelope(emptyBuf, emptyCodec), emptyEnv)

  const backing = new Uint8Array([0xaa, 0xbb, 0x68, 0x69, 0xcc])
  const viewCodec: SwrCodec<string> = {
    encode: () => backing.subarray(2, 4), // "hi" with byteOffset=2
    decode: (bytes) => Buffer.from(bytes).toString('utf8'),
  }
  const viewEnv = { value: 'hi', cachedAtMs: 100, freshUntilMs: 200, expiresAtMs: 300 }
  const viewBuf = encodeEnvelope(viewEnv, viewCodec, false)
  assert.deepEqual(decodeEnvelope(viewBuf, viewCodec), viewEnv)
  // Also decode from a nonzero-offset view of the outer envelope buffer.
  const padded = Buffer.concat([Buffer.from([1, 2, 3]), viewBuf, Buffer.from([4, 5])])
  assert.deepEqual(decodeEnvelope(padded.subarray(3, 3 + viewBuf.byteLength), viewCodec), viewEnv)
  // A truncated view is unreadable and must not read the deadlines from the backing buffer.
  assert.equal(readEnvelopeHeader(padded.subarray(3, 3 + ENVELOPE_HEADER_SIZE - 1)), undefined)
})

test('Codecs: a cache codec overrides the client codec', async () => {
  const redis = createFakeRedis()
  const { data: dataKey } = createRedisKeys(DEFAULTS.prefix)
  const swr = createTestClient({ redis, codec: jsonCodec(), compression: false })
  const defaultCache = swr.cache<{ text: string }>({
    key: 'json',
    fetch: async () => ({ text: 'hello' }),
  })
  let mapCalls = 0
  const mapCache = swr.cache({
    key: (id: string) => `counts:${id}`,
    codec: mapCodec,
    fetch: async (id) => {
      mapCalls++
      return new Map([[id, 42]])
    },
  })

  assert.deepEqual(await defaultCache.get(), { text: 'hello' })
  assert.deepEqual(await defaultCache.get(), { text: 'hello' })
  assert.equal(
    (await redis.getBuffer(dataKey('json')))!.subarray(ENVELOPE_HEADER_SIZE).toString(),
    '{"text":"hello"}',
  )

  assert.deepEqual(await mapCache.get('a'), new Map([['a', 42]]))
  const hit = await mapCache.get('a')
  assert.ok(hit instanceof Map)
  assert.equal(mapCalls, 1)
  await mapCache.set('a', new Map([['a', 7]]))
  assert.deepEqual(await mapCache.get('a'), new Map([['a', 7]]))
})

test('Custom codec encoding failure starts a cooldown without populating Redis or memory', async (t) => {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  const { data: dataKey, lock: lockKey } = createRedisKeys(DEFAULTS.prefix)
  const failure = new Error('Cannot encode')
  const swr = createTestClient({ redis, memory: true })
  const reader = swr.cache({
    key: 'primary',
    fetch: async () => assert.fail('reader must not fetch'),
  })
  const cache = swr.cache({
    key: 'primary',
    codec: {
      encode: () => {
        throw failure
      },
      decode: () => 'ok',
    },
    fetch: async () => 'ok',
  })
  await assert.rejects(cache.get(), (error) => error === failure)
  assert.equal(await redis.get(lockKey('primary')), COOLDOWN_MARKER)
  assert.equal(await redis.getBuffer(dataKey('primary')), null)
  // Memory holds nothing, so a reader sees a value written straight to Redis.
  await redis.set(
    dataKey('primary'),
    encodeEnvelope({ value: 'redis', cachedAtMs: 1000, freshUntilMs: 5000, expiresAtMs: 10_000 }),
  )
  assert.equal(await reader.get(), 'redis')
})

test('Header-first expiry check skips payload decoding for expired reads and downloads for stale poll ticks', async (t) => {
  const redis = createFakeRedis(5000)
  useRedisClock(t, redis)
  const { data: dataKey, lock: lockKey } = createRedisKeys(DEFAULTS.prefix)
  let decodes = 0
  const trackedCodec: SwrCodec<string> = {
    encode: (v) => Buffer.from(v),
    decode: (b) => {
      decodes++
      return Buffer.from(b).toString()
    },
  }

  // 1. Expired entry on initial read must NOT invoke codec.decode
  await redis.set(
    dataKey('expired'),
    encodeEnvelope(
      { value: 'old', cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 5000 },
      trackedCodec,
    ),
  )
  // 'original' keeps the fetched value from being decoded, so only reads count.
  const swr = createTestClient({
    redis,
    valueMode: 'original',
    staleWait: 10,
    pollInterval: 0.001,
  })
  const expiredCache = swr.cache({
    key: 'expired',
    codec: trackedCodec,
    fetch: async () => 'refreshed',
  })
  assert.equal(await expiredCache.get(), 'refreshed')
  assert.equal(decodes, 0)

  // 2. Stale poll ticks seeing still-stale data must NOT invoke codec.decode
  await redis.set(
    dataKey('stale-poll'),
    encodeEnvelope(
      { value: 'stale', cachedAtMs: 1000, freshUntilMs: 4000, expiresAtMs: 10_000 },
      trackedCodec,
    ),
  )
  await redis.set(lockKey('stale-poll'), 'other-owner', 'PX', 5000)
  let downloads = 0
  let downloadsBeforeCommit = 0
  const getBuffer = redis.getBuffer.bind(redis)
  redis.getBuffer = async (key) => {
    if (key === dataKey('stale-poll')) downloads++
    return getBuffer(key)
  }
  let pollTicks = 0
  interceptPoll(redis, async (poll, ...args) => {
    pollTicks++
    if (pollTicks === 3) {
      downloadsBeforeCommit = downloads
      await redis.set(
        dataKey('stale-poll'),
        encodeEnvelope(
          { value: 'fresh', cachedAtMs: 5000, freshUntilMs: 9000, expiresAtMs: 20_000 },
          trackedCodec,
        ),
      )
      await redis.unlink(lockKey('stale-poll'))
    }
    return poll(...args)
  })

  const staleCache = swr.cache({
    key: 'stale-poll',
    codec: trackedCodec,
    fetch: async () => assert.fail('waiter must not fetch'),
  })
  assert.equal(await staleCache.get(), 'fresh')
  assert.equal(pollTicks, 3)
  // 1 decode for initial stale value + 1 decode for final fresh value; 2 skipped stale poll ticks.
  assert.equal(decodes, 2)
  // Only the initial read downloads the stale entry; the resolving poll downloads the fresh one.
  assert.equal(downloadsBeforeCommit, 1)
  assert.equal(downloads, 2)
})

test('Synchronous decoder crossing deadlines keeps the pre-decode read admission', async (t) => {
  const redis = createFakeRedis(1999)
  useRedisClock(t, redis)
  const { data: dataKey } = createRedisKeys(DEFAULTS.prefix)
  const slowCodec: SwrCodec<string> = {
    encode: (v) => Buffer.from(v),
    decode: (b) => {
      redis.advanceTime(5)
      return Buffer.from(b).toString()
    },
  }
  await redis.set(
    dataKey('slow-fresh'),
    encodeEnvelope(
      { value: 'fresh-ok', cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 2002 },
      slowCodec,
    ),
  )
  const cache = createTestClient({ redis }).cache({
    key: 'slow-fresh',
    codec: slowCodec,
    fetch: async () => assert.fail('must not fetch when header was fresh before decode'),
  })
  assert.equal(await cache.get(), 'fresh-ok')
})

for (const [path, fault, expectedEvents] of [
  ['initial read', 'decode', []],
  ['cold poll', 'decode', ['miss:wait', 'wait:error']],
  ['stale poll', 'decode', ['hit', 'wait:error', 'error']],
  ['stale poll', 'decompression', ['hit', 'wait:error', 'error']],
  ['stale poll', 'abort in decoder', ['hit', 'wait:cancelled']],
] as const) {
  // A known format with a corrupt payload throws instead of refetching.
  test(`${path} handles ${fault} without fetching`, { timeout: 2000 }, async (t) => {
    const redis = createFakeRedis(1000)
    useRedisClock(t, redis)
    const { data, lock } = createRedisKeys(DEFAULTS.prefix)
    const key = 'corrupt'
    const failure = new Error('Cannot decode')
    const cancellation = new Error('caller cancelled')
    const controller = new AbortController()
    const codec: SwrCodec<string> = {
      encode: (value) => Buffer.from(value),
      decode: (bytes) => {
        const value = Buffer.from(bytes).toString()
        if (value !== 'unreadable') return value
        if (fault === 'abort in decoder') controller.abort(cancellation)
        throw failure
      },
    }
    const broken = encodeEnvelope(
      { value: 'unreadable', cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 5000 },
      codec,
    )
    if (fault === 'decompression') broken[4] = 1
    const matchesFailure = (error: unknown) =>
      fault === 'decompression'
        ? error instanceof Error && 'code' in error && error.code === 'Z_DATA_ERROR'
        : error === failure

    if (path === 'initial read') {
      await redis.set(data(key), broken)
    } else {
      await redis.set(lock(key), 'other-owner', 'PX', 5000)
      if (path === 'stale poll') {
        await redis.set(
          data(key),
          encodeEnvelope(
            { value: 'stale', cachedAtMs: 0, freshUntilMs: 500, expiresAtMs: 5000 },
            codec,
          ),
        )
      }
      interceptPoll(redis, async (poll, ...args) => {
        await redis.set(data(key), broken)
        return poll(...args)
      })
    }

    let fetches = 0
    const events: SwrEvent[] = []
    const cache = createTestClient({
      redis,
      memory: true,
      staleWait: 10,
      pollInterval: 0.001,
      onEvent: (event) => events.push(event),
    }).cache({ key, codec, fetch: async () => `fetched-${++fetches}` })

    const pending = cache.get(undefined, { signal: controller.signal })
    if (fault === 'abort in decoder') {
      await assert.rejects(pending, (err) => err === cancellation)
    } else if (path === 'stale poll') {
      assert.equal(await pending, 'stale')
      const fallback = events.at(-1)
      assert.ok(fallback?.type === 'error' && fallback.reason === 'stale_fallback')
      assert.equal(fallback.severity, 'warn')
      assert.equal(fallback.key, key)
      assert.equal(fallback.stage, 'read')
      assert.ok(matchesFailure(fallback.err))
    } else {
      await assert.rejects(pending, matchesFailure)
    }

    assert.deepEqual(
      events.map((event) =>
        event.type === 'wait'
          ? `wait:${event.outcome}`
          : event.type === 'miss'
            ? `miss:${event.action}`
            : event.type,
      ),
      expectedEvents,
    )
    // A subsequent initial read must still see the unreadable value in Redis.
    await assert.rejects(cache.get(), matchesFailure)
    assert.equal(fetches, 0)
    assert.deepEqual(await redis.getBuffer(data(key)), broken)
  })
}

const UNREADABLE_FORMATS: readonly [string, (buffer: Buffer) => void][] = [
  ['an unknown formatVersion', (buffer) => (buffer[0] = 2)],
  ['an unknown must-understand flag', (buffer) => (buffer[1] = 0x01)],
  ['an unknown compression', (buffer) => (buffer[4] = 2)],
  ['a headerLength below 32', (buffer) => buffer.writeUInt16BE(ENVELOPE_HEADER_SIZE - 1, 2)],
]

for (const [format, corrupt] of UNREADABLE_FORMATS) {
  test(
    `An entry with ${format} reads as a miss on the first read and while waiting, warns, and is overwritten`,
    { timeout: 2000 },
    async (t) => {
      const redis = createFakeRedis(1000)
      useRedisClock(t, redis)
      const { data, lock } = createRedisKeys(DEFAULTS.prefix)
      // Inside the stale window: a readable entry would be served stale on both paths.
      const unreadable = encodeEnvelope({
        value: 'newer format',
        cachedAtMs: 0,
        freshUntilMs: 500,
        expiresAtMs: 10_000,
      })
      corrupt(unreadable)
      const events: string[] = []
      const cache = createTestClient({
        redis,
        pollInterval: 0.001,
        onEvent: (event) =>
          events.push(
            event.type === 'error'
              ? `${event.reason}:${event.severity}:${event.key}`
              : event.type === 'miss'
                ? `miss:${event.action}`
                : event.type === 'wait'
                  ? `wait:${event.outcome}`
                  : event.type,
          ),
      }).cache({ key: 'k', fetch: async () => 'fetched' })

      // A cold miss, not a stale hit; the commit replaces the entry in this reader's format.
      await redis.set(data('k'), unreadable)
      assert.equal(await cache.get(), 'fetched')
      assert.deepEqual(events, ['unreadable_entry:warn:k', 'miss:fetch', 'refresh'])
      assert.equal(decodeEnvelope((await redis.getBuffer(data('k')))!).value, 'fetched')

      // A waiter skips the unreadable entry until the lock holder commits a readable one.
      events.length = 0
      await redis.set(data('k'), unreadable)
      await redis.set(lock('k'), 'other-owner', 'PX', 5000)
      let polls = 0
      interceptPoll(redis, async (poll, ...args) => {
        if (++polls === 2) {
          await redis.set(
            data('k'),
            encodeEnvelope({
              value: 'committed',
              cachedAtMs: 1000,
              freshUntilMs: 5000,
              expiresAtMs: 10_000,
            }),
          )
          await redis.unlink(lock('k'))
        }
        return poll(...args)
      })
      assert.equal(await cache.get(), 'committed')
      assert.deepEqual(events, [
        'unreadable_entry:warn:k',
        'miss:wait',
        'unreadable_entry:warn:k',
        'wait:resolved',
      ])
    },
  )
}

test('Class-based codecs keep their this binding on every encode and decode path', async () => {
  class PrefixCodec<T> implements SwrCodec<T> {
    readonly prefix: string
    constructor(prefix: string) {
      this.prefix = prefix
    }
    encode(value: T): Uint8Array {
      return Buffer.from(this.prefix + JSON.stringify(value))
    }
    decode(bytes: Uint8Array): T {
      return JSON.parse(Buffer.from(bytes).toString().slice(this.prefix.length))
    }
  }
  const redis = createFakeRedis()
  const swr = createTestClient({ redis, codec: new PrefixCodec<unknown>('client:') })
  const labels = swr.cache({
    key: (id: string) => `label:${id}`,
    codec: new PrefixCodec<string>('label:'),
    fetch: async (): Promise<string> => assert.fail('secondary write must be read back'),
  })
  const counts = swr.cache({
    key: (id: string) => `count:${id}`,
    fetch: async (): Promise<number> => assert.fail('secondary write must be read back'),
  })
  // The unset secondary codec defaults to this cache's, here the client's.
  const primary = swr.cache({
    key: 'primary',
    fetch: async () =>
      new SwrWriteBatch({
        primary: { ok: true },
        secondary: [
          { key: labels.key('a'), value: 'heading', codec: new PrefixCodec<string>('label:') },
          { key: counts.key('a'), value: 3 },
        ],
      }),
  })

  assert.deepEqual(await primary.get(), { ok: true })
  assert.deepEqual(await primary.get(), { ok: true })
  assert.equal(await labels.get('a'), 'heading')
  assert.equal(await counts.get('a'), 3)
  await labels.set('b', 'explicit')
  assert.equal(await labels.get('b'), 'explicit')
})
