import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrNoCache, SwrValidationError, SwrWriteBatch } from '../src/index.ts'
import { testCodec } from './helpers/envelope.ts'
import { isPending, setup, valueAndSource } from './helpers/setup.ts'

test('a batch writes each value with its own codec to its own key', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const countsCodec = {
    encode: (counts: Map<string, number>) => Buffer.from(JSON.stringify([...counts])),
    decode: (bytes: Uint8Array) =>
      new Map<string, number>(JSON.parse(Buffer.from(bytes).toString())),
  }
  const counts = swr.cache({
    key: (category: string) => `counts:${category}`,
    codec: countsCodec,
    fetch: source(),
  })
  const fetchedAt = swr.cache({ key: (category: string) => `at:${category}`, fetch: source() })
  const products = swr.cache({
    key: (category: string) => `products:${category}`,
    codec: {
      encode: (value: string[]) => Buffer.from(value.join(',')),
      decode: (bytes: Uint8Array) => Buffer.from(bytes).toString().split(','),
    },
    fetch: source(
      new SwrWriteBatch({
        primary: ['sneaker'],
        secondary: [
          { key: 'products:related', value: ['boot', 'loafer'] },
          { key: counts.key('shoes'), value: new Map([['sneaker', 4]]), codec: countsCodec },
          // fetchedAt reads with the client codec, not this cache's.
          { key: fetchedAt.key('shoes'), value: 1000, codec: testCodec },
        ],
      }),
    ),
  })

  assert.deepEqual(await products.get('shoes'), ['sneaker'])
  const fromRedis = { memory: false } as const
  assert.deepEqual(await products.get('related', fromRedis), ['boot', 'loafer'])
  assert.deepEqual(await counts.get('shoes', fromRedis), new Map([['sneaker', 4]]))
  assert.equal(await fetchedAt.get('shoes', fromRedis), 1000)
})

test('secondaries inherit the primary lifetime unless they set their own', async (t) => {
  const staleInputs: unknown[] = []
  const { swr, source } = setup(t, {
    stale: (input) => {
      staleInputs.push(input)
      return input.ttl * 2
    },
  })
  const ttlInputs: unknown[] = []
  const cache = swr.cache({
    key: (id: string) => id,
    ttl: (input) => {
      ttlInputs.push(input)
      return 1
    },
    fetch: source(
      new SwrWriteBatch<string | null>({
        primary: null,
        secondary: [
          { key: 'inherit', value: 'a' },
          { key: 'long', value: 'b', ttl: 10 },
          { key: 'short', value: 'c', ttl: 0.1, stale: 0.2 },
        ],
      }),
    ),
  })
  const timing = async (key: string) => (await cache.getWithMeta(key)).timing

  assert.equal(await cache.get('primary'), null)
  assert.deepEqual(ttlInputs, [{ context: 'primary', key: 'primary', value: null }])
  assert.deepEqual(staleInputs, [{ context: 'primary', key: 'primary', value: null, ttl: 1 }])
  assert.deepEqual(await timing('inherit'), {
    cachedAtMs: 1000,
    freshUntilMs: 2000,
    expiresAtMs: 4000,
  })
  // A secondary with its own ttl keeps the primary's resolved stale seconds.
  assert.deepEqual(await timing('long'), {
    cachedAtMs: 1000,
    freshUntilMs: 11_000,
    expiresAtMs: 13_000,
  })
  assert.deepEqual(await timing('short'), {
    cachedAtMs: 1000,
    freshUntilMs: 1100,
    expiresAtMs: 1300,
  })
})

test('a batch ttl and stale replace the callbacks for every entry', async (t) => {
  const { swr, source } = setup(t)
  const cache = swr.cache({
    key: (id: string) => id,
    ttl: () => assert.fail('a batch ttl skips the ttl callback'),
    stale: () => assert.fail('a batch stale skips the stale callback'),
    fetch: source(
      new SwrWriteBatch({
        primary: 'p',
        ttl: 10,
        stale: 5,
        secondary: [
          { key: 'inherited', value: 'a' },
          { key: 'explicit', value: 'b', ttl: 30 },
        ],
      }),
    ),
  })

  assert.deepEqual((await cache.getWithMeta('primary')).timing, {
    cachedAtMs: 1000,
    freshUntilMs: 11_000,
    expiresAtMs: 16_000,
  })
  assert.deepEqual((await cache.getWithMeta('inherited')).timing, {
    cachedAtMs: 1000,
    freshUntilMs: 11_000,
    expiresAtMs: 16_000,
  })
  assert.deepEqual((await cache.getWithMeta('explicit')).timing, {
    cachedAtMs: 1000,
    freshUntilMs: 31_000,
    expiresAtMs: 36_000,
  })
})

test('a batch without secondaries has an empty secondary list', () => {
  assert.deepEqual(new SwrWriteBatch({ primary: 'only', ttl: 10 }).secondary, [])
})

for (const { name, secondary, message } of [
  {
    name: 'a secondary with the primary key',
    secondary: [{ key: 'p', value: 'b' }],
    message: 'Duplicate cache write key: "p"',
  },
  {
    name: 'two secondaries with one key',
    secondary: [
      { key: 'dup', value: 'a' },
      { key: 'dup', value: 'b' },
    ],
    message: 'Duplicate cache write key: "dup"',
  },
  {
    name: 'an empty secondary key',
    secondary: [{ key: '', value: 'b' }],
    message: 'key must be a non-empty string',
  },
]) {
  test(`${name} fails the batch before Redis and cools down`, async (t) => {
    const { swr, peer, source } = setup(t)
    const cache = swr.cache({
      key: (id: string) => id,
      fetch: source(new SwrWriteBatch({ primary: 'a', secondary })),
    })

    await assert.rejects(cache.get('p'), { name: 'SwrValidationError', message })
    assert.equal(await peer.lockState('p'), 'cooldown')
    assert.equal(await peer.read('p'), null)
    assert.equal(await peer.read('dup'), null)
  })
}

const invalid = [-2, NaN, Infinity, -Infinity, '10']
// Valid alone, but overflows the Redis TTL once the lifetime is resolved.
const overflow = Math.floor(Number.MAX_SAFE_INTEGER / 1000)
const invalidLifetimes = [
  ...[0, ...invalid, overflow].map((bad) => ['ttl', bad]),
  ...[...invalid, overflow].map((bad) => ['stale', bad]),
] as ['ttl' | 'stale', number][]

test('an invalid batch ttl or stale fails before Redis and cools down', async (t) => {
  const { swr, peer, source } = setup(t, { stale: ({ ttl }) => ttl })
  for (const [i, [field, bad]] of invalidLifetimes.entries()) {
    const cache = swr.cache({
      key: (id: string) => `${id}${i}`,
      ttl: () => assert.fail('an invalid batch runs no callbacks'),
      stale: () => assert.fail('an invalid batch runs no callbacks'),
      fetch: source(
        new SwrWriteBatch({
          primary: 'p',
          // An overflow needs both fields set. Otherwise the callbacks would run if the batch
          // were not validated first.
          ...(bad === overflow ? { ttl: 1, stale: 1 } : {}),
          [field]: bad,
          secondary: [{ key: `sec${i}`, value: 's' }],
        }),
      ),
    })

    await assert.rejects(cache.get('p'), SwrValidationError, `${field}=${String(bad)}`)
    assert.equal(await peer.lockState(`p${i}`), 'cooldown')
    assert.equal(await peer.read(`p${i}`), null)
    assert.equal(await peer.read(`sec${i}`), null)
  }
})

test('an invalid secondary ttl or stale fails the batch before Redis', async (t) => {
  const { swr, peer, source } = setup(t, { stale: ({ ttl }) => ttl })
  for (const [i, [field, bad]] of invalidLifetimes.entries()) {
    const cache = swr.cache({
      key: (id: string) => `${id}${i}`,
      ttl: () => 30,
      fetch: source(
        new SwrWriteBatch({
          primary: 'p',
          secondary: [
            { key: `before${i}`, value: 'a', ttl: 10 },
            { key: `bad${i}`, value: 'b', [field]: bad },
          ],
        }),
      ),
    })

    await assert.rejects(cache.get('p'), SwrValidationError, `${field}=${String(bad)}`)
    assert.equal(await peer.lockState(`p${i}`), 'cooldown')
    assert.equal(await peer.read(`p${i}`), null)
    assert.equal(await peer.read(`before${i}`), null)
  }
})

test('a direct fallback returns the primary without callbacks or secondary writes', async (t) => {
  const { swr, redis, source } = setup(t)
  redis.fail('get')
  let encodes = 0
  const cache = swr.cache({
    key: (id: string) => id,
    ttl: () => assert.fail('a direct fetch resolves no ttl'),
    codec: {
      encode: (value: string) => {
        encodes++
        return Buffer.from(value)
      },
      decode: (bytes: Uint8Array) => Buffer.from(bytes).toString(),
    },
    fetch: source(new SwrWriteBatch({ primary: 'p', secondary: [{ key: 'sec', value: 42 }] })),
  })

  assert.deepEqual(await valueAndSource(cache.getWithMeta('k')), { value: 'p', source: 'direct' })
  // Only the delivered primary goes through the codec.
  assert.equal(encodes, 1)
  assert.equal(redis.calls('set'), 0)
})

test('a direct fallback still validates the batch', async (t) => {
  const { swr, redis, source, events } = setup(t)
  redis.fail('get')
  const cache = swr.cache({
    key: 'k',
    fetch: source(new SwrWriteBatch({ primary: 'p', secondary: [{ key: '', value: 'x' }] })),
  })

  await assert.rejects(cache.get(), SwrValidationError)
  assert.deepEqual(events.labels(), ['error:redis', 'fetch:miss:direct:failed', 'get:failed'])
})

test('one cache can return SwrNoCache, batches and plain values', async (t) => {
  const { swr, source } = setup(t, { memory: true })
  const cache = swr.cache({
    key: (id: string) => id,
    fetch: source(
      new SwrNoCache('uncached'),
      new SwrWriteBatch({ primary: 'primary', secondary: [{ key: 'warmed', value: 'w' }] }),
      'plain',
    ),
  })

  assert.equal(await cache.get('a'), 'uncached')
  assert.equal(await cache.get('b'), 'primary')
  assert.equal(await cache.get('warmed'), 'w')
  assert.equal(await cache.get('c'), 'plain')
})

test('a plain object shaped like a batch is cached as a value', async (t) => {
  const { swr, peer, source } = setup(t)
  const shaped = { primary: 'p', ttl: 5, secondary: [{ key: 'other', value: 'x' }] }
  const cache = swr.cache({ key: 'k', fetch: source(shaped) })

  assert.deepEqual(await cache.get(), shaped)
  assert.deepEqual(await peer.read('k'), shaped)
  assert.equal(await peer.read('other'), null)
})

test('secondaries are written in parallel only after the primary commits', async (t) => {
  const { swr, redis, source } = setup(t)
  const commit = redis.pause('commitAndRelease', 'before')
  const first = redis.pause('set', 'before', { key: 's1' })
  const cache = swr.cache({
    key: 'p',
    fetch: source(
      new SwrWriteBatch({
        primary: 'p',
        secondary: [
          { key: 's1', value: 1 },
          { key: 's2', value: 2 },
        ],
      }),
    ),
  })

  const pending = cache.get()
  await commit.entered
  assert.equal(redis.calls('set'), 0)
  commit.release()
  await first.entered
  await setImmediate()
  // s2 starts while s1 is still held.
  assert.equal(redis.calls('set'), 2)
  assert.equal(await isPending(pending), true)
  first.release()
  assert.equal(await pending, 'p')
})

test('a batch that finds its lock taken writes no secondaries', async (t) => {
  const { swr, redis, peer, source } = setup(t)
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'p', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await peer.holdLock('p')
  call.resolve(new SwrWriteBatch({ primary: 'p', secondary: [{ key: 's', value: 1 }] }))
  assert.equal(await pending, 'p')
  assert.equal(redis.calls('set'), 0)
})
