import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { Redis } from 'ioredis'
import * as api from 'swr-redis'
import { bsonCodec } from 'swr-redis/codecs/bson'
import { jsonCodec } from 'swr-redis/codecs/json'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'
import { v8Codec } from 'swr-redis/codecs/v8'
import * as pagination from 'swr-redis/pagination'
const { createFakeIoredis } = await import(process.argv[2])

assert.throws(() => import.meta.resolve('redis'), { code: 'ERR_MODULE_NOT_FOUND' })

assert.deepEqual(
  Object.keys(api).sort(),
  [
    'SwrCacheError',
    'SwrNoCache',
    'SwrRedisError',
    'SwrTimeoutError',
    'SwrValidationError',
    'SwrWriteBatch',
    'createSwrClient',
  ].sort(),
)

assert.deepEqual(Object.keys(pagination).sort(), ['createSwrPaginatedCache'].sort())

const realRedis = new Redis({ lazyConnect: true, retryStrategy: () => null })
try {
  await api.createSwrClient({ redis: realRedis, codec: v8Codec() }).drain()
} finally {
  realRedis.disconnect()
}

let calls = 0
const events = []
const swr = api.createSwrClient({
  redis: createFakeIoredis(),
  codec: v8Codec(),
  memory: true,
  onEvent: (e) => events.push(e),
})
// The MongoDB driver loads BSON through its CommonJS entry point.
const { BSON, ObjectId: DriverObjectId } = createRequire(import.meta.url)('bson')
const id = new DriverObjectId()
const documents = swr.cache({
  key: 'document',
  codec: bsonCodec({ BSON }),
  memory: false,
  fetch: async () => assert.fail('expected a Redis hit'),
})
await documents.set(undefined, { _id: id })
const document = await documents.get()
assert.ok(document._id instanceof DriverObjectId)
assert.ok(document._id.equals(id))
assert.ok(id.equals(document._id))

for (const [name, codec, value] of [
  ['json', jsonCodec(), { list: [1, 'two', null] }],
  ['msgpackr', msgpackrCodec(), { map: new Map([[1, 'one']]), big: 2n ** 60n }],
]) {
  const cache = swr.cache({
    key: `codec:${name}`,
    codec,
    memory: false,
    fetch: async () => assert.fail('expected a Redis hit'),
  })
  await cache.set(undefined, value)
  assert.deepEqual(await cache.get(), value)
}

const ttlInputs = []
const doubleCache = swr.cache({
  name: 'doubles',
  key: (n) => `double:${n}`,
  fetch: async (n, meta) => {
    calls++
    if (n === 0) return new api.SwrNoCache(0)
    assert.equal(meta.cacheWrite, 'attempt')
    return n * 2
  },
  ttl: (input) => {
    ttlInputs.push(input)
    return input.value === 42 ? 60 : 5
  },
})
assert.equal(await doubleCache.get(0), 0)
assert.equal(await doubleCache.get(0), 0)
assert.equal(calls, 2)
assert.equal(await doubleCache.get(21, { memory: false }), 42)
assert.equal(await doubleCache.get(21), 42)
assert.equal(await doubleCache.get(21), 42)
assert.equal(calls, 3)
assert.deepEqual(ttlInputs, [{ context: 21, key: 'double:21', value: 42 }])
assert.ok(
  events.some((e) => e.type === 'get' && e.ok && e.cache === 'doubles' && e.source === 'memory'),
)

// Exercise root SwrWriteBatch from packed tarball
let batchFetches = 0
const products = swr.cache({
  name: 'products',
  key: (q) => `pkg-products:${q.category}:${q.page}`,
  fetch: async (q) => {
    batchFetches++
    return new api.SwrWriteBatch({
      primary: { items: [`${q.category}:${q.page}`] },
      secondary: [
        {
          key: `pkg-products:${q.category}:${q.page + 1}`,
          value: { items: [`${q.category}:${q.page + 1}`] },
          ttl: 30,
        },
      ],
    })
  },
})
assert.deepEqual(await products.get({ category: 'shoes', page: 0 }), { items: ['shoes:0'] })
assert.deepEqual(await products.get({ category: 'shoes', page: 1 }), { items: ['shoes:1'] })
assert.equal(batchFetches, 1)

// Exercise ./pagination subpath from packed tarball
let pageFetches = 0
const pages = pagination.createSwrPaginatedCache(swr, {
  name: 'pages',
  pageSize: 2,
  prefetchPages: 1,
  pageIndex: (ctx) => ctx.page,
  key: ({ pageIndex: page, pageSize: size }) => `pkg-page:${page}:${size}`,
  fetch: async (_ctx, { skip, limit }) => {
    pageFetches++
    return { docs: ['a', 'b', 'c', 'd'].slice(skip, skip + limit), totalDocs: 4 }
  },
})
assert.deepEqual(await pages.get({ page: 0 }), {
  docs: ['a', 'b'],
  pageIndex: 0,
  pageSize: 2,
  totalDocs: 4,
})
assert.deepEqual(await pages.get({ page: 1 }), {
  docs: ['c', 'd'],
  pageIndex: 1,
  pageSize: 2,
  totalDocs: 4,
})
assert.equal(pageFetches, 1)
await swr.drain()
