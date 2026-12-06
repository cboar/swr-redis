import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrNoCache, SwrValidationError, type SwrCodec } from '../src/index.ts'
import { createSwrPaginatedCache, type SwrPaginatedPage } from '../src/pagination/index.ts'
import { setup } from './helpers/setup.ts'

const INVALID_NON_NEGATIVE_INTS = [-1, 1.5, NaN, Infinity, -Infinity, Number.MAX_SAFE_INTEGER + 1]
const INVALID_POSITIVE_INTS = [0, ...INVALID_NON_NEGATIVE_INTS]

test('static pageSize and prefetchPages are validated at creation', (t) => {
  const { swr } = setup(t)
  const options = { pageIndex: () => 0, key: () => 'k', fetch: async () => [] }

  for (const pageSize of INVALID_POSITIVE_INTS) {
    assert.throws(
      () => createSwrPaginatedCache(swr, { ...options, pageSize }),
      (err: unknown) =>
        err instanceof SwrValidationError &&
        err.message.includes('pageSize must be a positive safe integer'),
    )
  }
  for (const prefetchPages of INVALID_NON_NEGATIVE_INTS) {
    assert.throws(
      () => createSwrPaginatedCache(swr, { ...options, pageSize: 10, prefetchPages }),
      (err: unknown) =>
        err instanceof SwrValidationError &&
        err.message.includes('prefetchPages must be a non-negative safe integer'),
    )
  }
  assert.throws(
    () =>
      createSwrPaginatedCache(swr, {
        ...options,
        pageSize: Math.floor(Number.MAX_SAFE_INTEGER / 2) + 1,
        prefetchPages: 1,
      }),
    (err: unknown) =>
      err instanceof SwrValidationError &&
      err.message.includes('pageSize * (1 + prefetchPages) exceeds maximum safe integer'),
  )
})

test('dynamic pageIndex and pageSize are validated before key and fetch', async (t) => {
  const { swr } = setup(t)
  let keyCalls = 0
  let fetchCalls = 0
  const cache = createSwrPaginatedCache<{ id: number }, { pageIndex: number; pageSize: number }>(
    swr,
    {
      pageIndex: (ctx) => ctx.pageIndex,
      pageSize: (ctx) => ctx.pageSize,
      prefetchPages: 2,
      key: ({ pageIndex, pageSize }) => {
        keyCalls++
        return `p:${pageIndex}:s:${pageSize}`
      },
      fetch: async () => {
        fetchCalls++
        return { docs: [{ id: 1 }], totalDocs: 1 }
      },
    },
  )

  for (const ctx of [
    ...INVALID_NON_NEGATIVE_INTS.map((pageIndex) => ({ pageIndex, pageSize: 10 })),
    ...INVALID_POSITIVE_INTS.map((pageSize) => ({ pageIndex: 0, pageSize })),
  ]) {
    assert.throws(() => cache.key(ctx), SwrValidationError)
    await assert.rejects(cache.get(ctx), SwrValidationError)
  }
  assert.equal(keyCalls, 0)
  for (const [ctx, fragment] of [
    [
      { pageIndex: Math.floor(Number.MAX_SAFE_INTEGER / 2) + 1, pageSize: 2 },
      'pageIndex * pageSize',
    ],
    [
      { pageIndex: 0, pageSize: Math.floor(Number.MAX_SAFE_INTEGER / 2) + 1 },
      'pageSize * (1 + prefetchPages)',
    ],
    [{ pageIndex: Number.MAX_SAFE_INTEGER, pageSize: 1 }, 'pageIndex + prefetchPages'],
  ] as const) {
    await assert.rejects(
      cache.get(ctx),
      (err: unknown) => err instanceof SwrValidationError && err.message.includes(fragment),
    )
  }
  assert.equal(fetchCalls, 0)
})

test('one fetch pre-warms the prefetched pages with the caller context', async (t) => {
  const { swr } = setup(t)
  const articles = Array.from({ length: 25 }, (_, i) => ({ title: `Article ${i + 1}` }))
  const keyInputs: unknown[] = []
  let queries = 0
  const cache = createSwrPaginatedCache(swr, {
    name: 'articles',
    pageSize: 10,
    prefetchPages: 2,
    ttl: 30,
    pageIndex: (ctx: { topic: string; pageIndex: number }) => ctx.pageIndex,
    key: (input) => {
      keyInputs.push(input)
      return `articles:${input.context.topic}:p${input.pageIndex}:s${input.pageSize}`
    },
    fetch: async (_ctx, { skip, limit }) => {
      queries++
      return { docs: articles.slice(skip, skip + limit), totalDocs: articles.length }
    },
  })

  const context = { topic: 'news', pageIndex: 0 }
  const page0 = await cache.get(context)
  assert.deepEqual(keyInputs, [
    { context, pageIndex: 0, pageSize: 10 },
    { context, pageIndex: 1, pageSize: 10 },
    { context, pageIndex: 2, pageSize: 10 },
  ])
  assert.deepEqual([page0.docs.length, page0.totalDocs], [10, 25])
  const page1 = await cache.get({ topic: 'news', pageIndex: 1 })
  assert.deepEqual([page1.docs.length, page1.docs[0]!.title], [10, 'Article 11'])
  const page2 = await cache.get({ topic: 'news', pageIndex: 2 })
  assert.deepEqual([page2.docs.length, page2.docs[0]!.title], [5, 'Article 21'])
  assert.equal(queries, 1)
  assert.equal(cache.key({ topic: 'news', pageIndex: 99 }), 'articles:news:p99:s10')
})

test('prefetchPages 0 keeps an over-returning fetcher to one page', async (t) => {
  const { swr } = setup(t)
  let queries = 0
  const cache = createSwrPaginatedCache(swr, {
    pageSize: 2,
    prefetchPages: 0,
    pageIndex: (ctx: { page: number }) => ctx.page,
    key: ({ pageIndex, pageSize }) => `p${pageIndex}:s${pageSize}`,
    fetch: async (_ctx, { skip }) => {
      queries++
      return [skip, skip + 1, skip + 2, skip + 3, skip + 4, skip + 5]
    },
  })

  assert.deepEqual(await cache.get({ page: 0 }), { docs: [0, 1], pageIndex: 0, pageSize: 2 })
  assert.deepEqual(await cache.get({ page: 1 }), { docs: [2, 3], pageIndex: 1, pageSize: 2 })
  assert.equal(queries, 2)
})

test('prefetched page keys use the page size of the source page', async (t) => {
  const { swr } = setup(t)
  const fetched: number[] = []
  const cache = createSwrPaginatedCache(swr, {
    pageSize: (page) => (page === 1 ? 3 : 2),
    prefetchPages: 2,
    pageIndex: (page: number) => page,
    key: ({ pageIndex, pageSize }) => `p${pageIndex}:s${pageSize}`,
    fetch: async (page, { skip, limit }) => {
      fetched.push(page)
      return Array.from({ length: limit }, (_, i) => skip + i)
    },
  })

  assert.deepEqual((await cache.get(0)).docs, [0, 1])
  assert.deepEqual((await cache.get(2)).docs, [4, 5])
  assert.deepEqual((await cache.get(1)).docs, [3, 4, 5])
  assert.deepEqual(fetched, [0, 1])
})

test('SwrNoCache caches no page and pre-warms nothing', async (t) => {
  const { swr } = setup(t, { memory: true })
  let calls = 0
  let ttlCalls = 0
  const keyPages: number[] = []
  const cache = createSwrPaginatedCache(swr, {
    pageSize: 2,
    prefetchPages: 2,
    pageIndex: (ctx: { page: number }) => ctx.page,
    key: ({ pageIndex }) => {
      keyPages.push(pageIndex)
      return `p${pageIndex}`
    },
    ttl: () => {
      ttlCalls++
      return 60
    },
    fetch: async (_ctx, { skip }) => {
      calls++
      if (calls === 1) return new SwrNoCache({ docs: [10, 20, 30, 40], totalDocs: 0 })
      return { docs: [skip + 1, skip + 2], totalDocs: 10 }
    },
  })

  assert.deepEqual(await cache.get({ page: 0 }), {
    docs: [10, 20],
    pageIndex: 0,
    pageSize: 2,
    totalDocs: 0,
  })
  assert.equal(ttlCalls, 0)
  assert.deepEqual(keyPages, [0])
  assert.deepEqual(await cache.get({ page: 0 }), {
    docs: [1, 2],
    pageIndex: 0,
    pageSize: 2,
    totalDocs: 10,
  })
  assert.deepEqual([calls, ttlCalls], [2, 1])
})

test('a direct fallback fetches one page and writes no prefetched pages', async (t) => {
  const { swr, redis } = setup(t)
  const observed: { skip: number; limit: number; cacheWrite: string }[] = []
  const keyPages: number[] = []
  let encodes = 0
  const cache = createSwrPaginatedCache(swr, {
    pageSize: 5,
    prefetchPages: 2,
    pageIndex: (ctx: { pageIndex: number }) => ctx.pageIndex,
    key: ({ pageIndex }) => {
      keyPages.push(pageIndex)
      return `p${pageIndex}`
    },
    codec: {
      encode: (page: SwrPaginatedPage<number>) => {
        encodes++
        return Buffer.from(JSON.stringify(page))
      },
      decode: (bytes: Uint8Array) =>
        JSON.parse(Buffer.from(bytes).toString()) as SwrPaginatedPage<number>,
    },
    fetch: async (_ctx, { skip, limit }, { cacheWrite }) => {
      observed.push({ skip, limit, cacheWrite })
      // Over-returns, so a prefetched page would be written if the fallback tried.
      return { docs: Array.from({ length: limit * 2 }, (_, i) => skip + i), totalDocs: 50 }
    },
  })

  redis.fail('get')
  assert.deepEqual(await cache.get({ pageIndex: 1 }), {
    docs: [5, 6, 7, 8, 9],
    pageIndex: 1,
    pageSize: 5,
    totalDocs: 50,
  })
  assert.deepEqual(observed, [{ skip: 5, limit: 5, cacheWrite: 'skip' }])
  assert.deepEqual(keyPages, [1])
  assert.equal(encodes, 1)
})
