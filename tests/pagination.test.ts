import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { jsonCodec } from '../src/codecs/json.ts'
import { SwrNoCache, SwrRedisError, SwrValidationError, type SwrClient } from '../src/index.ts'
import {
  createSwrPaginatedCache,
  type SwrPageRange,
  type SwrPaginatedCacheOptions,
} from '../src/pagination/index.ts'
import { setup } from './helpers/setup.ts'

const pageKey = (page: number) => `items:s2:p${page}`
const seq = (from: number, to: number) =>
  Array.from({ length: Math.max(to - from, 0) }, (_, i) => from + i)

/** A cache of two-item pages under `items`, recording each range `fetch` is asked for. */
function items<TItem>(
  swr: SwrClient,
  fetch: (
    range: SwrPageRange,
    meta: { signal: AbortSignal },
  ) => ReturnType<SwrPaginatedCacheOptions<TItem>['fetch']>,
  options: Partial<SwrPaginatedCacheOptions<TItem>> = {},
) {
  const ranges: SwrPageRange[] = []
  const cache = createSwrPaginatedCache(swr, {
    key: () => 'items',
    pageSize: 2,
    fetch: (_query, range, meta) => {
      ranges.push(range)
      return fetch(range, meta)
    },
    ...options,
  })
  return Object.assign(cache, { ranges })
}

/** A source holding items 0 to `total - 1`. */
const list =
  (total: number) =>
  async ({ offset, limit }: SwrPageRange) =>
    seq(offset, Math.min(offset + limit, total))

test('a single-page read serves its items with a get event keyed by its page', async (t) => {
  const { swr, events } = setup(t)
  const cache = items(swr, list(10))

  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 1, limit: 1 }), {
    items: [1],
    hasMore: true,
  })
  assert.deepEqual(await cache.get(undefined, { offset: 0, limit: 2 }), [0, 1])
  assert.deepEqual(cache.ranges, [{ offset: 0, limit: 2 }])
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch', 'get:redis'])
  assert.deepEqual(
    events.of('get').map((event) => event.key),
    [pageKey(0), pageKey(0)],
  )
})

test('a window of fresh pages is served without a fetch', async (t) => {
  const { swr, events } = setup(t, { memory: true })
  const cache = items(swr, list(10))
  await cache.get(undefined, { offset: 0, limit: 6 })
  events.clear()

  const window = { offset: 1, limit: 4 }
  assert.deepEqual(await cache.get(undefined, window), seq(1, 5))
  assert.deepEqual(await cache.get(undefined, window, { memory: false }), seq(1, 5))
  assert.equal(cache.ranges.length, 1)
  assert.deepEqual(events.labels(), ['get:memory', 'get:redis'])
})

test('a missing page fetches the window plus prefetch and serves that fetch', async (t) => {
  const { swr, peer, events } = setup(t)
  await peer.stale(pageKey(0), { items: [100, 101] })
  await peer.fresh(pageKey(2), { items: [104, 105] })
  const cache = items(swr, list(10), { prefetchPages: 1 })

  assert.deepEqual(await cache.get(undefined, { offset: 0, limit: 6 }), seq(0, 6))
  assert.deepEqual(cache.ranges, [{ offset: 0, limit: 8 }])
  assert.deepEqual(await peer.read(pageKey(3)), { items: [6, 7] })
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch'])
})

test('lifetime callbacks get the fetched window and apply to every page', async (t) => {
  const { swr, peer, tick } = setup(t)
  const inputs: unknown[] = []
  const cache = createSwrPaginatedCache(swr, {
    key: (category: string) => category,
    pageSize: 2,
    prefetchPages: 1,
    fetch: async (_category, { offset, limit }) => ({
      items: seq(offset, offset + limit),
      total: 10,
    }),
    ttl: (input) => {
      inputs.push(input)
      return 5
    },
    stale: (input) => {
      inputs.push(input)
      return input.ttl
    },
  })
  const stored = () => Promise.all([0, 1, 2].map((page) => peer.read(pageKey(page))))
  const pages = [0, 2, 4].map((from) => ({ items: seq(from, from + 2), total: 10 }))

  await cache.get('items', { offset: 0, limit: 4 })
  const window = {
    query: 'items',
    range: { offset: 0, limit: 6 },
    items: seq(0, 6),
    total: 10,
    hasMore: true,
  }
  assert.deepEqual(inputs, [window, { ...window, ttl: 5 }])
  assert.deepEqual(await stored(), pages)
  await tick(5_000)
  assert.deepEqual(await stored(), pages)
  await tick(5_000)
  assert.deepEqual(await stored(), [null, null, null])
})

test('a numeric or callback ttl alone keeps the client stale window', async (t) => {
  for (const ttl of [5, () => 5]) {
    const { swr, peer, tick } = setup(t, { stale: 3 })
    const cache = items(swr, list(10), { ttl })

    await cache.get(undefined, { offset: 0, limit: 2 })
    await tick(5_000)
    assert.deepEqual(await peer.read(pageKey(0)), { items: [0, 1] })
    await tick(3_000)
    assert.equal(await peer.read(pageKey(0)), null)
  }
})

test('a stale callback alone gets the client ttl', async (t) => {
  const { swr, peer, tick } = setup(t, { ttl: 5 })
  const cache = items(swr, list(10), { stale: ({ ttl }) => ttl })

  await cache.get(undefined, { offset: 0, limit: 2 })
  await tick(5_000)
  assert.deepEqual(await peer.read(pageKey(0)), { items: [0, 1] })
  await tick(5_000)
  assert.equal(await peer.read(pageKey(0)), null)
})

test('a client stale callback gets the query, anchor page key and fetched items', async (t) => {
  const inputs: unknown[] = []
  const { swr, peer } = setup(t, {
    ttl: 5,
    stale: (input) => {
      inputs.push(input)
      return 0
    },
  })
  const cache = createSwrPaginatedCache(swr, {
    key: (category: string) => category,
    pageSize: 2,
    fetch: async (_category, { offset, limit }) => seq(offset, offset + limit),
  })

  await peer.fresh(pageKey(0), { items: [0, 1] })

  await cache.get('items', { offset: 0, limit: 4 })
  assert.deepEqual(inputs, [{ context: 'items', key: pageKey(1), value: seq(0, 4), ttl: 5 }])
})

test('a stale page is refreshed with a fetch from the window first page', async (t) => {
  const { swr, peer, events } = setup(t)
  await peer.fresh(pageKey(0), { items: [100, 101] })
  await peer.stale(pageKey(1), { items: [102, 103] })
  await peer.stale(pageKey(2), { items: [104, 105] })
  const cache = items(swr, list(10))

  assert.deepEqual(await cache.get(undefined, { offset: 0, limit: 6 }), seq(100, 106))
  await swr.drain()
  assert.deepEqual(cache.ranges, [{ offset: 0, limit: 6 }])
  assert.deepEqual(await peer.read(pageKey(0)), { items: [0, 1] })
  assert.deepEqual(await peer.read(pageKey(2)), { items: [4, 5] })
  assert.deepEqual(events.labels(), ['get:redis:stale', 'fetch:stale:ok'])
  assert.deepEqual(
    events.of('fetch').map((event) => event.key),
    [pageKey(1)],
  )
})

test('a stale anchor committed within staleWait serves later pages stale', async (t) => {
  const { swr, peer, tick } = setup(t, { timers: true })
  await peer.stale(pageKey(0), { items: [100, 101] })
  await peer.stale(pageKey(1), { items: [102, 103] })
  await peer.holdLock(pageKey(0))
  const cache = items(swr, list(10))

  const read = cache.get(undefined, { offset: 0, limit: 4 }, { staleWait: 1 })
  await setImmediate()
  await peer.commit(pageKey(0), { items: [0, 1] })
  await tick(1)
  assert.deepEqual(await read, [0, 1, 102, 103])
  await swr.drain()
  assert.deepEqual(cache.ranges, [{ offset: 0, limit: 4 }])
  assert.deepEqual(await peer.read(pageKey(1)), { items: [2, 3] })
})

test('pages after a cached end page neither fetch nor fail the read', async (t) => {
  const { swr, peer } = setup(t)
  const cache = items(swr, list(3), { prefetchPages: 1, codec: jsonCodec() })

  const ended = { items: [0, 1, 2], hasMore: false }
  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 6 }), ended)
  // The peer's V8 payload cannot be decoded as JSON.
  await peer.fresh(pageKey(4), { items: [8, 9] })
  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 10 }), ended)
  await assert.rejects(cache.get(undefined, { offset: 6, limit: 4 }), SyntaxError)
  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 4, limit: 2 }), {
    items: [],
    hasMore: false,
  })
  assert.equal(cache.ranges.length, 1)
  // Prefetch past the end writes no empty end page.
  assert.equal(await peer.read(pageKey(3)), null)
})

test('a stale end page before a missing page serves the short list stale', async (t) => {
  const { swr, peer, events } = setup(t)
  await peer.stale(pageKey(0), { items: [100, 101] })
  await peer.stale(pageKey(1), { items: [102], end: true })
  const cache = items(swr, list(3))

  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 6 }), {
    items: [100, 101, 102],
    hasMore: false,
  })
  await swr.drain()
  assert.deepEqual(cache.ranges, [{ offset: 0, limit: 6 }])
  assert.deepEqual(events.labels(), ['get:redis:stale', 'fetch:stale:ok'])
})

test('fetch ranges start and end on page boundaries', async (t) => {
  const { swr } = setup(t)
  const cache = items(swr, list(20))

  assert.deepEqual(await cache.get(undefined, { offset: 3, limit: 1 }), [3])
  assert.deepEqual(await cache.get(undefined, { offset: 5, limit: 4 }), [5, 6, 7, 8])
  assert.deepEqual(cache.ranges, [
    { offset: 2, limit: 2 },
    { offset: 4, limit: 6 },
  ])
})

test('hasMore false on a full result ends the list on a page boundary', async (t) => {
  const { swr } = setup(t)
  const cache = items(swr, async () => ({ items: seq(0, 4), total: 4, hasMore: false }))

  const ended = { items: seq(0, 4), total: 4, hasMore: false }
  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 4 }), ended)
  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 6 }), ended)
  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 3 }), {
    items: [0, 1, 2],
    total: 4,
    hasMore: true,
  })
  assert.equal(cache.ranges.length, 1)
})

test('a short result ends the list even with hasMore true', async (t) => {
  const { swr } = setup(t)
  const cache = items(swr, async () => ({ items: seq(0, 3), hasMore: true }))

  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 4 }), {
    items: [0, 1, 2],
    hasMore: false,
  })
})

test('items past the fetched range are dropped and mean more items follow', async (t) => {
  const { swr, peer } = setup(t)
  const cache = items(swr, async () => ({ items: seq(0, 5), hasMore: false }))

  assert.deepEqual(await cache.getWithMeta(undefined, { offset: 0, limit: 4 }), {
    items: seq(0, 4),
    hasMore: true,
  })
  assert.deepEqual(await peer.read(pageKey(1)), { items: [2, 3] })
  assert.equal(await peer.read(pageKey(2)), null)
})

test('during an outage identical windows share one uncached fetch', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  redis.fail('get')
  const fetch = source(source.HOLD, source.HOLD)
  const cache = items(swr, fetch, {
    prefetchPages: 1,
    ttl: () => assert.fail('direct fetches resolve no lifetime'),
  })

  const results = Promise.all([
    cache.get(undefined, { offset: 0, limit: 4 }),
    cache.get(undefined, { offset: 1, limit: 3 }),
    cache.get(undefined, { offset: 1, limit: 5 }),
  ])
  await setImmediate()
  assert.equal(fetch.calls, 2)
  ;(await fetch.held()).resolve(seq(0, 4))
  ;(await fetch.held()).resolve(seq(0, 6))
  assert.deepEqual(await results, [seq(0, 4), seq(1, 4), seq(1, 6)])
  assert.deepEqual(cache.ranges, [
    { offset: 0, limit: 4 },
    { offset: 0, limit: 6 },
  ])
  redis.heal()
  assert.equal(await peer.read(pageKey(0)), null)
  assert.equal(await peer.read(pageKey(1)), null)
  assert.deepEqual(
    events.labels().filter((label) => label.startsWith('fetch:')),
    ['fetch:miss:direct:ok', 'fetch:miss:direct:ok'],
  )
})

test('a fetch wrapped in SwrNoCache serves the window and writes no page', async (t) => {
  const { swr, peer } = setup(t)
  const cache = items(swr, async () => new SwrNoCache(seq(0, 4)), {
    ttl: () => assert.fail('SwrNoCache results resolve no lifetime'),
  })

  assert.deepEqual(await cache.get(undefined, { offset: 0, limit: 4 }), seq(0, 4))
  assert.equal(await peer.read(pageKey(0)), null)
  assert.equal(await peer.read(pageKey(1)), null)
})

test('an unreadable anchor fails the fetch outside the requested slice', async (t) => {
  const codec = jsonCodec({
    reviver: (key, value) => (key === 'id' ? BigInt(value as string) : value),
  })
  const { swr, peer, events } = setup(t, { codec })
  const cache = items(swr, async () => [{ id: 'bad' }, { id: '2' }, { id: '3' }, { id: '4' }])

  await assert.rejects(cache.get(undefined, { offset: 1, limit: 3 }), SyntaxError)
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'get:failed'])
  assert.equal(await peer.read(pageKey(0)), null)
  assert.equal(await peer.read(pageKey(1)), null)
})

test('valueMode decoded applies to every item of a fetched window', async (t) => {
  const { swr } = setup(t, { codec: jsonCodec() })
  const at = new Date('2026-01-01T00:00:00Z')
  const cache = items(swr, async () => Array(4).fill({ at }))

  assert.deepEqual(
    await cache.get(undefined, { offset: 0, limit: 4 }),
    Array(4).fill({ at: at.toISOString() }),
  )
})

test('pages still missing after another read fills the first take one fetch', async (t) => {
  const { swr, source, tick } = setup(t, { timers: true })
  const fetch = source(source.HOLD, seq(0, 6))
  const cache = items(swr, fetch)

  const single = cache.get(undefined, { offset: 0, limit: 2 })
  const call = await fetch.held()
  const window = cache.get(undefined, { offset: 0, limit: 6 })
  await setImmediate()
  call.resolve(seq(0, 2))
  await tick(1)
  assert.deepEqual(await single, [0, 1])
  assert.deepEqual(await window, seq(0, 6))
  assert.deepEqual(cache.ranges, [
    { offset: 0, limit: 2 },
    { offset: 0, limit: 6 },
  ])
})

test('a redis error on a later page fails the read before an earlier miss', async (t) => {
  const { swr, redis, source, events } = setup(t)
  redis.fail('get', { key: pageKey(1) })
  const cache = items(swr, source(), { failureStrategy: 'protect-source' })

  await assert.rejects(
    cache.get(undefined, { offset: 0, limit: 4 }),
    (err) => err instanceof SwrRedisError && err.key === pageKey(1),
  )
  assert.deepEqual(events.labels(), ['error:redis', 'get:failed'])
})
