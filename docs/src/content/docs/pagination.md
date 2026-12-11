---
title: Paginated lists
description: Cache offset-paginated queries as fixed-size pages and read any offset and limit range from them with swr-redis/pagination.
---

`swr-redis/pagination` caches offset-paginated queries as fixed-size pages and
serves any `{ offset, limit }` range from them. Use it for read-heavy lists with
a few filter and sort combinations, such as catalogs, category pages, and
leaderboards. For cursor-based pagination, use `swr.cache`.

## Create a paginated cache

```ts
import { createSwrPaginatedCache } from 'swr-redis/pagination'

interface ProductQuery {
  categoryId: string
  sort: 'price' | 'newest'
}

const products = createSwrPaginatedCache(swr, {
  pageSize: 24,
  prefetchPages: 1,
  ttl: 120,
  stale: 600,
  key: (query: ProductQuery) => `products:${query.categoryId}:${query.sort}`,
  fetch: async (query, { offset, limit }, { signal }) => {
    const [items, total] = await Promise.all([
      db.findProducts(query, { offset, limit, signal }),
      db.countProducts(query, { signal }),
    ])
    return { items, total }
  },
})

// Only the items
const topProducts = await products.get(query, { offset: 0, limit: 10 })

// The items with total and hasMore, for pagination controls
const { items, total, hasMore } = await products.getWithMeta(query, { offset: 0, limit: 24 })
```

`get` and `getWithMeta` take the same per-call options as `swr.cache`:
`signal`, `staleWait`, `memory`, and `waitUntil`.

## Options

| Option          | Default        | Description                                                                                                       |
| --------------- | -------------- | ----------------------------------------------------------------------------------------------------------------- |
| `key`           | required       | Returns the base cache key for a query. Include every filter and sort option.                                     |
| `fetch`         | required       | Loads the items for a range of whole pages. See [Fetching pages](#fetching-pages).                                |
| `pageSize`      | required       | Number of items per cached page. Changing it uses new cache keys, so pages cached at the old size are not reused. |
| `prefetchPages` | `0`            | Extra pages to fetch after the requested range.                                                                   |
| `ttl`, `stale`  | client values  | How long pages stay fresh, and how long they can then be served stale. Pass a number of seconds or a callback.    |
| `codec`         | client `codec` | Codec for cached pages. Must be a `SwrGenericCodec`.                                                              |

The other [cache options](/swr-redis/configuration/#options), such as `name`,
`memory`, `failureStrategy`, `fetchTimeout`, and `staleWait`, work the same way
as on `swr.cache`.

A `ttl` or `stale` callback runs once per fetch and sets the lifetime of every
page that fetch writes. It receives `{ query, range, items, total, hasMore }`
for the fetched range, and `stale` also receives the resolved `ttl`. For
example, cache empty results for less time:

```ts
const products = createSwrPaginatedCache(swr, {
  // ...
  ttl: ({ items }) => (items.length ? 300 : 30),
})
```

## Fetching pages

The cache calls `fetch` with a range of whole pages. `offset` and `limit` are
multiples of `pageSize`, and the range includes any `prefetchPages`. Query your
data source with this range, not the range passed to `get`.

Return an array of items, or `{ items, total?, hasMore? }`. The cache uses the
number of items to find the end of the list:

- If you return fewer than `limit` items, the cache treats the list as finished.
- If you return exactly `limit` items, the cache assumes the list continues.
  Set `hasMore: false` if it ends there, which saves one extra fetch later.
- If you return more than `limit` items, the cache keeps the first `limit` and
  assumes the list continues.

To return a result without caching it, wrap it in
[`SwrNoCache`](/swr-redis/fetch-results/#skip-caching-with-swrnocache).

## Result

`get` returns the items in the requested range.

`getWithMeta` returns `{ items, total?, hasMore }`:

- `items` holds the same items that `get` returns.
- `hasMore` is `false` when the requested range reaches the end of the list.
- `total` is included when `fetch` returned one.

## Invalidation

Per-query invalidation for paginated caches is planned for a future release.
Until then, pages expire after `ttl + stale`. To show fresh results right after
a write, include a generation number in `key` and increment it when the data
changes. Pages from older generations expire on their own.

```ts
const products = createSwrPaginatedCache(swr, {
  // ...
  key: (query: ProductQuery & { gen: string }) =>
    `products:g${query.gen}:${query.categoryId}:${query.sort}`,
})

const gen = (await redis.get('products:gen')) ?? '0'
const items = await products.get({ ...query, gen }, { offset, limit })

// After a write
await redis.incr('products:gen')
```

## Caveats

- **Filter in the query, not after fetching.** If you remove items after loading
  them, `fetch` can return fewer than `limit` items, and the cache treats the
  list as finished too early.
- **Cap `offset` and `limit` from user input.** Each page in the requested
  range is a separate Redis read, and reading past the end of the list caches
  an empty page.
- **Items can repeat or go missing after writes.** An insert or delete can shift
  items between pages that were fetched at different times. Until those pages
  refresh, an item can show up twice or be skipped. Deduplicate by ID on the
  client if this matters.

## Recipes

### Detect the end of a list

Ask the database for one more item than `limit` and return everything it finds.
The cache keeps the first `limit` items. When the extra item is missing,
`hasMore: false` tells the cache that the list ends here:

```ts
fetch: async (query, { offset, limit }, { signal }) => {
  const results = await db.findProducts(query, { offset, limit: limit + 1, signal })
  return { items: results, hasMore: results.length > limit }
},
```

### Read from a page-based API

Set `pageSize` to the API's page size. Start at the API page that matches
`offset`, then request pages until you have `limit` items or reach the last
page. This example assumes the API numbers pages from zero.

```ts
const perPage = 50

const reviews = createSwrPaginatedCache(swr, {
  pageSize: perPage,
  key: (productId: string) => `reviews:${productId}`,
  fetch: async (productId, { offset, limit }, { signal }) => {
    const items: Review[] = []
    for (let page = offset / perPage; items.length < limit; page++) {
      const response = await api.listReviews(productId, { page, perPage, signal })
      items.push(...response.items)
      if (!response.hasNextPage) return { items, hasMore: false }
    }
    return { items, hasMore: true }
  },
})
```
