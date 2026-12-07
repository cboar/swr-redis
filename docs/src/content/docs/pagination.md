---
title: Pagination and prefetching
description: Cache offset-paginated queries and prefetch the following pages with the same fetch.
---

`createSwrPaginatedCache` from `swr-redis/pagination` caches one page per key
and optionally prefetches following pages in the same fetch. It returns a
regular `SwrCache<SwrPaginatedPage<TItem>, Context>`.

## Cache paginated queries

```ts
import { createSwrPaginatedCache } from 'swr-redis/pagination'

interface Product {
  id: string
  name: string
  createdAt: Date
}

interface ProductQuery {
  categoryId: string
  pageIndex: number
}

const products = createSwrPaginatedCache(swr, {
  name: 'products',
  pageSize: 20,
  prefetchPages: 2,
  ttl: 120,
  pageIndex: (query: ProductQuery) => query.pageIndex,
  key: ({ context, pageIndex, pageSize }) =>
    `products:${context.categoryId}:p${pageIndex}:s${pageSize}`,
  fetch: async (query, { skip, limit }, { signal }) => {
    const [docs, totalDocs] = await Promise.all([
      db.findProducts(query.categoryId, { skip, limit, signal }),
      db.countProducts(query.categoryId, { signal }),
    ])
    return { docs, totalDocs }
  },
})

const page0 = await products.get({ categoryId: 'shoes', pageIndex: 0 })
const page1 = await products.get({ categoryId: 'shoes', pageIndex: 1 })
```

Each cached page has the shape `{ docs, pageIndex, pageSize, totalDocs? }`.
`fetch` can return `{ docs, totalDocs? }`, a plain `TItem[]`, or either wrapped
in `SwrNoCache` (`totalDocs` is kept only when returned).

## Pagination rules

- **Build keys from all inputs.** Use `pageIndex` and `pageSize` from the `key`
  input (not `context`) so prefetched pages get distinct keys, and include every
  filter and sort field from `context`.
- **Sort with a unique tiebreaker.** End your `ORDER BY` with a unique column
  like `id` so tied rows stay stable across queries. Offset pagination can still
  shift rows between pages when rows are inserted or deleted.

## Prefetching

`prefetchPages` defaults to `0`. When greater than `0`, `fetch` receives
`skip = pageIndex * pageSize` and `limit = pageSize * (1 + prefetchPages)`.
Extra items become up to `prefetchPages` non-empty pages, written via
[`SwrWriteBatch`](/swr-redis/fetch-results/) with the requested page's `ttl`,
`stale`, and `totalDocs`. Returning `SwrNoCache` caches nothing, and a
[fallback fetch](/swr-redis/consistency/#failure-strategies) receives
`limit = pageSize` and returns only the requested page.
