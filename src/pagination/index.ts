import { SwrCacheImpl, type GetOutcome, type ReadResult } from '../cache.ts'
import { internalsOf } from '../client.ts'
import { requireNonEmpty } from '../keys.ts'
import {
  check,
  DEFAULTS,
  isNonNegativeSafeInteger,
  isPositiveSafeInteger,
  requireNonNegative,
  requirePositive,
} from '../options.ts'
import type {
  SwrCacheOptions,
  SwrClient,
  SwrFetchMeta,
  SwrFetchResult,
  SwrGenericCodec,
  SwrGetOptions,
} from '../types.ts'
import { SwrNoCache, SwrWriteBatch } from '../wrappers.ts'

/**
 * Items returned by `fetch`. If you return fewer than `limit` items, the cache treats the list as
 * finished. If you return more, the cache keeps the first `limit` and assumes the list continues.
 */
export type SwrPageData<TItem> =
  | TItem[]
  | {
      items: TItem[]
      total?: number
      /**
       * If you return exactly `limit` items, the cache assumes the list continues. Set
       * `hasMore: false` if it ends there. To detect the end, load `limit + 1` items and return
       * `{ items: results, hasMore: results.length > limit }`.
       */
      hasMore?: boolean
    }

export interface SwrPageRange {
  offset: number
  limit: number
}

export interface SwrPaginatedResult<TItem> {
  items: TItem[]
  total?: number
  /**
   * True when more items may follow. If `fetch` returns exactly `limit` items without
   * `hasMore: false`, this can be `true` at the end of the list.
   */
  hasMore: boolean
}

/**
 * Input passed to the `ttl` callback. The callback runs once per cached fetch, and its result
 * applies to every page that fetch writes.
 */
export interface SwrPageTtlInput<TItem, Query = void> {
  query: Query
  /** Fetched range, including prefetch. */
  range: SwrPageRange
  /** Fetched items, capped at `range.limit`. */
  items: TItem[]
  total?: number
  /** True when more items may follow the fetched range. */
  hasMore: boolean
}

/**
 * Input passed to the `stale` callback. The callback runs once per cached fetch, and its result
 * applies to every page that fetch writes.
 */
export interface SwrPageStaleInput<TItem, Query = void> extends SwrPageTtlInput<TItem, Query> {
  /** How long these pages stay fresh, in seconds. */
  ttl: number
}

export interface SwrPaginatedCacheOptions<TItem, Query = void> extends Omit<
  SwrCacheOptions,
  'key' | 'fetch' | 'ttl' | 'stale' | 'codec'
> {
  /** Returns the base cache key for a query. Include every filter and sort option. */
  key: (query: Query) => string
  /**
   * Loads up to `limit` items starting at `offset`. Both are multiples of `pageSize`, covering
   * whole pages plus any `prefetchPages`, so this range can be larger than the range passed to
   * `get`. Wrap the result in `SwrNoCache` to skip caching.
   */
  fetch: (
    query: Query,
    range: SwrPageRange,
    meta: { signal: AbortSignal },
  ) => Promise<SwrPageData<TItem> | SwrNoCache<SwrPageData<TItem>>>
  /**
   * Sets how many items each cached page holds. Changing it uses new cache keys, so pages cached at
   * the old size are not reused.
   */
  pageSize: number
  /** Extra pages fetched past the requested range on every cached fetch. Default: `0`. */
  prefetchPages?: number
  /**
   * How long pages stay fresh, in seconds, or a callback that runs once per cached fetch.
   * Default: client `ttl`.
   */
  ttl?: number | ((input: SwrPageTtlInput<NoInfer<TItem>, NoInfer<Query>>) => number)
  /**
   * How long pages can be served stale after `ttl`, in seconds, or a callback that runs once per
   * cached fetch. Default: client `stale`.
   */
  stale?: number | ((input: SwrPageStaleInput<NoInfer<TItem>, NoInfer<Query>>) => number)
  /** Codec for cached pages. Default: client `codec`. */
  codec?: SwrGenericCodec
}

export interface SwrPaginatedCache<TItem, Query = void> {
  /** Returns the items in the range. */
  get: (query: Query, range: SwrPageRange, options?: SwrGetOptions) => Promise<TItem[]>
  /** Returns the items in the range with `total` and `hasMore`. */
  getWithMeta: (
    query: Query,
    range: SwrPageRange,
    options?: SwrGetOptions,
  ) => Promise<SwrPaginatedResult<TItem>>
}

interface StoredPage<TItem> {
  items: TItem[]
  total?: number
  // Set on the page holding the last item and on empty pages after it.
  end?: true
}

type LoadMeta = Pick<SwrFetchMeta, 'signal' | 'cacheWrite'>

interface PageContext<TItem> {
  key: string
  load: (meta: LoadMeta) => Promise<SwrFetchResult<StoredPage<TItem>>>
}

/** Caches an offset-paginated query as fixed-size pages and serves any range across them. */
export function createSwrPaginatedCache<TItem, Query = void>(
  swr: SwrClient,
  options: SwrPaginatedCacheOptions<TItem, Query>,
): SwrPaginatedCache<TItem, Query> {
  const { key, fetch, pageSize, prefetchPages = 0, ttl, stale, ...cacheOptions } = options
  check(pageSize, isPositiveSafeInteger, 'pageSize must be a positive safe integer')
  check(
    prefetchPages,
    isNonNegativeSafeInteger,
    'prefetchPages must be a non-negative safe integer',
  )
  const internals = internalsOf(swr)
  const inner = new SwrCacheImpl<StoredPage<TItem>, PageContext<TItem>>(internals, {
    ...cacheOptions,
    ttl: typeof ttl === 'number' ? ttl : undefined,
    stale: typeof stale === 'number' ? stale : undefined,
    key: (ctx) => ctx.key,
    fetch: (ctx, meta) => ctx.load(meta),
  })
  // With a callback, each fetch resolves one lifetime and passes it on its batch. Leaving `stale`
  // unset lets core resolve the client's `stale` with this `ttl`.
  const defaultTtl = internals.options.shared.ttl ?? DEFAULTS.ttl
  const hasLifetimeCallback = typeof ttl === 'function' || typeof stale === 'function'
  function lifetimeOf(input: SwrPageTtlInput<TItem, Query>) {
    const pageTtl =
      typeof ttl === 'function'
        ? requirePositive(ttl(input), 'ttl callback result')
        : (ttl ?? defaultTtl)
    const pageStale =
      typeof stale === 'function'
        ? requireNonNegative(stale({ ...input, ttl: pageTtl }), 'stale callback result')
        : stale
    return { ttl: pageTtl, stale: pageStale }
  }
  const pageKey = (baseKey: string, page: number) => `${baseKey}:s${pageSize}:p${page}`

  function windowOf(query: Query, { offset, limit }: SwrPageRange) {
    check(offset, isNonNegativeSafeInteger, 'offset must be a non-negative safe integer')
    check(limit, isPositiveSafeInteger, 'limit must be a positive safe integer')
    check(offset + limit, Number.isSafeInteger, 'offset + limit must be a safe integer')
    const baseKey = requireNonEmpty(key(query), 'key')
    const first = Math.floor(offset / pageSize)
    const last = Math.floor((offset + limit - 1) / pageSize)
    return { query, baseKey, first, last, skip: offset - first * pageSize, limit }
  }
  type Window = ReturnType<typeof windowOf>

  async function getWithMeta(query: Query, range: SwrPageRange, options?: SwrGetOptions) {
    const win = windowOf(query, range)
    if (win.first === win.last) {
      const context = {
        key: pageKey(win.baseKey, win.first),
        load: async (meta: LoadMeta) => (await fetchWindow(win, win.first, meta)).write,
      }
      return toResult(cut(win, await inner.get(context, options)))
    }
    return inner.recordGet(pageKey(win.baseKey, win.first), () => getWindow(win, options))
  }

  async function readWindow(win: Window, options: SwrGetOptions | undefined) {
    const reads = await Promise.allSettled(
      Array.from({ length: win.last - win.first + 1 }, (_, i) =>
        inner.readEntry(pageKey(win.baseKey, win.first + i), options),
      ),
    )
    // Ignore pages after the first cached end page, so their misses and read errors don't
    // affect the window.
    const kept = []
    for (const [i, settled] of reads.entries()) {
      if (settled.status === 'rejected') throw settled.reason
      const hit = hitOf(settled.value)
      kept.push({ page: win.first + i, read: settled.value, hit })
      if (hit?.value.end) break
    }
    // Anchor on a Redis error first so core reports it and applies `failureStrategy`, then a
    // miss so stale hits cannot mask it.
    const anchor =
      kept.find((slot) => 'redisError' in slot.read) ??
      kept.find((slot) => !slot.hit) ??
      kept.find((slot) => !slot.hit?.fresh)
    return { kept, anchor }
  }

  async function getWindow(
    win: Window,
    options: SwrGetOptions | undefined,
  ): Promise<GetOutcome<SwrPaginatedResult<TItem>>> {
    let readOptions = options
    while (true) {
      const { kept, anchor } = await readWindow(win, readOptions)
      if (!anchor) {
        const source = kept.every((slot) => 'memory' in slot.read) ? 'memory' : 'redis'
        return { result: toResult(cut(win, join(kept))), source, stale: false }
      }

      let delivered: SwrPaginatedResult<TItem> | undefined
      const context = {
        key: pageKey(win.baseKey, anchor.page),
        load: async (meta: LoadMeta) => {
          const { fetched, write } = await fetchWindow(win, anchor.page, meta)
          // Core delivers only the anchor page. Deliver the window inside the fetch so a codec
          // error fails it. Direct fetches deliver the whole window in core.
          if (meta.cacheWrite === 'attempt') {
            delivered = toResult(inner.toDelivered(cut(win, fetched)))
          }
          return write
        },
      }
      // Scope direct coalescing to the page span since direct mode returns the whole window.
      const directKey = `${win.baseKey}:s${pageSize}:w${win.first}-${win.last}`
      const result = await inner.resolveRead(anchor.read, context, directKey)
      // `fetch` means this call's load set `delivered`.
      if (result.source === 'fetch') return { result: delivered!, source: 'fetch', stale: false }
      // Direct fetches return the delivered window in `result.value` and may have coalesced with
      // another caller.
      if (result.source === 'direct') {
        return { result: toResult(cut(win, result.value)), source: 'direct', stale: false }
      }
      // Core's stale fallbacks hand back the anchor snapshot itself. Serve the stale pages already
      // read, since a stale anchor means every slot in `kept` is a hit.
      if (anchor.hit && result.value === anchor.hit.value) {
        return { result: toResult(cut(win, join(kept))), source: 'redis', stale: true }
      }
      // Re-read after another request filled the anchor, without waiting on stale pages again.
      readOptions = { ...options, staleWait: 0 }
    }
  }

  // Fetch from `win.first`. Write `anchorPage` as primary and the rest as secondaries, or return
  // the whole window when skipping cache writes.
  async function fetchWindow(win: Window, anchorPage: number, meta: LoadMeta) {
    const direct = meta.cacheWrite === 'skip'
    // Skip prefetch on the direct path.
    const lastFetched = direct ? win.last : win.last + prefetchPages
    const fetchedItems = (lastFetched - win.first + 1) * pageSize
    const range = { offset: win.first * pageSize, limit: fetchedItems }
    const raw = await fetch(win.query, range, { signal: meta.signal })
    // Skip building pages and lifetime callbacks for a result discarded after a timeout.
    meta.signal.throwIfAborted()
    const noCache = raw instanceof SwrNoCache
    const data = noCache ? raw.value : raw
    const { items, total, hasMore } = Array.isArray(data) ? { items: data } : data

    // A short result always ends the list. Items past `limit` mean more follow, whatever `hasMore`
    // says, and are dropped.
    const ended =
      items.length < fetchedItems || (items.length === fetchedItems && hasMore === false)
    const fetched = toPage(items.slice(0, fetchedItems), total, ended)
    if (direct) return { fetched, write: fetched }

    // Mark the page holding the last item, or the first page when no items came back.
    const endPage = win.first + Math.floor(Math.max(fetched.items.length - 1, 0) / pageSize)
    const pageAt = (page: number) => {
      const start = (page - win.first) * pageSize
      return toPage(fetched.items.slice(start, start + pageSize), total, ended && page >= endPage)
    }
    const primary = pageAt(anchorPage)
    if (noCache) return { fetched, write: new SwrNoCache(primary) }
    // Store empty end pages for the requested range only, never for prefetch.
    const lastStored = ended ? Math.max(endPage, win.last) : lastFetched
    const secondary = []
    for (let page = win.first; page <= lastStored; page++) {
      if (page === anchorPage) continue
      secondary.push({ key: pageKey(win.baseKey, page), value: pageAt(page) })
    }
    const lifetime = hasLifetimeCallback
      ? lifetimeOf({ query: win.query, range, items: fetched.items, total, hasMore: !ended })
      : undefined
    const write =
      secondary.length || lifetime
        ? new SwrWriteBatch({ primary, secondary, ...lifetime })
        : primary
    return { fetched, write }
  }

  return {
    getWithMeta,
    get: async (query, range, options) => (await getWithMeta(query, range, options)).items,
  }
}

function hitOf<T>(read: ReadResult<T>) {
  if ('memory' in read) return { value: read.memory.value, fresh: true }
  if ('redisError' in read || !read.entry) return undefined
  return { value: read.entry.envelope.value, fresh: read.entry.fresh }
}

// Merge hit slots into one window page. Callers guarantee `slots` is non-empty and every slot is
// a hit.
function join<TItem>(slots: { hit?: { value: StoredPage<TItem> } }[]) {
  const pages = slots.map((slot) => slot.hit!.value)
  const items = pages.flatMap((page) => page.items)
  return toPage(items, pages[0]!.total, pages.at(-1)!.end === true)
}

// Cut a page that starts at the window's first page down to the window's items.
function cut<TItem>({ skip, limit }: { skip: number; limit: number }, page: StoredPage<TItem>) {
  const end = page.end === true && page.items.length <= skip + limit
  return toPage(page.items.slice(skip, skip + limit), page.total, end)
}

function toResult<TItem>({ items, total, end }: StoredPage<TItem>) {
  const result: SwrPaginatedResult<TItem> = { items, hasMore: !end }
  if (total !== undefined) result.total = total
  return result
}

function toPage<TItem>(items: TItem[], total: number | undefined, end: boolean) {
  const page: StoredPage<TItem> = { items }
  if (total !== undefined) page.total = total
  if (end) page.end = true
  return page
}
