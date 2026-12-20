import { internalsOf } from '../client.ts'
import type { CommitPlan } from '../entries.ts'
import type { Envelope } from '../envelope.ts'
import { requireNonEmpty } from '../keys.ts'
import {
  check,
  isNonNegativeSafeInteger,
  isPositiveSafeInteger,
  requireNonNegative,
  requirePositive,
  resolveEngineOptions,
  resolveLifetimeOptions,
} from '../options.ts'
import { createEngine, type GetOutcome, type Loader } from '../engine.ts'
import type { ReadResult, UnresolvedRead } from '../store.ts'
import type { SwrCacheOptions, SwrClient, SwrGenericCodec, SwrGetOptions } from '../types.ts'
import { SwrNoCache } from '../wrappers.ts'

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

/** Caches an offset-paginated query as fixed-size pages and serves any range across them. */
export function createSwrPaginatedCache<TItem, Query = void>(
  swr: SwrClient,
  options: SwrPaginatedCacheOptions<TItem, Query>,
): SwrPaginatedCache<TItem, Query> {
  const { key, fetch, pageSize, prefetchPages = 0, ttl, stale } = options
  check(pageSize, isPositiveSafeInteger, 'pageSize must be a positive safe integer')
  check(
    prefetchPages,
    isNonNegativeSafeInteger,
    'prefetchPages must be a non-negative safe integer',
  )
  const internals = internalsOf(swr)
  const engine = createEngine(
    internals,
    resolveEngineOptions<StoredPage<TItem>>(internals.options, options),
  )
  const defaults = resolveLifetimeOptions(internals.options, {
    ttl: typeof ttl === 'number' ? ttl : undefined,
    stale: typeof stale === 'number' ? stale : undefined,
  })

  const pageKey = (baseKey: string, page: number) => `${baseKey}:s${pageSize}:p${page}`

  function windowOf(query: Query, { offset, limit }: SwrPageRange) {
    check(offset, isNonNegativeSafeInteger, 'offset must be a non-negative safe integer')
    check(limit, isPositiveSafeInteger, 'limit must be a positive safe integer')
    check(offset + limit, Number.isSafeInteger, 'offset + limit must be a safe integer')
    const baseKey = requireNonEmpty(key(query), 'key')
    const first = Math.floor(offset / pageSize)
    const last = Math.floor((offset + limit - 1) / pageSize)
    return {
      query,
      baseKey,
      first,
      last,
      multiPage: first < last,
      skip: offset - first * pageSize,
      limit,
    }
  }
  type Window = ReturnType<typeof windowOf>

  async function getWithMeta(query: Query, range: SwrPageRange, options?: SwrGetOptions) {
    const win = windowOf(query, range)
    return engine.recordGet(pageKey(win.baseKey, win.first), () => getWindow(win, options))
  }

  async function readWindow(win: Window, options: SwrGetOptions | undefined) {
    const readPage = (page: number) => engine.store.read(pageKey(win.baseKey, page), options)
    if (!win.multiPage) return [await readPage(win.first)]

    const settledReads = await Promise.allSettled(
      Array.from({ length: win.last - win.first + 1 }, (_, i) => readPage(win.first + i)),
    )
    // Ignore failures beyond a cached end page.
    const kept = []
    for (const settled of settledReads) {
      if (settled.status === 'rejected') throw settled.reason
      const read = settled.value
      kept.push(read)
      if ('envelope' in read && read.envelope.value.end) break
    }
    return kept
  }

  async function getWindow(
    win: Window,
    options: SwrGetOptions | undefined,
  ): Promise<GetOutcome<SwrPaginatedResult<TItem>>> {
    let readOptions = options
    while (true) {
      const kept = await readWindow(win, readOptions)
      const [first] = kept
      if (!win.multiPage && first?.status === 'fresh') {
        return pageHit(win, first.envelope, first.source)
      }
      const anchor = pickAnchor(win.first, kept)
      if (!anchor) {
        const allMemory = kept.every((read) => read.status === 'fresh' && read.source === 'memory')
        return {
          result: toResult(sliceWindow(win, joinPages(kept))),
          source: allMemory ? 'memory' : 'redis',
          stale: false,
        }
      }

      const resolved = await engine.resolveRead(anchor.read, loaderOf(win, anchor.page))
      switch (resolved.kind) {
        case 'fetch':
        case 'direct': {
          // Multi-page cached fetches already sliced the window via responseOverride.
          const alreadySliced = resolved.kind === 'fetch' && win.multiPage
          const page = alreadySliced ? resolved.value : sliceWindow(win, resolved.value)
          return { result: toResult(page), source: resolved.kind, stale: false }
        }
        case 'stale':
          // A missing page would have taken priority over the stale anchor.
          return {
            result: toResult(sliceWindow(win, joinPages(kept))),
            source: 'redis',
            stale: true,
          }
        case 'polled':
          if (!win.multiPage) return pageHit(win, resolved.envelope, 'redis')
          // A peer filled the anchor. Recheck its neighbors without a second stale wait.
          readOptions = { ...options, staleWait: 0 }
      }
    }
  }

  function pageHit(win: Window, envelope: Envelope<StoredPage<TItem>>, source: 'memory' | 'redis') {
    // A Redis hit can go stale during decoding.
    const stale = source === 'redis' && Date.now() >= envelope.timing.freshUntilMs
    return { result: toResult(sliceWindow(win, envelope.value)), source, stale }
  }

  function loaderOf(win: Window, anchorPage: number): Loader<StoredPage<TItem>> {
    return {
      // Coalesce by aligned span. Each caller slices its own window.
      directFetchKey: `${win.baseKey}:s${pageSize}:w${win.first}-${win.last}`,
      fetchForCommit: (signal) => fetchCached(win, anchorPage, signal),
      // Skip prefetch on the direct path.
      fetchDirect: async (signal) => (await fetchRange(win, win.last, signal)).fetched,
    }
  }

  async function fetchCached(
    win: Window,
    anchorPage: number,
    signal: AbortSignal,
  ): Promise<CommitPlan<StoredPage<TItem>>> {
    const lastFetched = win.last + prefetchPages
    const { range, fetched, total, ended, noCache } = await fetchRange(win, lastFetched, signal)
    // Mark the page holding the last item, or the first page when no items came back.
    const endPage = win.first + Math.floor(Math.max(fetched.items.length - 1, 0) / pageSize)
    const pageAt = (page: number) => {
      const start = (page - win.first) * pageSize
      return toPage(fetched.items.slice(start, start + pageSize), total, ended && page >= endPage)
    }
    const primary = pageAt(anchorPage)
    const responseOverride = win.multiPage ? sliceWindow(win, fetched) : undefined
    if (noCache) return { kind: 'no-cache', value: primary, responseOverride }

    // Store empty end pages only for the requested range.
    const lastStored = ended ? Math.max(endPage, win.last) : lastFetched
    const secondary = []
    for (let page = win.first; page <= lastStored; page++) {
      if (page !== anchorPage) {
        secondary.push({ key: pageKey(win.baseKey, page), value: pageAt(page) })
      }
    }
    // Capture every page before a lifetime callback can reorder the fetched items.
    const lifetime = lifetimeOf(
      { query: win.query, range, items: fetched.items, total, hasMore: !ended },
      pageKey(win.baseKey, anchorPage),
    )
    return {
      kind: 'write',
      primary: { value: primary, ...lifetime },
      secondary: secondary.map((write) => ({ ...write, ...lifetime })),
      responseOverride,
    }
  }

  function lifetimeOf(input: SwrPageTtlInput<TItem, Query>, anchorKey: string) {
    const pageTtl =
      typeof ttl === 'function' ? requirePositive(ttl(input), 'ttl callback result') : defaults.ttl
    if (typeof stale === 'function') {
      const pageStale = stale({ ...input, ttl: pageTtl })
      return { ttl: pageTtl, stale: requireNonNegative(pageStale, 'stale callback result') }
    }
    const { stale: defaultStale } = defaults
    if (typeof defaultStale === 'number') return { ttl: pageTtl, stale: defaultStale }

    const clientStale = defaultStale({
      context: input.query,
      key: anchorKey,
      value: input.items,
      ttl: pageTtl,
    })
    return { ttl: pageTtl, stale: requireNonNegative(clientStale, 'stale callback result') }
  }

  async function fetchRange(win: Window, lastPage: number, signal: AbortSignal) {
    const limit = (lastPage - win.first + 1) * pageSize
    const range = { offset: win.first * pageSize, limit }
    const raw = await fetch(win.query, range, { signal })
    // Skip building pages and lifetime callbacks for a result discarded after a timeout.
    signal.throwIfAborted()
    const noCache = raw instanceof SwrNoCache
    const data = noCache ? raw.value : raw
    const { items, total, hasMore } = Array.isArray(data) ? { items: data } : data

    // A short result always ends the list. Items past `limit` mean more follow, whatever `hasMore`
    // says, and are dropped.
    const ended = items.length < limit || (items.length === limit && hasMore === false)
    const fetched = toPage(items.slice(0, limit), total, ended)
    return { range, fetched, total, ended, noCache }
  }

  return {
    getWithMeta,
    get: async (query, range, options) => (await getWithMeta(query, range, options)).items,
  }
}

// Prefer Redis errors so failureStrategy applies, then misses so stale hits cannot mask them.
function pickAnchor<T>(first: number, reads: readonly ReadResult<T>[]) {
  type Anchor = { page: number; read: UnresolvedRead<T> }
  let miss: Anchor | undefined
  let stale: Anchor | undefined
  for (const [i, read] of reads.entries()) {
    const page = first + i
    if (read.status === 'redis_error') return { page, read }
    if (read.status === 'miss') miss ??= { page, read }
    else if (read.status === 'stale') stale ??= { page, read }
  }
  return miss ?? stale
}

// Callers pass only hits, so the filter drops nothing.
function joinPages<TItem>(reads: readonly ReadResult<StoredPage<TItem>>[]) {
  const pages = reads.flatMap((read) => ('envelope' in read ? [read.envelope.value] : []))
  if (pages.length === 1) return pages[0]!
  const items = pages.flatMap((page) => page.items)
  return toPage(items, pages[0]!.total, pages.at(-1)!.end === true)
}

// Slice a page that starts at the window's first page down to the window's items.
function sliceWindow<TItem>(
  { skip, limit }: { skip: number; limit: number },
  page: StoredPage<TItem>,
) {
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
