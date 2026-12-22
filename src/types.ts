import type { SwrIoredisClient, SwrNodeRedisClient } from './redis.ts'
import type { SwrNoCache, SwrWriteBatch } from './wrappers.ts'

/**
 * Serializes cached values.
 * - `encode`: do not reuse or overwrite the returned bytes on later calls.
 * - `decode`: do not mutate `bytes`. Returned values may hold views into `bytes`.
 */
export interface SwrCodec<T = unknown> {
  encode: (value: T) => Uint8Array
  decode: (bytes: Uint8Array) => T
}

/** Serializes values of any type. Make sure `decode` returns the type each cache expects. */
export interface SwrGenericCodec {
  encode: (value: unknown) => Uint8Array
  decode: <T = unknown>(bytes: Uint8Array) => T
}

export interface SwrTtlInput<T = unknown, Context = void> {
  context: Context
  key: string
  value: T
}

export type SwrTtlOption<T = unknown, Context = void> =
  number | ((input: SwrTtlInput<T, Context>) => number)

export interface SwrStaleInput<T = unknown, Context = void> extends SwrTtlInput<T, Context> {
  /** How long this entry stays fresh, in seconds. */
  ttl: number
}

export type SwrStaleOption<T = unknown, Context = void> =
  number | ((input: SwrStaleInput<T, Context>) => number)

export interface SwrSharedOptions {
  /** How long values stay fresh, in seconds. Default: `120`. */
  ttl?: number
  /**
   * How long an entry can still be served stale after `ttl` ends, in seconds, or a callback. Set
   * `0` to disable stale serving. Default: `({ ttl }) => ttl * 4`.
   */
  stale?: SwrStaleOption<unknown, unknown>
  /**
   * What the cache does when Redis fails and it has no stale value or fresh memory copy to serve.
   * Both strategies serve one of those when available, even a memory copy past `memory.maxTtl`, and
   * report each Redis failure as an `error` event. Default: `'availability'`.
   * - `'availability'`: `get` calls `fetch` without caching the result, sharing one call per key
   *   within this cache, and `refresh` makes its own uncached call. `peek` resolves with
   *   `undefined`, and other methods resolve.
   * - `'protect-source'`: Calls reject with `SwrRedisError` without calling `fetch`.
   */
  failureStrategy?: 'availability' | 'protect-source'
  /**
   * How long a `fetch` call can run, in seconds, including background refreshes. When it runs
   * out, the cache aborts the fetch's `signal` and ignores a late result. It also limits how long a
   * caller waits for another caller's fetch. Default: `30`.
   */
  fetchTimeout?: number
  /**
   * How long a caller with a stale value waits for the refresh before returning the stale value,
   * in seconds. Set `0` to return it at once, or `Infinity` to wait for the refresh, which
   * `fetchTimeout` still bounds. Default: `0`.
   */
  staleWait?: number
  /**
   * How long the cache waits before fetching a key again after a fetch fails or times out, in
   * seconds. `refresh` fetches without waiting. Set `0` to retry at once. Default: `1`.
   */
  failureCooldown?: number
  /**
   * How values are compressed with Zstandard before they are stored in Redis. By default, values of
   * at least 2048 bytes are compressed at level 2. Pass `false` to turn compression off, or an
   * object to change `level` or `minBytes`.
   */
  compression?:
    | boolean
    | {
        /** The Zstandard level, from `0` (none) to `19` (smallest). Default: `2`. */
        level?: number
        /** Values smaller than this many encoded bytes stay uncompressed. Default: `2048`. */
        minBytes?: number
      }
  /**
   * How long a fetch lock lasts without renewal, in seconds. The cache renews it while `fetch`
   * runs, so this controls how soon another caller takes over after a process dies. Default: `3`.
   */
  lockTtl?: number
  /**
   * How often a caller waiting for another caller's fetch checks Redis, in seconds. Default:
   * `0.08`.
   */
  pollInterval?: number
  /**
   * Return `true` for fetch errors that should reject instead of serving a stale value. It applies
   * only to the caller that started the refresh, while that caller is still waiting.
   */
  isFatal?: (err: unknown) => boolean
}

export interface SwrClientOptions extends SwrSharedOptions {
  /**
   * An ioredis client, or a node-redis client after calling `connect()`. Standalone, Sentinel and
   * Cluster all work. Keep the default `scaleReads: 'master'` on an ioredis Cluster, because
   * replicas can lag.
   */
  redis: SwrIoredisClient | SwrNodeRedisClient
  /** Prefixes every Redis key, so different prefixes never share data. Default: `'default'`. */
  prefix?: string
  /**
   * Whether background work can keep running after `get` returns when there is no `waitUntil`
   * hook. Default: `'server'`.
   * - `'server'`: The caller that starts a refresh can return a stale value while the refresh runs.
   * - `'serverless'`: The caller that starts a refresh waits for it, up to `fetchTimeout`, because
   *   the platform may freeze the process once the response is sent.
   */
  runtime?: 'server' | 'serverless'
  /**
   * Turns on an in-process memory cache shared by all caches on this client. Pass `true` for the
   * defaults or an object to change them. It only serves fresh values. Default: `false`.
   */
  memory?:
    | boolean
    | {
        /** How many values memory keeps, dropping the least recently used. Default: `1000`. */
        maxEntries?: number
        /**
         * How far a memory hit can lag Redis, in seconds, counted from when this client last read
         * or wrote the value there. During a Redis outage, fresh values are still served past it.
         * Default: `Infinity`.
         */
        maxTtl?: number
      }
  /** Serializes values for this client's caches. Import one from `swr-redis/codecs/*`. */
  codec: SwrGenericCodec
  /**
   * Whether callers get values passed through the codec or the fetched objects themselves. It is
   * set per client because its caches share one memory cache. In both modes, memory hits share one
   * object. Default: `'decoded'`.
   * - `'decoded'`: Fetches, memory hits and Redis hits return the same types.
   * - `'original'`: Fetches return the fetched object itself, which is faster, but a value read
   *   from Redis can have different types.
   */
  valueMode?: 'decoded' | 'original'
  /** Receives client and cache events. Errors it throws or rejects with are ignored. */
  onEvent?: (event: SwrEvent) => void
  /**
   * A keep-alive hook, such as Vercel `waitUntil` or Next.js `after`, that receives background
   * refreshes and cleanup so they can finish under either `runtime`. The `waitUntil` option of a
   * call overrides it.
   */
  waitUntil?: (promise: Promise<unknown>) => void
}

export interface SwrGetOptions {
  /**
   * Cancels this call, which rejects with `signal.reason`. Unless Redis failed, a fetch it started
   * keeps running and can still cache its result. Cancellation waits for a running Redis command,
   * so also set a command timeout on your Redis client.
   */
  signal?: AbortSignal
  /** Overrides `staleWait` (in seconds) for this call. */
  staleWait?: number
  /**
   * Skips reading from and storing in memory for this call. A value it writes removes any older
   * copy from memory.
   */
  memory?: false
  /**
   * A keep-alive hook for a refresh started by this call, such as Cloudflare `ctx.waitUntil`. It
   * overrides the client `waitUntil`.
   */
  waitUntil?: (promise: Promise<unknown>) => void
}

export interface SwrFetchMeta<Context = void> {
  key: (context: Context) => string
  /**
   * Aborts when the fetch runs past `fetchTimeout`. An uncached fetch after a Redis failure also
   * aborts once every caller waiting for it has cancelled. It is not a caller's `signal`.
   */
  signal: AbortSignal
  /** Set to `'skip'` when Redis failed and the result won't be cached, or `'attempt'` otherwise. */
  cacheWrite: 'attempt' | 'skip'
}

/**
 * An extra value written after the primary value is stored. It can target any key, but each key in
 * a batch must be unique. Its `value` is not type-checked against `codec`.
 */
export interface SwrCacheWrite {
  key: string
  value: unknown
  /** How long this value stays fresh, in seconds. Default: the primary value's `ttl`. */
  ttl?: number
  /** How long this value can be served stale, in seconds. Default: the primary value's `stale`. */
  stale?: number
  /** The codec of the cache that reads `key`. Default: this cache's `codec`. */
  codec?: SwrCodec<any>
}

export interface SwrWriteBatchInput<T> {
  primary: T
  /** How long the primary value stays fresh, in seconds. Overrides the cache `ttl`. */
  ttl?: number
  /** How long the primary value can be served stale, in seconds. Overrides the cache `stale`. */
  stale?: number
  /** Extra values written in parallel after `primary`. A concurrent write can overwrite them. */
  secondary?: readonly SwrCacheWrite[]
}

/** A fetched value, optionally wrapped in `SwrWriteBatch` or `SwrNoCache`. */
export type SwrFetchResult<T> = T | SwrWriteBatch<T> | SwrNoCache<T>

// Keep `Result` separate from `T` so inference can unwrap `SwrNoCache` / `SwrWriteBatch` afterwards.
export interface SwrCacheOptions<
  T = unknown,
  Context = void,
  Result = SwrFetchResult<T>,
  Codec extends SwrCodec<T> = SwrCodec<T>,
> extends Omit<SwrSharedOptions, 'ttl' | 'stale'> {
  key: string | ((context: Context) => string)
  /** May return a value, `SwrNoCache`, or `SwrWriteBatch`. */
  fetch: (context: Context, meta: SwrFetchMeta<Context>) => Promise<Result>
  /** How long values stay fresh, in seconds, or a callback. Default: client `ttl`. */
  ttl?: SwrTtlOption<NoInfer<T>, NoInfer<Context>>
  /** How long values can be served stale, in seconds, or a callback. Default: client `stale`. */
  stale?: SwrStaleOption<NoInfer<T>, NoInfer<Context>>
  /** Pass `false` to skip memory for this cache, or set `maxTtl` to override the client's. */
  memory?: false | { maxTtl?: number }
  /** A label reported as `event.cache`. Use a fixed name, not one that varies by key. */
  name?: string
  /** Serializes values for this cache. Default: the client's `codec`. */
  codec?: Codec
}

/** When a value was written, stops being fresh and expires, as Unix times in milliseconds. */
export interface SwrEntryTiming {
  readonly cachedAtMs: number
  readonly freshUntilMs: number
  readonly expiresAtMs: number
}

/** A cached value that `peek()` found, from the memory cache or Redis. */
export interface SwrPeekResult<T> {
  readonly value: T
  readonly source: 'memory' | 'redis'
  readonly timing: SwrEntryTiming
}

/**
 * The value `getWithMeta()` returns, with `source` saying where it came from:
 * - `'memory'`: The memory cache.
 * - `'redis'`: Redis. This includes values another caller wrote, and stale values served while a
 *   refresh runs or after it fails.
 * - `'fetch'`: This call's own `fetch`.
 * - `'direct'`: A fetch after a Redis failure, which may be shared with concurrent callers on this
 *   cache. Nothing was written to Redis or memory.
 */
export type SwrGetResult<T> =
  | SwrPeekResult<T>
  | {
      readonly value: T
      readonly source: 'fetch'
      /** Missing if the write to Redis failed or was skipped, such as for `SwrNoCache`. */
      readonly timing?: SwrEntryTiming
    }
  | { readonly value: T; readonly source: 'direct'; readonly timing?: undefined }

/** The value `refresh()` returns, from its own `fetch` call. */
export type SwrRefreshResult<T> = Extract<SwrGetResult<T>, { source: 'fetch' | 'direct' }>

export interface SwrCache<T = unknown, Context = void> {
  get: (context: Context, options?: SwrGetOptions) => Promise<T>
  getWithMeta: (context: Context, options?: SwrGetOptions) => Promise<SwrGetResult<T>>
  /**
   * Writes `value` to Redis, then stores it in memory, or removes the memory copy if this cache
   * has `memory: false`. If Redis fails, the memory copy is removed and an `error` event is
   * emitted. The call then resolves under `'availability'` or rejects with `SwrRedisError` under
   * `'protect-source'`.
   */
  set: (context: Context, value: T) => Promise<void>
  /**
   * Removes the value from Redis and this client's memory. A `fetch` already running for this key
   * won't store its result.
   */
  invalidate: (context: Context) => Promise<void>
  /** Returns the cached value only while it is fresh, without calling `fetch`. */
  peek: (
    context: Context,
    options?: Pick<SwrGetOptions, 'signal' | 'memory'>,
  ) => Promise<SwrPeekResult<T> | undefined>
  /**
   * Calls `fetch` now while readers keep the current value, even if another caller is already
   * fetching this key or a recent fetch failed. Once Redis grants this call the lock, a fetch that
   * was already running can no longer store its result. The call rejects if `fetch` fails. The
   * result has no `timing` if the write to Redis failed or was skipped. If Redis fails before the
   * fetch under `'availability'`, it fetches without caching and resolves with `source: 'direct'`.
   * A fetch that was already running can then still store its result.
   */
  refresh: (
    context: Context,
    options?: Omit<SwrGetOptions, 'staleWait'>,
  ) => Promise<SwrRefreshResult<T>>
  /**
   * Marks the cached value stale, so the next `get` refreshes it and can serve the old value
   * meanwhile. A `fetch` that is already running for this key won't store its result.
   */
  markStale: (context: Context) => Promise<void>
  /** Returns the cache key for `context`, for use with `invalidateKeys` or `SwrWriteBatch`. */
  key: (context: Context) => string
}

export type SwrUnwrapFetchResult<R> = R extends SwrNoCache<infer V> | SwrWriteBatch<infer V> ? V : R

export interface SwrClient {
  cache: {
    // Infer the complete result before unwrapping; plain objects resembling wrappers stay intact.
    <Result, Context = void, Codec extends SwrCodec<SwrUnwrapFetchResult<Result>> = never>(
      options: SwrCacheOptions<SwrUnwrapFetchResult<Result>, Context, Result, Codec>,
    ): SwrCache<SwrUnwrapFetchResult<Result>, Context>
    // Explicit type arguments describe the cached value, allowing SwrNoCache and SwrWriteBatch in fetch.
    <T = unknown, Context = void>(options: SwrCacheOptions<T, Context>): SwrCache<T, Context>
  }
  /**
   * Removes these keys from Redis and this client's memory. A `fetch` already running for one of
   * them won't store its result.
   */
  invalidateKeys: (keys: readonly string[]) => Promise<void>
  /** Call before shutdown to wait for this client's background refreshes and Redis cleanup. */
  drain: () => Promise<void>
}

/**
 * An event passed to `onEvent`. New event types and fields may be added, so give handlers a
 * `default` branch.
 * - `get`: Sent once per `get` or `getWithMeta` call with its outcome and total duration.
 * - `fetch`: Sent when a `fetch` call settles, even if no caller is still waiting. `trigger` is
 *   `'stale'` when a stale value was available, `'refresh'` for a `refresh` call, and `'miss'`
 *   otherwise. `direct` marks an uncached fetch after a Redis failure. `durationMs` includes
 *   encoding, and encoding or validation errors count as failures.
 * - `error`: Sent when a Redis command fails, a stored value can't be read, or a fetch's result
 *   isn't cached because its lock was lost, even if the caller still gets a value. A failed call
 *   can report the same error here and on its `get` event.
 */
export type SwrEvent = { cache?: string; key: string } & (
  | {
      type: 'get'
      durationMs: number
      ok: true
      source: SwrGetResult<unknown>['source']
      stale: boolean
    }
  | { type: 'get'; durationMs: number; ok: false; err: unknown }
  | {
      type: 'fetch'
      durationMs: number
      trigger: 'miss' | 'stale' | 'refresh'
      direct: boolean
      ok: true
    }
  | {
      type: 'fetch'
      durationMs: number
      trigger: 'miss' | 'stale' | 'refresh'
      direct: boolean
      ok: false
      err: unknown
    }
  | { type: 'error'; reason: 'redis' | 'unreadable' | 'lock_lost'; err?: unknown }
)
