import type { SwrTimeoutError } from './errors.ts'
import type { SwrIoredisClient, SwrNodeRedisClient } from './redis.ts'
import type { SwrNoCache, SwrWriteBatch } from './wrappers.ts'

/**
 * What happens when no `waitUntil` hook is present:
 * - `'server'`: Work may continue after `get()` returns, so a lock winner holding stale data can
 *   return it while its refresh runs.
 * - `'serverless'`: Work may freeze once the response is sent, so a lock winner holding stale
 *   data waits for its refresh, bounded by `fetchTimeout`.
 */
export type SwrRuntime = 'server' | 'serverless'

/** Deadline reported by a `SwrTimeoutError`: the waiting limit, or `fetchTimeout`. */
export type SwrTimeoutPhase = 'wait' | 'fetch'

/**
 * Behavior when Redis fails and no stale value can be served. Both strategies return an
 * unexpired stale value when one is available.
 * - `'availability'`: Fetch from source without caching, sharing one fetch per key within a cache
 *   instance; report failed `set`/`invalidate` calls via `onEvent`.
 * - `'protect-source'`: Reject on pre-fetch Redis errors and failed explicit writes or invalidations.
 */
export type SwrFailureStrategy = 'availability' | 'protect-source'

/**
 * Serializes cached values.
 * - `encode`: do not reuse or overwrite the returned bytes on later calls.
 * - `decode`: do not mutate `bytes`. Returned values may hold views into `bytes`.
 */
export interface SwrCodec<T = unknown> {
  encode: (value: T) => Uint8Array
  decode: (bytes: Uint8Array) => T
}

/** Codec for any value. `decode` returns whatever type the cache expects; matching it is up to the user. */
export interface SwrGenericCodec {
  encode: (value: unknown) => Uint8Array
  decode: <T = unknown>(bytes: Uint8Array) => T
}

/**
 * How values reach callers:
 * - `'decoded'`: every value has been through the codec, so fetches, memory hits, and Redis hits
 *   return the same types. Memory hits share one object.
 * - `'original'`: fetches and memory hits return the fetched object itself. Fastest, but types can
 *   differ on a Redis hit.
 */
export type SwrValueMode = 'decoded' | 'original'

/**
 * zlib compression settings for Redis payloads:
 * - `true` / `undefined`: Compress payloads of at least 256 bytes at level 1.
 * - `false`: Disable compression.
 * - `{ level?, minBytes? }`: Custom zlib settings.
 */
export type SwrCompressionOption =
  | boolean
  | {
      /** zlib compression level (`0` = none, `1` = fastest, `9` = smallest). Default: `1`. */
      level?: number
      /** Minimum encoded payload size in bytes to compress. Default: `256`. */
      minBytes?: number
    }

/** Configuration for the process-local in-memory LRU cache (serves fresh entries only). */
export interface SwrMemoryOptions {
  /** Maximum entries in the LRU cache. Default: `1000`. */
  maxEntries?: number
  /** Maximum retention in seconds from the original write, capped by the entry's fresh `ttl`. Default: entry fresh `ttl`. */
  maxTtl?: number
}

export interface SwrTtlInput<T = unknown, Context = void> {
  context: Context
  key: string
  value: T
}

export type SwrTtlOption<T = unknown, Context = void> =
  number | ((input: SwrTtlInput<T, Context>) => number)

export interface SwrStaleInput<T = unknown, Context = void> extends SwrTtlInput<T, Context> {
  /** The entry's resolved fresh lifetime in seconds. */
  ttl: number
}

export type SwrStaleOption<T = unknown, Context = void> =
  number | ((input: SwrStaleInput<T, Context>) => number)

export interface SwrSharedOptions {
  /** Fresh lifetime in seconds. Default: `120`. */
  ttl?: number
  /**
   * Seconds an entry stays usable as stale after its fresh `ttl` ends (`0` disables the stale
   * window), or a callback. Default: `({ ttl }) => ttl * 4`.
   */
  stale?: SwrStaleOption<unknown, unknown>
  /** Behavior on Redis errors when no stale value is available. Default: `'availability'`. */
  failureStrategy?: SwrFailureStrategy
  /**
   * Limit in seconds for each source call, including background refreshes. On expiry the fetch's
   * `signal` aborts and a late result is discarded. Also bounds how long a caller waits while
   * another fetch holds the lock. Default: `30`.
   */
  fetchTimeout?: number
  /**
   * Seconds a caller holding usable stale data waits for fresh data (`0` returns stale
   * immediately, `Infinity` waits until the refresh settles). Default: `0`.
   */
  staleWait?: number
  /** Seconds a key rests after a fetch fails or times out (`0` disables). Default: `1`. */
  failureCooldown?: number
  /** zlib compression settings for Redis payloads. Default: `{ level: 1, minBytes: 256 }`. */
  compression?: SwrCompressionOption
  /** Fetch lock TTL in seconds, renewed while `fetch` runs. Controls how quickly a crashed fetcher is detected. Default: `3`. */
  lockTtl?: number
  /** Base interval in seconds between poll checks while waiting (plus up to 30% jitter). Default: `0.08`. */
  pollInterval?: number
  /** Predicate marking fetch errors that should throw instead of falling back to a stale value (only rejects a caller still waiting for the refresh). */
  isFatal?: (err: unknown) => boolean
}

export interface SwrClientOptions extends SwrSharedOptions {
  /**
   * ioredis client, or node-redis client with `connect()` called. Standalone, Sentinel, or Cluster.
   * An ioredis Cluster should keep the default `scaleReads: 'master'`, since replica reads can lag.
   */
  redis: SwrIoredisClient | SwrNodeRedisClient
  /** Namespace prefix isolating every Redis key written by this client. Default: `'default'`. */
  prefix?: string
  /** Whether work may outlive a response when no `waitUntil` hook is present. Default: `'server'`. */
  runtime?: SwrRuntime
  /** Process-local in-memory LRU cache shared across caches on this client (`true` uses default options). Default: `false`. */
  memory?: boolean | SwrMemoryOptions
  /** Serializer for every cache on this client. Import one from `swr-redis/codecs/*`. */
  codec: SwrCodec<unknown>
  /**
   * How values reach callers (see `SwrValueMode`). Client-wide because caches share memory.
   * Default: `'decoded'`.
   */
  valueMode?: SwrValueMode
  /** Telemetry callback for client and cache events. Errors thrown or rejected by this callback are ignored. */
  onEvent?: (event: SwrEvent) => void
  /**
   * Keep-alive hook that receives every refresh promise (e.g. Vercel `waitUntil`, Next.js
   * `after`), allowing background work under either `runtime`. Overridden per call by
   * `SwrGetOptions.waitUntil`.
   */
  waitUntil?: (promise: Promise<unknown>) => void
}

export interface SwrGetOptions {
  /**
   * Cancels this call, checked between steps. Rejects with `signal.reason` and detaches the caller
   * without aborting a shared fetch. Pass `AbortSignal.timeout(ms)` for a request deadline.
   */
  signal?: AbortSignal
  /** Overrides `staleWait` (in seconds) for this call. */
  staleWait?: number
  /** Skip memory cache reads and writes for this call. */
  memory?: false
  /**
   * Per-request keep-alive hook (e.g. Cloudflare `ctx.waitUntil`) for a refresh started by this
   * call. Overrides the client `waitUntil`.
   */
  waitUntil?: (promise: Promise<unknown>) => void
}

export interface SwrFetchMeta<Context = void> {
  key: (context: Context) => string
  /**
   * Owned by the library, never the caller's: aborts on `fetchTimeout`, or for a fallback fetch
   * when every caller waiting for it has left.
   */
  signal: AbortSignal
  /** `'attempt'` for normal fetches; `'skip'` during fallback fetches that write nothing to cache. */
  cacheWrite: 'attempt' | 'skip'
}

/**
 * A secondary entry written after the primary entry commits.
 * Targets any logical key; pairing between `value` and `codec` is not type-checked.
 */
export interface SwrCacheWrite {
  key: string
  value: unknown
  /** Fresh lifetime in seconds. Default: primary entry's resolved TTL. */
  ttl?: number
  /** Stale window in seconds after `ttl`. Default: the primary entry's resolved stale seconds. */
  stale?: number
  /** Codec of the cache that reads `key`. Default: this cache's `codec`. */
  codec?: SwrCodec<any>
}

export interface SwrWriteBatchInput<T> {
  primary: T
  /** Fresh lifetime in seconds for this batch. Overrides the cache `ttl`. */
  ttl?: number
  /** Stale window in seconds after `ttl`. Overrides the cache `stale`. */
  stale?: number
  /** Additional entries written, unlocked and in parallel, after `primary` commits. */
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
  /** Fresh lifetime in seconds, or a callback. Default: client `ttl` (`120`). */
  ttl?: SwrTtlOption<NoInfer<T>, NoInfer<Context>>
  /** Stale window in seconds after `ttl`, or a callback. Default: client `stale`. */
  stale?: SwrStaleOption<NoInfer<T>, NoInfer<Context>>
  /** Disable the client's in-memory cache for this cache. */
  memory?: false
  /** Optional low-cardinality label reported as `event.cache`. */
  name?: string
  /** Codec for this cache. Default: the client's `codec`. */
  codec?: Codec
}

/** Writer-set deadlines of a cached value, as wall-clock milliseconds. */
export interface SwrEntryTiming {
  readonly cachedAtMs: number
  readonly freshUntilMs: number
  readonly expiresAtMs: number
}

/**
 * Value and metadata returned by `getWithMeta()`. `source` identifies where the returned value
 * came from:
 * - `'memory'`: in-memory LRU cache hit.
 * - `'redis'`: read from Redis by this call, including values written by another caller and stale
 *   values returned while a refresh runs or after a refresh fails or times out.
 * - `'fetch'`: returned from this call's own `fetch` under the lock.
 * - `'direct'`: returned from an uncached fallback fetch after a Redis failure, shared with
 *   concurrent callers in this cache instance. Nothing was written to Redis or memory.
 */
export type SwrGetResult<T> =
  | { readonly value: T; readonly source: 'memory' | 'redis'; readonly timing: SwrEntryTiming }
  | {
      readonly value: T
      readonly source: 'fetch'
      /**
       * Absent unless this call committed the value to Redis (`SwrNoCache`, lost locks, and failed
       * commits).
       */
      readonly timing?: SwrEntryTiming
    }
  | { readonly value: T; readonly source: 'direct'; readonly timing?: undefined }

export interface SwrCache<T = unknown, Context = void> {
  get: (context: Context, options?: SwrGetOptions) => Promise<T>
  getWithMeta: (context: Context, options?: SwrGetOptions) => Promise<SwrGetResult<T>>
  /**
   * Writes `value` to Redis, then updates the client's memory cache (stores when enabled for this
   * cache, or evicts when `memory: false`). Evicts from memory on Redis failure; `'availability'`
   * emits a warning event and resolves, while `'protect-source'` throws `SwrRedisError`.
   */
  set: (context: Context, value: T) => Promise<void>
  invalidate: (context: Context) => Promise<void>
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
  /** Removes logical keys and their locks from memory and Redis. */
  invalidateKeys: (keys: readonly string[]) => Promise<void>
  /** Waits for all in-flight refreshes started by this client, including their Redis cleanup, to settle. */
  drain: () => Promise<void>
}

export type SwrNonEmptyKeys = readonly [string, ...string[]]

export type SwrErrorEvent = { type: 'error'; cache?: string; key?: string } & (
  | { reason: 'redis_error'; severity: 'error'; keys: readonly string[]; err: unknown }
  | { reason: 'redis_error_fallback'; severity: 'warn'; keys: readonly string[]; err: unknown }
  | { reason: 'fetch_cold_failure' | 'fatal'; severity: 'error'; err: unknown }
  | {
      reason: 'stale_fallback'
      severity: 'warn'
      stage: 'redis' | 'read' | 'refresh'
      err: unknown
    }
  | {
      reason: 'lock_release_failure' | 'lock_renewal_failure'
      severity: 'warn'
      err: unknown
    }
  | { reason: 'timeout'; severity: 'warn' | 'error'; err: SwrTimeoutError; durationMs: number }
  | { reason: 'lock_lost'; severity: 'warn'; durationMs: number }
  | { reason: 'unreadable_entry'; severity: 'warn' }
)

export type SwrErrorReason = SwrErrorEvent['reason']

export type SwrEvent =
  | {
      type: 'hit'
      cache?: string
      key: string
      source: 'memory' | 'redis'
      stale: boolean
      startedRevalidation: boolean
    }
  | {
      type: 'miss'
      cache?: string
      key: string
      action: 'fetch' | 'wait'
    }
  | {
      type: 'wait'
      cache?: string
      key: string
      outcome: 'resolved' | 'lock_takeover' | 'timeout' | 'stale_fallback' | 'cancelled' | 'error'
      durationMs: number
    }
  | {
      type: 'refresh'
      cache?: string
      key: string
      trigger: 'cold_miss' | 'stale_revalidation' | 'lock_takeover'
      durationMs: number
    }
  | SwrErrorEvent
