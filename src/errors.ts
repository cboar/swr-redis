/**
 * Base class for errors thrown by `swr-redis`. A `SwrValidationError` thrown from `fetch` is
 * treated as if `isFatal` returned `true`.
 */
export class SwrCacheError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'SwrCacheError'
  }
}

export function isFatalError(err: unknown, customIsFatal?: (err: unknown) => boolean) {
  // A nested cache's timeout or Redis error is an ordinary failure, but misuse is not.
  if (err instanceof SwrValidationError) return true
  return customIsFatal?.(err) ?? false
}

/**
 * Thrown when a fetch, or a wait for another caller's fetch, exceeds `fetchTimeout` and no stale
 * value is available.
 */
export class SwrTimeoutError extends SwrCacheError {
  readonly key: string
  readonly elapsedMs: number
  /** Whether this call timed out waiting for another caller's fetch or running its own fetch. */
  readonly phase: 'wait' | 'fetch'

  constructor(key: string, elapsedMs: number, phase: 'wait' | 'fetch') {
    super(`SWR ${phase} timeout exceeded (${elapsedMs}ms) for key: "${key}"`)
    this.name = 'SwrTimeoutError'
    this.key = key
    this.elapsedMs = elapsedMs
    this.phase = phase
  }
}

/**
 * Thrown under `'protect-source'` when a Redis command fails, unless a cached value can be served
 * or this call's fetch has already started.
 */
export class SwrRedisError extends SwrCacheError {
  readonly key: string
  readonly keys: readonly string[]

  constructor(key: string, cause: unknown, keys: readonly string[] = [key]) {
    const reason = cause instanceof Error ? cause.message : String(cause)
    const target =
      keys.length === 1 ? ` for key "${key}"` : ` for ${keys.length} keys ("${key}", ...)`
    super(`SWR Redis error${target}: ${reason}`, { cause })
    this.name = 'SwrRedisError'
    this.key = key
    this.keys = keys
  }
}

/**
 * Thrown when an option, key, pagination input, `ttl` or `stale` callback result, or
 * `SwrWriteBatch` is invalid.
 */
export class SwrValidationError extends SwrCacheError {
  constructor(message: string) {
    super(message)
    this.name = 'SwrValidationError'
  }
}
