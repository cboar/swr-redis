import { SwrValidationError } from './errors.ts'
import { requireNonEmpty } from './keys.ts'
import type { SwrCacheOptions, SwrClientOptions, SwrSharedOptions } from './types.ts'

export const DEFAULTS = {
  prefix: 'default',
  ttl: 120,
  stale: ({ ttl }: { ttl: number }) => ttl * 4,
  runtime: 'server',
  failureStrategy: 'availability',
  fetchTimeout: 30,
  staleWait: 0,
  failureCooldown: 1,
  lockTtl: 3,
  pollInterval: 0.08,
  compression: { level: 1, minBytes: 256 },
  valueMode: 'decoded',
  memory: { maxEntries: 1_000, maxTtl: Infinity },
} as const

// Node clamps larger timer delays to 1ms.
export const MAX_TIMER_MS = 2_147_483_647
export const POLL_JITTER = 0.3

export type ResolvedClientOptions = ReturnType<typeof resolveClientOptions>

export type ResolvedEngineOptions<T> = ReturnType<typeof resolveEngineOptions<T>>

export type ResolvedCompression = ReturnType<typeof resolveCompression>

export function resolveClientOptions(
  options: Omit<SwrClientOptions, 'redis' | 'onEvent' | 'waitUntil'>,
) {
  const {
    prefix = DEFAULTS.prefix,
    runtime = DEFAULTS.runtime,
    memory,
    codec,
    valueMode = DEFAULTS.valueMode,
    ...shared
  } = options
  requireNonEmpty(prefix, 'prefix')
  const stale = numeric(shared.stale)
  validateLifetimeFields(shared.ttl, stale)
  validateEngineFields(shared)
  // A cache may still override these fields, so only check what the client sets.
  toRedisTtlMs((shared.ttl ?? 0) + (stale ?? 0))
  return {
    prefix,
    runtime,
    codec,
    valueMode,
    memory: resolveMemory(memory),
    failureStrategy: shared.failureStrategy ?? DEFAULTS.failureStrategy,
    // Kept unmerged so each cache resolves overrides together.
    shared,
  }
}

export function resolveCacheOptions<T, Context>(
  client: ResolvedClientOptions,
  cache: SwrCacheOptions<T, Context>,
) {
  return {
    ...resolveEngineOptions<T>(client, cache),
    ...resolveLifetimeOptions(client, cache),
    keyOf: resolveKey(cache.key),
  }
}

export function resolveEngineOptions<T>(
  client: ResolvedClientOptions,
  cache: Omit<SwrCacheOptions<T, unknown>, 'key' | 'fetch' | 'ttl' | 'stale'>,
) {
  if (cache.name !== undefined) requireNonEmpty(cache.name, 'name')
  validateEngineFields(cache)
  const { maxTtl } = cache.memory || {}
  validateMaxTtl(maxTtl)
  const { shared } = client
  return {
    name: cache.name,
    failureStrategy: cache.failureStrategy ?? client.failureStrategy,
    // Also caps how long a caller waits behind another fetch.
    fetchTimeoutMs: toMs(cache.fetchTimeout ?? shared.fetchTimeout ?? DEFAULTS.fetchTimeout),
    staleWaitMs: toNonNegativeMs(cache.staleWait ?? shared.staleWait ?? DEFAULTS.staleWait),
    failureCooldownMs: toNonNegativeMs(
      cache.failureCooldown ?? shared.failureCooldown ?? DEFAULTS.failureCooldown,
    ),
    lockTtlMs: toMs(cache.lockTtl ?? shared.lockTtl ?? DEFAULTS.lockTtl),
    pollIntervalMs: toMs(cache.pollInterval ?? shared.pollInterval ?? DEFAULTS.pollInterval),
    compression: resolveCompression(cache.compression ?? shared.compression),
    isFatal: cache.isFatal ?? shared.isFatal,
    codec: cache.codec ?? client.codec,
    memoryEnabled: client.memory !== undefined && cache.memory !== false,
    memoryMaxTtlMs: toMs(maxTtl ?? client.memory?.maxTtl ?? DEFAULTS.memory.maxTtl),
  }
}

export function resolveLifetimeOptions<Ttl, Stale>(
  client: ResolvedClientOptions,
  { ttl: cacheTtl, stale: cacheStale }: { readonly ttl?: Ttl; readonly stale?: Stale },
) {
  validateLifetimeFields(numeric(cacheTtl), numeric(cacheStale))
  const ttl = cacheTtl ?? client.shared.ttl ?? DEFAULTS.ttl
  const stale = cacheStale ?? client.shared.stale ?? DEFAULTS.stale
  // A callback counts as 0: either numeric part alone can already exceed the limit.
  toRedisTtlMs((numeric(ttl) ?? 0) + (numeric(stale) ?? 0))
  return { ttl, stale }
}

export function resolveStaleWaitMs(staleWait: number) {
  validateStaleWait(staleWait)
  return toNonNegativeMs(staleWait)
}

function resolveMemory(option: SwrClientOptions['memory']) {
  if (!option) return undefined
  const { maxEntries, maxTtl } = option === true ? {} : option
  check(maxEntries, isPositiveSafeInteger, 'memory.maxEntries must be a positive safe integer')
  validateMaxTtl(maxTtl)
  return { maxEntries: maxEntries ?? DEFAULTS.memory.maxEntries, maxTtl }
}

function validateMaxTtl(maxTtl: number | undefined) {
  check(maxTtl, (v) => v > 0, 'memory.maxTtl must be a positive number or Infinity')
}

// `ttl` and `stale` callbacks are validated per result at write time instead.
function numeric(option: unknown) {
  return typeof option === 'number' ? option : undefined
}

function resolveKey<Context>(key: string | ((context: Context) => string)) {
  if (typeof key === 'function') return (context: Context) => requireNonEmpty(key(context), 'key')
  const staticKey = requireNonEmpty(key, 'key')
  return () => staticKey
}

export function resolveCompression(option: SwrSharedOptions['compression']) {
  if (option === false) return { level: 0, minBytes: 0 }
  const { level = DEFAULTS.compression.level, minBytes = DEFAULTS.compression.minBytes } =
    typeof option === 'object' ? option : {}
  return { level, minBytes }
}

function validateLifetimeFields(ttl: number | undefined, stale: number | undefined) {
  if (ttl !== undefined) requirePositive(ttl, 'ttl')
  if (stale !== undefined) requireNonNegative(stale, 'stale')
}

function validateEngineFields(layer: Omit<SwrSharedOptions, 'ttl' | 'stale'>) {
  const { fetchTimeout, staleWait, failureCooldown, lockTtl, pollInterval, compression } = layer
  const { level, minBytes } = typeof compression === 'object' ? compression : {}

  check(
    fetchTimeout,
    isTimerSeconds,
    `fetchTimeout must be a positive number of at most ${MAX_TIMER_MS / 1000} seconds`,
  )
  validateStaleWait(staleWait)
  check(
    failureCooldown,
    (v) => v === 0 || isTimerSeconds(v),
    `failureCooldown must be 0 or a positive number of at most ${MAX_TIMER_MS / 1000} seconds`,
  )
  check(
    lockTtl,
    isTimerSeconds,
    `lockTtl must be a positive number of at most ${MAX_TIMER_MS / 1000} seconds`,
  )
  // Each poll sleep is also capped by the waiting limit, so jitter can't overflow the timer.
  check(
    pollInterval,
    isTimerSeconds,
    `pollInterval must be a positive number of at most ${MAX_TIMER_MS / 1000} seconds`,
  )
  check(
    level,
    (v) => Number.isInteger(v) && v >= 0 && v <= 9,
    'compression.level must be an integer between 0 and 9',
  )
  check(
    minBytes,
    isNonNegativeSafeInteger,
    'compression.minBytes must be a non-negative safe integer',
  )
}

function validateStaleWait(staleWait: number | undefined) {
  check(
    staleWait,
    (v) => v === 0 || v === Infinity || isTimerSeconds(v),
    `staleWait must be 0, Infinity, or a positive number of at most ${MAX_TIMER_MS / 1000} seconds`,
  )
}

export function check<V>(value: V | undefined, valid: (value: V) => boolean, message: string) {
  if (value !== undefined && !valid(value)) fail(message)
}

function fail(message: string): never {
  throw new SwrValidationError(message)
}

export function requirePositive(value: number, label: string) {
  if (!isPositiveFinite(value)) fail(`${label} must be a positive finite number`)
  return value
}

export function requireNonNegative(value: number, label: string) {
  if (!Number.isFinite(value) || value < 0) fail(`${label} must be a non-negative finite number`)
  return value
}

// Ceil so Redis never expires a key before its header's expiresAtMs.
export function toRedisTtlMs(lifetime: number) {
  const ms = Math.ceil(lifetime * 1000)
  if (!Number.isSafeInteger(ms)) {
    fail(`Resolved Redis ttl exceeds maximum supported duration (${Number.MAX_SAFE_INTEGER}ms)`)
  }
  return ms
}

function toMs(seconds: number) {
  return Math.max(1, Math.round(seconds * 1000))
}

function toNonNegativeMs(seconds: number) {
  return seconds === 0 || seconds === Infinity ? seconds : toMs(seconds)
}

function isTimerSeconds(seconds: number) {
  return isPositiveFinite(seconds) && toMs(seconds) <= MAX_TIMER_MS
}

function isPositiveFinite(value: number) {
  return Number.isFinite(value) && value > 0
}

export function isPositiveSafeInteger(value: number) {
  return Number.isSafeInteger(value) && value > 0
}

export function isNonNegativeSafeInteger(value: number) {
  return Number.isSafeInteger(value) && value >= 0
}
