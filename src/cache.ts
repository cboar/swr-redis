import type { ClientInternals } from './client.ts'
import type { CommitPlan } from './entries.ts'
import type { Envelope } from './envelope.ts'
import { SwrValidationError } from './errors.ts'
import { reportRedisFailure } from './events.ts'
import { requireNonEmpty } from './keys.ts'
import { requireNonNegative, requirePositive, resolveCacheOptions } from './options.ts'
import { createEngine, type Loader, type ResolveResult } from './engine.ts'
import { markEntryStale } from './store.ts'
import type {
  SwrCache,
  SwrCacheOptions,
  SwrFetchResult,
  SwrGetOptions,
  SwrGetResult,
  SwrPeekResult,
} from './types.ts'
import { SwrNoCache, SwrWriteBatch } from './wrappers.ts'

export function createCache<T = unknown, Context = void>(
  client: ClientInternals,
  cacheOptions: SwrCacheOptions<T, Context>,
): SwrCache<T, Context> {
  const options = resolveCacheOptions(client.options, cacheOptions)
  const { fetch } = cacheOptions
  const engine = createEngine(client, options)

  async function get(context: Context, call?: SwrGetOptions) {
    return (await getWithMeta(context, call)).value
  }

  async function getWithMeta(context: Context, call?: SwrGetOptions) {
    const key = options.keyOf(context)
    return engine.recordGet(key, async () => {
      const read = await engine.store.read(key, call)
      const result =
        read.status === 'fresh'
          ? toHitResult(read.envelope, read.source)
          : toGetResult(await engine.resolveRead(read, loader(key, context)))
      return { result, source: result.source, stale: isStale(result) }
    })
  }

  async function set(context: Context, value: T) {
    const key = options.keyOf(context)
    await engine.store.set({ key, value, ...lifetime(context, key, value) })
  }

  async function invalidate(context: Context) {
    await client.invalidate([options.keyOf(context)], options.failureStrategy, engine.emit)
  }

  async function peek(context: Context, call?: Pick<SwrGetOptions, 'signal' | 'memory'>) {
    const read = await engine.store.read(options.keyOf(context), call, 'fresh')
    if (read.status === 'fresh') return toHitResult(read.envelope, read.source)
    if (read.status === 'redis_error') reportFailure(read.req.key, read.err)
    return undefined
  }

  async function refresh(context: Context, call?: Omit<SwrGetOptions, 'staleWait'>) {
    const key = options.keyOf(context)
    return toRefreshResult(await engine.refreshKey(key, loader(key, context), call))
  }

  async function markStale(context: Context) {
    const key = options.keyOf(context)
    try {
      await markEntryStale(client, key)
    } catch (err) {
      reportFailure(key, err)
    }
  }

  function loader(key: string, context: Context): Loader<T> {
    const { keyOf } = options
    return {
      fetchForCommit: async (signal) => {
        const result = await fetch(context, { key: keyOf, signal, cacheWrite: 'attempt' })
        // Skip the codec for a result discarded after a timeout.
        signal.throwIfAborted()
        return toCommitPlan(context, key, result)
      },
      fetchDirect: async (signal) => {
        const result = await fetch(context, { key: keyOf, signal, cacheWrite: 'skip' })
        if (result instanceof SwrWriteBatch) {
          validateBatch(result, key)
          return result.primary
        }
        return result instanceof SwrNoCache ? result.value : result
      },
    }
  }

  function toCommitPlan(context: Context, key: string, result: SwrFetchResult<T>): CommitPlan<T> {
    if (result instanceof SwrNoCache) return { kind: 'no-cache', value: result.value }
    if (!(result instanceof SwrWriteBatch)) {
      return { kind: 'write', primary: { value: result, ...lifetime(context, key, result) } }
    }
    validateBatch(result, key)
    const value = result.primary
    const entryLifetime = lifetime(context, key, value, result)
    // A spread would drop getters on a class implementing SwrCacheWrite.
    const secondary = result.secondary.map((write) => ({
      key: write.key,
      value: write.value,
      codec: write.codec,
      ttl: write.ttl ?? entryLifetime.ttl,
      stale: write.stale ?? entryLifetime.stale,
    }))
    return { kind: 'write', primary: { value, ...entryLifetime }, secondary }
  }

  function lifetime(
    context: Context,
    key: string,
    value: T,
    override?: { readonly ttl?: number; readonly stale?: number },
  ) {
    const { ttl, stale } = options
    const entryTtl =
      override?.ttl ??
      (typeof ttl === 'number'
        ? ttl
        : requirePositive(ttl({ context, key, value }), 'ttl callback result'))
    const entryStale =
      override?.stale ??
      (typeof stale === 'number'
        ? stale
        : requireNonNegative(
            stale({ context, key, value, ttl: entryTtl }),
            'stale callback result',
          ))
    return { ttl: entryTtl, stale: entryStale }
  }

  function reportFailure(key: string, err: unknown) {
    reportRedisFailure([{ key, err }], options.failureStrategy, engine.emit)
  }

  return { key: options.keyOf, get, getWithMeta, set, invalidate, peek, refresh, markStale }
}

function toGetResult<T>(resolved: ResolveResult<T>): SwrGetResult<T> {
  switch (resolved.kind) {
    case 'stale':
    case 'polled':
      return toHitResult(resolved.envelope, 'redis')
    case 'fetch':
    case 'direct':
      return toRefreshResult(resolved)
  }
}

function toRefreshResult<T>(resolved: Extract<ResolveResult<T>, { kind: 'fetch' | 'direct' }>) {
  if (resolved.kind === 'direct') return { value: resolved.value, source: 'direct' } as const
  const { kind, ...result } = resolved
  return { ...result, source: kind }
}

function isStale(result: SwrGetResult<unknown>) {
  return result.source === 'redis' && Date.now() >= result.timing.freshUntilMs
}

function toHitResult<T>(entry: Envelope<T>, source: 'memory' | 'redis'): SwrPeekResult<T> {
  return { value: entry.value, source, timing: entry.timing }
}

function validateBatch(batch: SwrWriteBatch<unknown>, primaryKey: string) {
  if (batch.ttl !== undefined) requirePositive(batch.ttl, 'batch ttl')
  if (batch.stale !== undefined) requireNonNegative(batch.stale, 'batch stale')
  const seenKeys = new Set([primaryKey])
  for (const { key, ttl, stale } of batch.secondary) {
    requireNonEmpty(key, 'key')
    if (seenKeys.has(key)) throw new SwrValidationError(`Duplicate cache write key: "${key}"`)
    seenKeys.add(key)
    if (ttl !== undefined) requirePositive(ttl, 'secondary ttl')
    if (stale !== undefined) requireNonNegative(stale, 'secondary stale')
  }
}
