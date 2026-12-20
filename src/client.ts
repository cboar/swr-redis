import { createCache } from './cache.ts'
import { SwrValidationError } from './errors.ts'
import { createEventEmitter, reportRedisFailure, type Emit } from './events.ts'
import { createRedisKeys, requireNonEmpty, type RedisKeys } from './keys.ts'
import { disabledMemory, LruMemory, type MemoryStore } from './memory.ts'
import { resolveClientOptions, type ResolvedClientOptions } from './options.ts'
import { toRedisAdapter, type RedisAdapter } from './redis.ts'
import { unlinkEntry } from './store.ts'
import type { SwrCache, SwrCacheOptions, SwrClient, SwrClientOptions } from './types.ts'

export function createSwrClient(options: SwrClientOptions): SwrClient {
  const { redis, ...rest } = options
  return wireClient(toRedisAdapter(redis), rest).swr
}

const clientInternals = new WeakMap<SwrClient, ClientInternals>()

export function internalsOf(swr: SwrClient) {
  const internals = clientInternals.get(swr)
  if (!internals) throw new SwrValidationError('Expected a client created by createSwrClient')
  return internals
}

/** Builds a client on an adapter. Tests use it to reach the internals behind the client. */
export function wireClient(redis: RedisAdapter, options: Omit<SwrClientOptions, 'redis'>) {
  const { onEvent, waitUntil, ...config } = options
  const resolved = resolveClientOptions(config)
  const internals = createClientInternals({
    redis,
    keys: createRedisKeys(resolved.prefix),
    memory: resolved.memory ? new LruMemory(resolved.memory.maxEntries) : disabledMemory,
    options: resolved,
    emit: createEventEmitter(onEvent),
    waitUntil,
  })

  const swr: SwrClient = {
    cache<T = unknown, Context = void>(
      cacheOptions: SwrCacheOptions<T, Context>,
    ): SwrCache<T, Context> {
      return createCache(internals, cacheOptions)
    },

    async invalidateKeys(keys) {
      for (const key of keys) requireNonEmpty(key, 'key')
      await internals.invalidate(keys, resolved.failureStrategy)
    },

    drain: () => internals.drain(),
  }
  clientInternals.set(swr, internals)
  return { swr, internals }
}

interface ClientInternalsInit {
  readonly redis: RedisAdapter
  readonly keys: RedisKeys
  readonly memory: MemoryStore
  readonly options: ResolvedClientOptions
  readonly emit?: Emit
  readonly waitUntil?: (promise: Promise<unknown>) => void
}

export type ClientInternals = ReturnType<typeof createClientInternals>

export function createClientInternals(init: ClientInternalsInit) {
  const inflight = new Set<Promise<unknown>>()

  return {
    ...init,

    track(promise: Promise<unknown>, waitUntil = init.waitUntil) {
      inflight.add(promise)
      const cleanup = () => inflight.delete(promise)
      void promise.then(cleanup, cleanup)
      waitUntil?.(promise)
    },

    async drain() {
      while (inflight.size > 0) {
        await Promise.allSettled([...inflight])
      }
    },

    async invalidate(
      keys: readonly string[],
      strategy: ResolvedClientOptions['failureStrategy'],
      emit = init.emit,
    ) {
      // One UNLINK per key, since Cluster rejects keys from different slots in one command.
      const results = await Promise.allSettled(keys.map((key) => unlinkEntry(init, key)))
      const failures = results.flatMap((result, i) =>
        result.status === 'rejected' ? [{ key: keys[i]!, err: result.reason as unknown }] : [],
      )
      reportRedisFailure(failures, strategy, emit)
    },
  }
}
