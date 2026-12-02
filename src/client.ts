import { SwrCacheImpl } from './cache.ts'
import { createEventEmitter, reportRedisError, type Emit } from './events.ts'
import { createRedisKeys, requireNonEmpty, type RedisKeys } from './keys.ts'
import { disabledMemory, LruMemory, type MemoryStore } from './memory.ts'
import { resolveClientOptions, type ResolvedClientOptions } from './options.ts'
import { toSwrRedis, type SwrRedis } from './redis.ts'
import type {
  SwrCache,
  SwrCacheOptions,
  SwrClient,
  SwrClientOptions,
  SwrFailureStrategy,
  SwrNonEmptyKeys,
} from './types.ts'

export function createSwrClient(options: SwrClientOptions): SwrClient {
  const { redis, ...rest } = options
  return createSwrClientFrom(toSwrRedis(redis), rest)
}

export function createSwrClientFrom(
  redis: SwrRedis,
  options: Omit<SwrClientOptions, 'redis'>,
): SwrClient {
  const { onEvent, waitUntil, ...config } = options
  const resolved = resolveClientOptions(config)
  const internals = createClientInternals({
    redis,
    keys: createRedisKeys(resolved.prefix),
    memory: resolved.memory ? new LruMemory(resolved.memory) : disabledMemory,
    options: resolved,
    emit: createEventEmitter(onEvent),
    waitUntil,
  })

  return {
    cache<T = unknown, Context = void>(
      cacheOptions: SwrCacheOptions<T, Context>,
    ): SwrCache<T, Context> {
      const impl = new SwrCacheImpl<T, Context>(internals, cacheOptions)
      return {
        get: impl.get.bind(impl),
        getWithMeta: impl.getWithMeta.bind(impl),
        set: impl.set.bind(impl),
        invalidate: impl.invalidate.bind(impl),
        key: impl.key.bind(impl),
      }
    },

    async invalidateKeys(keys) {
      const [first, ...rest] = keys
      if (first === undefined) return
      for (const key of keys) requireNonEmpty(key, 'key')
      await internals.invalidate([first, ...rest], resolved.failureStrategy)
    },

    drain: () => internals.drain(),
  }
}

interface ClientInternalsInit {
  readonly redis: SwrRedis
  readonly keys: RedisKeys
  readonly memory: MemoryStore
  readonly options: ResolvedClientOptions
  readonly emit?: Emit
  readonly waitUntil?: (promise: Promise<unknown>) => void
}

export interface ClientInternals extends ClientInternalsInit {
  track(promise: Promise<unknown>, waitUntil?: (promise: Promise<unknown>) => void): void
  drain(): Promise<void>
  invalidate(keys: SwrNonEmptyKeys, strategy: SwrFailureStrategy, emit?: Emit): Promise<void>
}

export function createClientInternals(init: ClientInternalsInit): ClientInternals {
  const { redis, keys: redisKeys, memory } = init
  const inflight = new Set<Promise<unknown>>()

  return {
    ...init,

    track(promise, waitUntil = init.waitUntil) {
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

    async invalidate(keys, strategy, emit = init.emit) {
      // One UNLINK per key, since Cluster rejects keys from different slots in one command.
      const results = await Promise.allSettled(
        keys.map(async (key) => {
          const pending = memory.beginWrite({ key })
          try {
            await redis.unlink([redisKeys.data(key), redisKeys.lock(key)])
          } finally {
            memory.settle(pending, 'evict')
          }
        }),
      )
      const [first, ...rest] = keys.filter((_, i) => results[i]!.status === 'rejected')
      if (first === undefined) return
      const { reason } = results.find((result) => result.status === 'rejected')!
      const redisError = reportRedisError([first, ...rest], reason, strategy, emit)
      if (redisError) throw redisError
    },
  }
}
