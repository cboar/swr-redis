import { SwrRedisError } from './errors.ts'
import type { ResolvedClientOptions } from './options.ts'
import type { SwrEvent } from './types.ts'

export type Emit = (event: SwrEvent) => void

export function createEventEmitter(onEvent?: (event: SwrEvent) => void): Emit | undefined {
  if (!onEvent) return undefined
  return (event) => {
    try {
      const result: unknown = onEvent(event)
      if (typeof (result as PromiseLike<unknown> | null)?.then === 'function') {
        void Promise.resolve(result).catch(() => {})
      }
    } catch {}
  }
}

export function bindCacheEmitter(
  emit: Emit | undefined,
  cacheName: string | undefined,
): Emit | undefined {
  if (!emit || cacheName === undefined) return emit
  return (event) => emit({ ...event, cache: cacheName })
}

// Emits an error event for every failure, then throws under 'protect-source'.
export function reportRedisFailure(
  failures: readonly RedisFailure[],
  strategy: ResolvedClientOptions['failureStrategy'],
  emit: Emit | undefined,
) {
  for (const { key, err } of failures) emit?.({ type: 'error', reason: 'redis', key, err })
  const [first] = failures
  if (!first || strategy === 'availability') return
  throw new SwrRedisError(
    first.key,
    first.err,
    failures.map((f) => f.key),
  )
}

interface RedisFailure {
  readonly key: string
  readonly err: unknown
}
