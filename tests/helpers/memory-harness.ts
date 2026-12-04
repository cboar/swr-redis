import assert from 'node:assert/strict'
import { SwrCacheImpl } from '../../src/cache.ts'
import { createEventEmitter } from '../../src/events.ts'
import { createRedisKeys } from '../../src/keys.ts'
import { LruMemory } from '../../src/memory.ts'
import { DEFAULTS, resolveClientOptions, resolveMemory } from '../../src/options.ts'
import { createClientInternals } from '../../src/client.ts'
import type {
  SwrCacheOptions,
  SwrClientOptions,
  SwrEvent,
  SwrSharedOptions,
} from '../../src/types.ts'
import type { TestContext } from 'node:test'
import { createFakeRedis } from '../fake-redis.ts'
import { useRedisClock } from './clock.ts'
import { testCodec } from './envelope.ts'

export function createLruMemory(
  options: Exclude<SwrClientOptions['memory'], false | undefined> = true,
): LruMemory {
  return new LruMemory(resolveMemory(options)!)
}

export interface MemoryHarnessClientOptions extends SwrSharedOptions {
  onEvent?: (event: SwrEvent) => void
  runtime?: SwrClientOptions['runtime']
}

// Uses the real client wiring and fails the test if any key versions leak.
export function memoryHarness<T, Context = void>(
  t: TestContext,
  options: SwrCacheOptions<T, Context>,
  clientOptions: MemoryHarnessClientOptions = {},
  memory = createLruMemory(),
) {
  const redis = createFakeRedis(1000)
  useRedisClock(t, redis)
  const { onEvent, ...sharedOptions } = clientOptions
  const internals = createClientInternals({
    redis: redis.port(),
    keys: createRedisKeys(DEFAULTS.prefix),
    memory,
    options: resolveClientOptions({
      pollInterval: 0.001,
      ...sharedOptions,
      codec: testCodec,
      memory: true,
    }),
    emit: createEventEmitter(onEvent),
  })
  const cache = new SwrCacheImpl<T, Context>(internals, options)
  t.after(async () => {
    await internals.drain()
    assert.equal(memory.versionCount, 0, 'leaked memory key versions')
  })

  return { redis, memory, cache, internals }
}
