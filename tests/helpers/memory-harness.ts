import { LruMemory } from '../../src/memory.ts'
import { resolveMemory } from '../../src/options.ts'
import type { SwrClientOptions } from '../../src/types.ts'

export function createLruMemory(
  options: Exclude<SwrClientOptions['memory'], false | undefined> = true,
): LruMemory {
  return new LruMemory(resolveMemory(options)!)
}
