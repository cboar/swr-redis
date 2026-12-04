import { SwrValidationError } from './errors.ts'

// The hash tag opens before the non-empty namespace and the type letter follows it, so data and
// lock hash the same text and share a Cluster slot even when the key contains braces.
export function createRedisKeys(prefix: string) {
  // `|` ends the namespace and `}` would end the tag. Escaping `%` too keeps distinct prefixes distinct.
  const ns = prefix.replace(/[%|}]/g, encodeURIComponent)
  return {
    data: (key: string) => `SWR2:{${ns}|${key}}:D`,
    lock: (key: string) => `SWR2:{${ns}|${key}}:L`,
  }
}

export type RedisKeys = ReturnType<typeof createRedisKeys>

export type NonEmptyKeys = readonly [string, ...string[]]

export function requireNonEmpty(value: string, label: 'prefix' | 'name' | 'key') {
  if (value.length === 0) throw new SwrValidationError(`${label} must be a non-empty string`)
  // UTF-8 encoding replaces lone surrogates with U+FFFD, causing distinct values to collide in Redis.
  if (label !== 'name' && !value.isWellFormed())
    throw new SwrValidationError(`${label} must not contain lone surrogates`)
  return value
}
