import {
  encodeEnvelope,
  isAcceptable,
  ownBytes,
  readEnvelopeHeader,
  readEnvelopePayload,
  type Accept,
} from './envelope.ts'
import { SwrCacheError } from './errors.ts'
import type { Emit } from './events.ts'
import type { RedisKeys } from './keys.ts'
import type { RedisWriteEntry } from './lock.ts'
import type { MemoryWrite } from './memory.ts'
import { toRedisTtlMs, type ResolvedClientOptions, type ResolvedEngineOptions } from './options.ts'
import type { SwrCodec, SwrEntryTiming } from './types.ts'

export interface WriteSpec<V = unknown> {
  readonly key: string
  readonly value: V
  readonly ttl: number
  readonly stale: number
  readonly codec?: SwrCodec<any>
}

export type CommitPlan<T> = (
  | { readonly kind: 'no-cache'; readonly value: T }
  | {
      readonly kind: 'write'
      readonly primary: Omit<WriteSpec<T>, 'key' | 'codec'>
      readonly secondary?: readonly WriteSpec[]
    }
) & {
  // A multi-page fetch returns a different slice from the page it locks.
  readonly responseOverride?: T
}

export type PreparedWrite<V = unknown> = RedisWriteEntry &
  MemoryWrite & { readonly timing: SwrEntryTiming; readonly value: V }

export function createEntries<T>(
  keys: RedisKeys,
  options: ResolvedEngineOptions<T>,
  valueMode: ResolvedClientOptions['valueMode'],
  emit?: Emit,
) {
  function decode(
    req: { readonly key: string; readonly signal?: AbortSignal; readonly useMemory: boolean },
    buf: Buffer | null,
    accept: Accept,
  ) {
    if (!buf) return MISS
    const header = readEnvelopeHeader(buf)
    // Unknown formats during a deploy are misses. A broken payload must fail the read.
    if (!header) {
      const err = new SwrCacheError(`Unknown cache entry format for key "${req.key}"`)
      emit?.({ type: 'error', reason: 'unreadable', key: req.key, err })
      return MISS
    }
    const { timing } = header
    const now = Date.now()
    if (!isAcceptable(timing, accept, now)) return MISS

    const fresh = now < timing.freshUntilMs
    try {
      const payload = readEnvelopePayload(buf, header)
      const value = options.codec.decode(fresh && req.useMemory ? ownBytes(payload) : payload)
      return { status: fresh ? 'fresh' : 'stale', envelope: { value, timing } } as const
    } catch (err) {
      if (!req.signal?.aborted) emit?.({ type: 'error', reason: 'unreadable', key: req.key, err })
      return { status: 'unreadable', err } as const
    }
  }

  function applyValueMode(value: T) {
    const { codec } = options
    return valueMode === 'original' ? value : codec.decode(codec.encode(value))
  }

  function prepareWrite<V>(
    write: WriteSpec<V>,
    cachedAtMs: number,
    useMemory: boolean,
    role: 'primary' | 'secondary' = 'primary',
  ): PreparedWrite<V> {
    const { key, value, ttl, stale, codec = options.codec } = write
    // A fatal TTL error must take precedence over a codec error that stale data could hide.
    const ttlMs = toRedisTtlMs(ttl + stale)
    // Freeze once so callers cannot mutate shared deadlines.
    const timing = Object.freeze({
      cachedAtMs,
      freshUntilMs: cachedAtMs + ttl * 1000,
      expiresAtMs: cachedAtMs + (ttl + stale) * 1000,
    })
    const { buffer, payload } = encodeEnvelope(value, timing, codec, options.compression)
    // Decode only when a caller or memory uses the value. For a primary, this also checks the
    // codec can read its own output.
    const shouldDecode = valueMode === 'decoded' && (useMemory || role === 'primary')
    const preparedValue = shouldDecode
      ? codec.decode(useMemory ? ownBytes(payload) : payload)
      : value
    const envelope = useMemory ? { value: preparedValue, timing } : undefined
    return { key, dataKey: keys.data(key), timing, buffer, ttlMs, value: preparedValue, envelope }
  }

  function prepareCommit(key: string, plan: CommitPlan<T>, useMemory: boolean) {
    const resolveResponse = (anchorValue: T) =>
      plan.responseOverride === undefined ? anchorValue : applyValueMode(plan.responseOverride)
    if (plan.kind === 'no-cache') {
      // Validate the anchor even when returning a different window.
      const anchorValue = applyValueMode(plan.value)
      return { value: resolveResponse(anchorValue), writes: undefined }
    }
    const cachedAtMs = Date.now()
    const primary = prepareWrite({ ...plan.primary, key }, cachedAtMs, useMemory)
    const secondary = (plan.secondary ?? []).map((write) =>
      prepareWrite(write, cachedAtMs, useMemory, 'secondary'),
    )
    return { value: resolveResponse(primary.value), writes: { primary, secondary } }
  }

  return { decode, applyValueMode, prepareWrite, prepareCommit }
}

const MISS = { status: 'miss' } as const
