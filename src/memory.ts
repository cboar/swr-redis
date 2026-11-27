import type { Envelope } from './envelope.ts'
import type { ResolvedMemory } from './options.ts'
import type { SwrCodec, SwrEntryTiming, SwrValueMode } from './types.ts'

export interface ReadGuard {
  key: string
  version: number
}

// Caches sharing the memory can differ in codec and value mode, so a payload entry carries its
// own codec. Isolated entries decode on every hit; others decode once on the first hit.
export type MemoryEntry =
  | Envelope<unknown>
  | {
      readonly timing: SwrEntryTiming
      readonly payload: Uint8Array
      readonly codec: Pick<SwrCodec<unknown>, 'decode'>
      readonly isolated: boolean
    }

// Without entry, settling only evicts the key.
export interface MemoryWrite {
  key: string
  entry?: MemoryEntry
}

export type PendingWrites = ReadonlyArray<MemoryWrite & { version: number }>

type SettleOutcome = 'populate' | 'evict'

export interface MemoryStore {
  get<T>(key: string, now: number): Envelope<T> | undefined
  beginRead(key: string): ReadGuard
  endRead(guard: ReadGuard | undefined): void
  populate(guard: ReadGuard | undefined, entry: MemoryEntry, now: number): void
  beginWrite(writes: readonly MemoryWrite[]): PendingWrites
  settle(pending: PendingWrites, outcome: SettleOutcome): void
}

export const disabledMemory: MemoryStore = {
  get: () => undefined,
  beginRead: (key) => ({ key, version: 0 }),
  endRead: () => {},
  populate: () => {},
  beginWrite: () => [],
  settle: () => {},
}

export class LruMemory implements MemoryStore {
  private readonly maxEntries: number
  private readonly maxTtlMs: number
  private readonly entries = new Map<string, MemoryEntry>()
  private readonly versions = new KeyVersions()

  constructor(options: ResolvedMemory) {
    this.maxEntries = options.maxEntries
    this.maxTtlMs = options.maxTtlMs
  }

  get entryCount() {
    return this.entries.size
  }

  get versionCount() {
    return this.versions.size
  }

  get<T>(key: string, now: number) {
    const entry = this.entries.get(key)
    if (!entry) return undefined

    this.entries.delete(key)
    const { freshUntilMs, cachedAtMs } = entry.timing
    if (now >= freshUntilMs || now - cachedAtMs >= this.maxTtlMs) return undefined

    if (!('payload' in entry)) {
      this.entries.set(key, entry)
      return entry as Envelope<T>
    }
    // Call through `codec` so class-based codecs keep their `this` binding. A decode error leaves
    // the entry evicted.
    const decoded = { value: entry.codec.decode(entry.payload), timing: entry.timing }
    // A deferred entry drops its bytes once decoded.
    this.entries.set(key, entry.isolated ? entry : decoded)
    return decoded as Envelope<T>
  }

  beginRead(key: string) {
    return { key, version: this.versions.acquire(key) }
  }

  endRead(guard: ReadGuard | undefined) {
    if (guard) this.versions.release(guard.key)
  }

  populate(guard: ReadGuard | undefined, entry: MemoryEntry, now: number) {
    if (!guard || now - entry.timing.cachedAtMs >= this.maxTtlMs) return
    // A write settled during the read, possibly re-entered from decode (such as a JSON reviver).
    if (this.versions.current(guard.key) !== guard.version) return
    this.store(guard.key, entry)
  }

  beginWrite(writes: readonly MemoryWrite[]): PendingWrites {
    return writes.map(({ key, entry }) => ({
      key,
      entry,
      version: this.versions.acquire(key),
    }))
  }

  settle(pending: PendingWrites, outcome: SettleOutcome) {
    for (const { key, entry, version } of pending) {
      const uncontested = this.versions.endWrite(key, version)
      // If another write to the key finished meanwhile, which one Redis applied last is unknown.
      if (outcome === 'populate' && entry && uncontested) this.store(key, entry)
      else this.entries.delete(key)
    }
  }

  private store(key: string, entry: MemoryEntry) {
    if (this.entries.has(key)) {
      this.entries.delete(key)
    } else if (this.entries.size >= this.maxEntries) {
      this.entries.delete(this.entries.keys().next().value!)
    }
    this.entries.set(key, entry)
  }
}

export const NOT_DECODED = Symbol('not decoded')

// `value` is the value delivered with this write or read, or NOT_DECODED to decode on first hit.
export function toMemoryEntry(
  valueMode: SwrValueMode,
  timing: SwrEntryTiming,
  payload: Uint8Array,
  codec: Pick<SwrCodec<unknown>, 'decode'>,
  value: unknown,
): MemoryEntry {
  if (valueMode !== 'isolated' && value !== NOT_DECODED) return { value, timing }
  return { timing, payload: ownBytes(payload), codec, isolated: valueMode === 'isolated' }
}

// Copies a view that would pin a much larger buffer (a codec slab, Node's Buffer pool, or a Redis
// reply). Buffer#slice doesn't copy, hence the constructor.
function ownBytes(payload: Uint8Array) {
  return payload.byteLength * 2 < payload.buffer.byteLength ? new Uint8Array(payload) : payload
}

// Per-key write counters; entries exist only while an operation on the key is active.
class KeyVersions {
  private readonly versions = new Map<string, { version: number; refs: number }>()

  get size() {
    return this.versions.size
  }

  acquire(key: string) {
    let v = this.versions.get(key)
    if (!v) {
      v = { version: 0, refs: 0 }
      this.versions.set(key, v)
    }
    v.refs++
    return v.version
  }

  current(key: string) {
    return this.versions.get(key)!.version
  }

  endWrite(key: string, version: number) {
    const v = this.versions.get(key)!
    const uncontested = v.version === version
    v.version++
    this.release(key, v)
    return uncontested
  }

  release(key: string, v = this.versions.get(key)!) {
    if (--v.refs === 0) this.versions.delete(key)
  }
}
