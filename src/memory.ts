import type { Envelope } from './envelope.ts'

// `confirmedAtMs` is when the Redis command was sent, so a slow reply can't stretch `maxTtl`.
export interface ReadGuard {
  key: string
  version: number
  confirmedAtMs: number
}

// Without envelope, settling only evicts the key.
export interface MemoryWrite {
  key: string
  envelope?: Envelope<unknown>
}

export type PendingWrite = MemoryWrite & {
  readonly version: number
  readonly confirmedAtMs: number
}

type SettleOutcome = 'populate' | 'evict'

export interface MemoryStore {
  get<T>(key: string, maxTtlMs: number): Envelope<T> | undefined
  getUnconfirmed<T>(key: string): Envelope<T> | undefined
  beginRead(key: string): ReadGuard
  endRead(guard: ReadGuard | undefined): void
  confirm(guard: ReadGuard, envelope: Envelope<unknown> | undefined): void
  beginWrite(write: MemoryWrite): PendingWrite
  settle(pending: PendingWrite, outcome: SettleOutcome): void
}

export const disabledMemory: MemoryStore = {
  get: () => undefined,
  getUnconfirmed: () => undefined,
  beginRead: (key) => ({ key, version: 0, confirmedAtMs: 0 }),
  endRead: () => {},
  confirm: () => {},
  beginWrite: ({ key }) => ({ key, version: 0, confirmedAtMs: 0 }),
  settle: () => {},
}

export class LruMemory implements MemoryStore {
  private readonly maxEntries: number
  private readonly entries = new Map<
    string,
    { envelope: Envelope<unknown>; confirmedAtMs: number }
  >()
  private readonly versions = new KeyVersions()

  constructor(maxEntries: number) {
    this.maxEntries = maxEntries
  }

  get entryCount() {
    return this.entries.size
  }

  get versionCount() {
    return this.versions.size
  }

  get<T>(key: string, maxTtlMs: number) {
    const entry = this.entries.get(key)
    if (!entry) return undefined
    const now = Date.now()
    if (now >= entry.envelope.timing.freshUntilMs) {
      this.entries.delete(key)
      return undefined
    }
    // Past the bound, the entry stays for getUnconfirmed until a Redis read replaces it. A clock
    // that stepped back can't prove the bound, so it misses too.
    const age = now - entry.confirmedAtMs
    if (age < 0 || age >= maxTtlMs) return undefined

    this.entries.delete(key)
    this.entries.set(key, entry)
    return entry.envelope as Envelope<T>
  }

  // For when the Redis read that would confirm an entry fails.
  getUnconfirmed<T>(key: string) {
    const entry = this.entries.get(key)
    if (entry && Date.now() < entry.envelope.timing.freshUntilMs)
      return entry.envelope as Envelope<T>
    return undefined
  }

  beginRead(key: string) {
    return { key, version: this.versions.acquire(key), confirmedAtMs: Date.now() }
  }

  endRead(guard: ReadGuard | undefined) {
    if (guard) this.versions.release(guard.key)
  }

  // Stores the fresh entry Redis returned, or evicts without one. Skipped if a write or
  // invalidation finished during the read, even one triggered from decode.
  confirm({ key, version, confirmedAtMs }: ReadGuard, envelope: Envelope<unknown> | undefined) {
    if (this.versions.current(key) !== version) return
    if (envelope) this.store(key, envelope, confirmedAtMs)
    else this.entries.delete(key)
  }

  beginWrite({ key, envelope }: MemoryWrite): PendingWrite {
    return { key, envelope, version: this.versions.acquire(key), confirmedAtMs: Date.now() }
  }

  settle({ key, envelope, version, confirmedAtMs }: PendingWrite, outcome: SettleOutcome) {
    const uncontested = this.versions.endWrite(key, version)
    // If another write to the key finished meanwhile, which one Redis applied last is unknown.
    if (outcome === 'populate' && envelope && uncontested) this.store(key, envelope, confirmedAtMs)
    else this.entries.delete(key)
  }

  private store(key: string, envelope: Envelope<unknown>, confirmedAtMs: number) {
    if (this.entries.has(key)) {
      this.entries.delete(key)
    } else if (this.entries.size >= this.maxEntries) {
      this.entries.delete(this.entries.keys().next().value!)
    }
    this.entries.set(key, { envelope, confirmedAtMs })
  }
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
