import type { ClientInternals } from './client.ts'
import { createEntries, type CommitPlan, type PreparedWrite, type WriteSpec } from './entries.ts'
import { ENVELOPE_HEADER_SIZE, readEnvelopeHeader, type Accept, type Envelope } from './envelope.ts'
import { reportRedisFailure, type Emit } from './events.ts'
import {
  isCooldownMarker,
  markStale,
  RedisLock,
  setAndClearLock,
  waitSnapshot,
  type AcquireOutcome,
} from './lock.ts'
import type { MemoryStore, MemoryWrite } from './memory.ts'
import { resolveStaleWaitMs, type ResolvedEngineOptions } from './options.ts'
import type { SwrGetOptions } from './types.ts'

export interface KeyRequest {
  readonly key: string
  readonly dataKey: string
  readonly lockKey: string
  readonly signal?: AbortSignal
  readonly waitUntil?: (promise: Promise<unknown>) => void
  readonly useMemory: boolean
  readonly staleWaitMs: number
  // True when a stale refresh may outlive the call (runtime 'server' or a waitUntil hook).
  readonly canReturnStaleEarly: boolean
}

export type UnresolvedRead<T> =
  | { readonly status: 'stale'; readonly req: KeyRequest; readonly envelope: Envelope<T> }
  | { readonly status: 'miss'; readonly req: KeyRequest }
  | { readonly status: 'redis_error'; readonly req: KeyRequest; readonly err: unknown }

export type ReadResult<T> =
  | {
      readonly status: 'fresh'
      readonly source: 'memory' | 'redis'
      readonly envelope: Envelope<T>
    }
  | UnresolvedRead<T>

type Store<T> = ReturnType<typeof createStore<T>>

export function createStore<T>(
  client: ClientInternals,
  options: ResolvedEngineOptions<T>,
  emit?: Emit,
) {
  const { redis, keys, memory } = client
  const entries = createEntries(keys, options, client.options.valueMode, emit)
  const usesMemory = (call?: Pick<SwrGetOptions, 'memory'>) =>
    options.memoryEnabled && call?.memory !== false

  function requestFor(
    key: string,
    call?: Omit<SwrGetOptions, 'staleWait'>,
    staleWaitMs = options.staleWaitMs,
    useMemory = usesMemory(call),
  ): KeyRequest {
    const waitUntil = call?.waitUntil ?? client.waitUntil
    return {
      key,
      dataKey: keys.data(key),
      lockKey: keys.lock(key),
      signal: call?.signal,
      waitUntil,
      useMemory,
      staleWaitMs,
      canReturnStaleEarly: client.options.runtime === 'server' || waitUntil !== undefined,
    }
  }

  async function read(
    key: string,
    call?: SwrGetOptions,
    accept: Accept = 'usable',
  ): Promise<ReadResult<T>> {
    const staleWaitMs =
      call?.staleWait === undefined ? options.staleWaitMs : resolveStaleWaitMs(call.staleWait)
    call?.signal?.throwIfAborted()
    const useMemory = usesMemory(call)
    if (useMemory) {
      const hit = memory.get<T>(key, options.memoryMaxTtlMs)
      if (hit) return { status: 'fresh', source: 'memory', envelope: hit }
    }
    const req = requestFor(key, call, staleWaitMs, useMemory)
    const entry = await readRedis(req, accept)
    switch (entry.status) {
      case 'fresh':
        return { status: 'fresh', source: 'redis', envelope: entry.envelope }
      case 'stale':
        return { status: 'stale', req, envelope: entry.envelope }
      case 'miss':
        return { status: 'miss', req }
      case 'unreadable':
        // Front ends have no stale fallback, so an unreadable entry rejects instead of refetching.
        throw entry.err
      case 'redis_error': {
        // During an outage a fresh copy may outlive maxTtl.
        const kept = useMemory && memory.getUnconfirmed<T>(key)
        if (!kept) return { status: 'redis_error', req, err: entry.err }
        emit?.({ type: 'error', reason: 'redis', key, err: entry.err })
        return { status: 'fresh', source: 'memory', envelope: kept }
      }
    }
  }

  // The guard opens right before GET, so `maxTtl` counts from when it was sent.
  async function readRedis(req: KeyRequest, accept: Accept) {
    const guard = req.useMemory ? memory.beginRead(req.key) : undefined
    try {
      let buf: Buffer | null
      try {
        buf = await redis.get(req.dataKey)
      } catch (err) {
        req.signal?.throwIfAborted()
        return { status: 'redis_error', err } as const
      }
      req.signal?.throwIfAborted()
      // Evict first so a decode failure can't leave an obsolete outage fallback.
      if (guard) memory.confirm(guard, undefined)
      const entry = entries.decode(req, buf, accept)
      if (guard && entry.status === 'fresh') memory.confirm(guard, entry.envelope)
      return entry
    } finally {
      memory.endRead(guard)
    }
  }

  async function readLockState(req: KeyRequest) {
    let header: Buffer
    let lock: Buffer | null
    try {
      ;[header, lock] = await waitSnapshot(
        redis,
        req.dataKey,
        req.lockKey,
        ENVELOPE_HEADER_SIZE - 1,
      )
    } catch (err) {
      req.signal?.throwIfAborted()
      return { status: 'redis_error', err } as const
    }
    req.signal?.throwIfAborted()
    const timing = readEnvelopeHeader(header)?.timing
    const state = !lock ? 'free' : isCooldownMarker(lock) ? 'cooldown' : 'held'
    return { status: state, timing } as const
  }

  const acquire = (req: KeyRequest) => tryLock(req, (lock) => lock.acquire(options.lockTtlMs))
  const takeover = (req: KeyRequest) =>
    tryLock<never>(req, (lock) => lock.takeover(options.lockTtlMs))

  async function tryLock<Other extends Exclude<AcquireOutcome, 'acquired'>>(
    req: KeyRequest,
    send: (lock: RedisLock) => Promise<'acquired' | Other>,
  ) {
    req.signal?.throwIfAborted()
    const lock = new RedisLock(redis, req.lockKey)
    let outcome: 'acquired' | Other
    try {
      outcome = await send(lock)
    } catch (err) {
      // Redis may have granted the lock before the reply was lost.
      releaseInBackground(req, lock)
      req.signal?.throwIfAborted()
      return { status: 'redis_error', err } as const
    }
    if (req.signal?.aborted) {
      if (outcome === 'acquired') releaseInBackground(req, lock)
      throw req.signal.reason
    }
    if (outcome !== 'acquired') return { status: outcome } as const
    return { status: 'acquired', lock: ownedLock(req, lock) } as const
  }

  type PreparedWrites = NonNullable<ReturnType<typeof entries.prepareCommit>['writes']>

  // Start renewal only when the refresh runs so an unused lock can expire.
  function ownedLock(req: KeyRequest, lock: RedisLock) {
    return {
      startRenewal() {
        const renewal = lock.startRenewal(options.lockTtlMs, {
          onRenewError: (err) => emit?.({ type: 'error', reason: 'redis', key: req.key, err }),
          onLockLost: () => emit?.({ type: 'error', reason: 'lock_lost', key: req.key }),
        })
        return () => {
          renewal.stop()
          return renewal.lost
        }
      },
      async commit(writes: PreparedWrites) {
        let committed: boolean
        try {
          committed = await settleWrite(writes.primary, () => lock.commit(writes.primary))
        } catch (err) {
          emit?.({ type: 'error', reason: 'redis', key: req.key, err })
          releaseInBackground(req, lock)
          return undefined
        }
        if (!committed) {
          emit?.({ type: 'error', reason: 'lock_lost', key: req.key })
          return undefined
        }
        await Promise.all(writes.secondary.map(writeSecondary))
        return writes.primary.timing
      },
      release() {
        releaseInBackground(req, lock)
      },
      async cooldown() {
        if (options.failureCooldownMs === 0) {
          releaseInBackground(req, lock)
          return
        }
        try {
          // A false return means ownership was lost, so no marker is needed.
          await lock.cooldown(options.failureCooldownMs)
        } catch (err) {
          emit?.({ type: 'error', reason: 'redis', key: req.key, err })
        }
      },
    }
  }

  function prepareCommit(req: KeyRequest, plan: CommitPlan<T>) {
    return entries.prepareCommit(req.key, plan, req.useMemory)
  }

  // Even a false commit reply can follow a successful write retried after a lost reply.
  async function settleWrite(entry: MemoryWrite, send: () => Promise<boolean>) {
    const pending = memory.beginWrite(entry)
    let stored = false
    try {
      stored = await send()
      return stored
    } finally {
      memory.settle(pending, stored ? 'populate' : 'evict')
    }
  }

  // Secondaries may live in other Cluster slots, so each gets an unguarded SET.
  async function writeSecondary(entry: PreparedWrite) {
    try {
      await settleWrite(entry, async () => {
        await redis.set(entry.dataKey, entry.buffer, entry.ttlMs)
        return true
      })
    } catch (err) {
      emit?.({ type: 'error', reason: 'redis', key: entry.key, err })
    }
  }

  async function set(write: WriteSpec<T>) {
    // Preparation errors reject set under either Redis failure strategy.
    const entry = entries.prepareWrite(write, Date.now(), options.memoryEnabled)
    try {
      await settleWrite(entry, async () => {
        await setAndClearLock(redis, keys.lock(write.key), entry)
        return true
      })
    } catch (err) {
      reportRedisFailure([{ key: write.key, err }], options.failureStrategy, emit)
    }
  }

  function releaseInBackground(req: KeyRequest, lock: RedisLock) {
    const release = lock.release().catch((err: unknown) => {
      emit?.({ type: 'error', reason: 'redis', key: req.key, err })
    })
    client.track(release, req.waitUntil)
  }

  return {
    requestFor,
    read,
    readRedis,
    readLockState,
    acquire,
    takeover,
    prepareCommit,
    set,
    applyValueMode: entries.applyValueMode,
  }
}

export type OwnedLock<T> = Extract<
  Awaited<ReturnType<Store<T>['acquire']>>,
  { status: 'acquired' }
>['lock']

type EvictionTarget = Pick<ClientInternals, 'redis' | 'keys' | 'memory'>

export function unlinkEntry({ redis, keys, memory }: EvictionTarget, key: string) {
  return evictAfter(memory, key, () => redis.unlink([keys.data(key), keys.lock(key)]))
}

export function markEntryStale({ redis, keys, memory }: EvictionTarget, key: string) {
  return evictAfter(memory, key, () => markStale(redis, keys.data(key), keys.lock(key)))
}

// A lost reply can hide a successful invalidation or header patch.
async function evictAfter(memory: MemoryStore, key: string, send: () => Promise<unknown>) {
  const pending = memory.beginWrite({ key })
  try {
    await send()
  } finally {
    memory.settle(pending, 'evict')
  }
}
