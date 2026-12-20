import type { ClientInternals } from './client.ts'
import {
  encodeEnvelope,
  ENVELOPE_HEADER_SIZE,
  isAcceptable,
  readEnvelopeHeader,
  readEnvelopePayload,
  type Accept,
  type Envelope,
} from './envelope.ts'
import { DirectFetches } from './direct.ts'
import { isFatalError, SwrCacheError, SwrTimeoutError, SwrValidationError } from './errors.ts'
import { bindCacheEmitter, reportRedisFailure, type Emit } from './events.ts'
import { requireNonEmpty } from './keys.ts'
import {
  isCooldownMarker,
  markStale,
  RedisLock,
  setAndClearLock,
  waitSnapshot,
  type AcquireOutcome,
  type RedisWriteEntry,
} from './lock.ts'
import type { MemoryWrite } from './memory.ts'
import {
  requireNonNegative,
  requirePositive,
  resolveCacheOptions,
  resolveStaleWaitMs,
  toRedisTtlMs,
  type ResolvedCacheOptions,
} from './options.ts'
import { awaitWithin, pollDelayMs, sleep, startBoundedFetch, type FetchFailure } from './timing.ts'
import type {
  SwrCache,
  SwrCacheOptions,
  SwrCacheWrite,
  SwrCodec,
  SwrEntryTiming,
  SwrEvent,
  SwrFetchResult,
  SwrGetOptions,
  SwrGetResult,
  SwrPeekResult,
} from './types.ts'
import { SwrNoCache, SwrWriteBatch } from './wrappers.ts'

interface ReadRequest {
  readonly key: string
  readonly dataKey: string
  readonly lockKey: string
  readonly signal?: AbortSignal
  readonly waitUntil?: (promise: Promise<unknown>) => void
  readonly useMemory: boolean
  readonly staleWaitMs: number
  // True when work may outlive the call (runtime 'server' or a waitUntil hook).
  readonly canDetach: boolean
}

interface CacheRequest<Context> extends ReadRequest {
  readonly context: Context
  // Key used to coalesce direct fetches. Defaults to `key`.
  readonly directKey?: string
}

export type ReadResult<T> =
  | { readonly memory: Envelope<T> }
  | { readonly req: ReadRequest; readonly redisError: unknown }
  | {
      readonly req: ReadRequest
      readonly entry: { readonly envelope: Envelope<T>; readonly fresh: boolean } | undefined
    }

export interface GetOutcome<R> {
  readonly result: R
  readonly source: SwrGetResult<unknown>['source']
  readonly stale: boolean
}

type TakeoverAttempt =
  { status: 'acquired'; lock: RedisLock } | { status: 'redis_error'; err: unknown }

type LockAttempt = TakeoverAttempt | { status: Exclude<AcquireOutcome, 'acquired'> }

// `value` is returned to the caller for a primary write and ignored for secondary writes.
type PreparedWrite<V = unknown> = RedisWriteEntry &
  MemoryWrite & { readonly timing: SwrEntryTiming; readonly value: V }

interface Lifetime {
  readonly ttl: number
  readonly stale: number
}

interface ResolvedWrite<V> {
  readonly key: string
  readonly value: V
  readonly lifetime: Lifetime
  readonly codec: SwrCodec<V>
  readonly secondary?: boolean
}

type PreparedCommit<T> =
  | { kind: 'no-cache'; value: T }
  | {
      kind: 'write'
      primary: PreparedWrite<T>
      secondary: readonly PreparedWrite[]
    }

// `retry`: the header looked acceptable but the full read didn't, so poll again.
type PollSnapshot<T> =
  | { status: 'hit'; envelope: Envelope<T> }
  | { status: 'locked' | 'cooldown' | 'unlocked' | 'retry' }
  | { status: 'redis_error'; err: unknown }

type ValueRead<T> =
  { entry: { envelope: Envelope<T>; fresh: boolean } | undefined } | { redisError: unknown }

type WaitResult<T> =
  | { outcome: 'resolved'; envelope: Envelope<T> }
  | { outcome: 'timeout'; elapsedMs: number; stale?: Envelope<T> }
  | { outcome: 'error'; err: unknown }
  | { outcome: 'lock_takeover'; lock: RedisLock }

// Result of a tracked refresh; never rejects.
type RefreshOutcome<T> =
  { kind: 'ok'; result: Fetched<T> } | { kind: 'failed'; err: unknown; fallback?: Envelope<T> }

type Fetched<T> = Extract<SwrGetResult<T>, { source: 'fetch' }>

type FetchTrigger = Extract<SwrEvent, { type: 'fetch' }>['trigger']

export class SwrCacheImpl<T = unknown, Context = void> implements SwrCache<T, Context> {
  private readonly client: ClientInternals
  private readonly options: ResolvedCacheOptions<T, Context>
  private readonly fetch: SwrCacheOptions<T, Context>['fetch']
  private readonly emit?: Emit
  private readonly directFetches: DirectFetches<T>

  constructor(client: ClientInternals, options: SwrCacheOptions<T, Context>) {
    this.client = client
    this.options = resolveCacheOptions(client.options, options)
    this.fetch = options.fetch
    this.emit = bindCacheEmitter(client.emit, options.name)
    this.directFetches = new DirectFetches()
  }

  key(context: Context) {
    return this.options.keyOf(context)
  }

  async get(context: Context, options?: SwrGetOptions) {
    return (await this.getWithMeta(context, options)).value
  }

  async getWithMeta(context: Context, options?: SwrGetOptions) {
    const key = this.options.keyOf(context)
    return this.recordGet(key, async () => {
      const result = await this.resolveRead(await this.readEntry(key, options), context)
      return { result, source: result.source, stale: isStale(result) }
    })
  }

  async recordGet<R>(key: string, run: () => Promise<GetOutcome<R>>) {
    const startedAt = Date.now()
    try {
      const { result, source, stale } = await run()
      this.emit?.({ type: 'get', key, durationMs: Date.now() - startedAt, ok: true, source, stale })
      return result
    } catch (err) {
      this.emit?.({ type: 'get', key, durationMs: Date.now() - startedAt, ok: false, err })
      throw err
    }
  }

  // Read memory, then Redis, without acting on the result.
  async readEntry(
    key: string,
    options: SwrGetOptions | undefined,
    accept: Accept = 'usable',
  ): Promise<ReadResult<T>> {
    const staleWaitMs =
      options?.staleWait === undefined
        ? this.options.staleWaitMs
        : resolveStaleWaitMs(options.staleWait)
    options?.signal?.throwIfAborted()

    if (this.options.memoryEnabled && options?.memory !== false) {
      const hit = this.client.memory.get<T>(key, this.options.memoryMaxTtlMs)
      if (hit) return { memory: hit }
    }

    const { memory } = this.client
    const req = this.request(key, options, staleWaitMs)
    const read = await this.readValue(req, accept)
    if ('entry' in read) return { req, entry: read.entry }
    // Serve a fresh entry past maxTtl, so an outage doesn't turn into source load or rejections.
    const kept = req.useMemory && memory.getUnconfirmed<T>(key)
    if (!kept) return { req, redisError: read.redisError }
    this.emit?.({ type: 'error', reason: 'redis', key, err: read.redisError })
    return { memory: kept }
  }

  private request(
    key: string,
    options: Omit<SwrGetOptions, 'staleWait'> | undefined,
    staleWaitMs = this.options.staleWaitMs,
  ): ReadRequest {
    const { keys } = this.client
    const waitUntil = options?.waitUntil ?? this.client.waitUntil
    return {
      key,
      dataKey: keys.data(key),
      lockKey: keys.lock(key),
      signal: options?.signal,
      waitUntil,
      useMemory: this.options.memoryEnabled && options?.memory !== false,
      staleWaitMs,
      canDetach: this.client.options.runtime === 'server' || waitUntil !== undefined,
    }
  }

  async resolveRead(
    read: ReadResult<T>,
    context: Context,
    directKey?: string,
  ): Promise<SwrGetResult<T>> {
    if ('memory' in read) return cached(read.memory, 'memory')
    if ('entry' in read && read.entry?.fresh) return cached(read.entry.envelope, 'redis')
    const req = { ...read.req, context, directKey }
    if ('redisError' in read) return this.onRedisError(req, read.redisError)
    if (!read.entry) return this.onColdMiss(req)
    return this.onStaleHit(req, read.entry.envelope)
  }

  async set(context: Context, value: T) {
    const { redis, keys, memory } = this.client
    const key = this.options.keyOf(context)
    const lifetime = this.resolveLifetime(context, key, value)
    const write = this.prepareWrite(
      { key, value, lifetime, codec: this.options.codec },
      Date.now(),
      this.options.memoryEnabled,
    )

    const pending = memory.beginWrite(write)
    try {
      await setAndClearLock(redis, keys.lock(key), write)
    } catch (err) {
      memory.settle(pending, 'evict')
      this.reportRedisFailure(key, err)
      return
    }
    memory.settle(pending, 'populate')
  }

  async invalidate(context: Context) {
    await this.client.invalidate(
      [this.options.keyOf(context)],
      this.options.failureStrategy,
      this.emit,
    )
  }

  async peek(context: Context, options?: Pick<SwrGetOptions, 'signal' | 'memory'>) {
    const read = await this.readEntry(this.options.keyOf(context), options, 'fresh')
    if ('memory' in read) return cached(read.memory, 'memory')
    if ('entry' in read) return read.entry && cached(read.entry.envelope, 'redis')
    this.reportRedisFailure(read.req.key, read.redisError)
    return undefined
  }

  async refresh(context: Context, options?: Omit<SwrGetOptions, 'staleWait'>) {
    const req = { ...this.request(this.options.keyOf(context), options), context }
    const attempt = await this.tryLock(req, 'takeover')
    if (attempt.status === 'redis_error') return this.onRedisError(req, attempt.err, 'refresh')
    return this.refreshOwned(req, attempt.lock, 'refresh')
  }

  async markStale(context: Context) {
    const { redis, keys, memory } = this.client
    const key = this.options.keyOf(context)
    const pending = memory.beginWrite({ key })
    try {
      await markStale(redis, keys.data(key), keys.lock(key))
    } catch (err) {
      this.reportRedisFailure(key, err)
    } finally {
      // Evicts on failure too, since Redis may have applied the patch.
      memory.settle(pending, 'evict')
    }
  }

  // The value GET shared by direct reads and waiter polls. The guard opens right before it, so
  // `maxTtl` counts from when it was sent.
  private async readValue(req: ReadRequest, accept: Accept): Promise<ValueRead<T>> {
    const { redis, memory } = this.client
    const guard = req.useMemory ? memory.beginRead(req.key) : undefined
    try {
      let buf: Buffer | null
      try {
        buf = await redis.get(req.dataKey)
      } catch (err) {
        req.signal?.throwIfAborted()
        return { redisError: err }
      }
      req.signal?.throwIfAborted()
      // Without a fresh entry Redis no longer holds the kept one, so a later outage must not serve
      // it. Evicting first covers a decode that throws.
      if (guard) memory.confirm(guard, undefined)
      const entry = this.decodeEntry(req, buf, accept)
      if (guard && entry?.fresh) memory.confirm(guard, entry.envelope)
      return { entry }
    } finally {
      memory.endRead(guard)
    }
  }

  private decodeEntry(req: ReadRequest, buf: Buffer | null, accept: Accept) {
    if (!buf) return undefined
    const header = readEnvelopeHeader(buf)
    // An unknown format is expected during a deploy, so it reads as a miss rather than an error.
    if (!header) {
      const err = new SwrCacheError(`Unknown cache entry format for key "${req.key}"`)
      this.emit?.({ type: 'error', reason: 'unreadable', key: req.key, err })
      return undefined
    }
    const { timing } = header
    const now = Date.now()
    if (!isAcceptable(timing, accept, now)) return undefined

    const fresh = now < timing.freshUntilMs
    let value: T
    try {
      const payload = readEnvelopePayload(buf, header)
      value = this.options.codec.decode(fresh && req.useMemory ? ownBytes(payload) : payload)
    } catch (err) {
      if (!req.signal?.aborted)
        this.emit?.({ type: 'error', reason: 'unreadable', key: req.key, err })
      throw err
    }
    return { envelope: { value, timing }, fresh }
  }

  private tryLock(req: CacheRequest<Context>, mode: 'takeover'): Promise<TakeoverAttempt>
  private tryLock(req: CacheRequest<Context>): Promise<LockAttempt>
  private async tryLock(
    req: CacheRequest<Context>,
    mode: 'acquire' | 'takeover' = 'acquire',
  ): Promise<LockAttempt> {
    const { signal } = req
    signal?.throwIfAborted()
    const lock = new RedisLock(this.client.redis, req.lockKey)
    let outcome: AcquireOutcome
    try {
      outcome = await lock[mode](this.options.lockTtlMs)
    } catch (err) {
      // Redis may have granted the lock before the reply was lost.
      this.releaseInBackground(req, lock)
      signal?.throwIfAborted()
      return { status: 'redis_error', err }
    }
    if (signal?.aborted) {
      if (outcome === 'acquired') this.releaseInBackground(req, lock)
      throw signal.reason
    }
    return outcome === 'acquired' ? { status: 'acquired', lock } : { status: outcome }
  }

  private async onStaleHit(
    req: CacheRequest<Context>,
    stale: Envelope<T>,
  ): Promise<SwrGetResult<T>> {
    const attempt = await this.tryLock(req)
    const usable = isUsable(stale)

    switch (attempt.status) {
      case 'redis_error':
        return usable
          ? this.serveStaleAfterRedisError(req.key, stale, attempt.err)
          : this.onRedisError(req, attempt.err)
      case 'cooldown':
        return usable ? cached(stale, 'redis') : this.wait(req)
      case 'busy':
        if (!usable) return this.wait(req)
        return req.staleWaitMs === 0 ? cached(stale, 'redis') : this.wait(req, stale)
      case 'acquired':
        // An expired snapshot refreshes as a cold miss.
        return usable
          ? this.refreshStale(req, attempt.lock, stale)
          : this.refreshOwned(req, attempt.lock, 'miss')
    }
  }

  private async onColdMiss(req: CacheRequest<Context>) {
    const attempt = await this.tryLock(req)
    if (attempt.status === 'redis_error') return this.onRedisError(req, attempt.err)
    if (attempt.status !== 'acquired') return this.wait(req)
    return this.refreshOwned(req, attempt.lock, 'miss')
  }

  private async wait(req: CacheRequest<Context>, stale?: Envelope<T>): Promise<SwrGetResult<T>> {
    let result: WaitResult<T>
    try {
      result = await this.waitForEntry(req, stale)
    } catch (err) {
      if (req.signal?.aborted) throw req.signal.reason
      // waitForEntry only throws non-abort errors from decodeEntry.
      if (!isUsable(stale)) throw err
      return cached(stale, 'redis')
    }

    switch (result.outcome) {
      case 'resolved':
        return cached(result.envelope, 'redis')
      case 'timeout':
        if (result.stale) return cached(result.stale, 'redis')
        throw new SwrTimeoutError(req.key, result.elapsedMs, 'wait')
      case 'error':
        return isUsable(stale)
          ? this.serveStaleAfterRedisError(req.key, stale, result.err)
          : this.onRedisError(req, result.err)
      case 'lock_takeover':
        return this.refreshOwned(req, result.lock, 'miss')
    }
  }

  private async waitForEntry(
    req: CacheRequest<Context>,
    stale: Envelope<T> | undefined,
  ): Promise<WaitResult<T>> {
    const { fetchTimeoutMs, pollIntervalMs } = this.options
    const { signal } = req
    const startedAt = Date.now()

    while (true) {
      // fetchTimeout is the waiting limit and caps staleWait. An expired snapshot waits as cold.
      const usable = isUsable(stale) ? stale : undefined
      const limitMs = usable ? Math.min(req.staleWaitMs, fetchTimeoutMs) : fetchTimeoutMs
      const elapsedMs = Date.now() - startedAt
      if (elapsedMs >= limitMs) return { outcome: 'timeout', elapsedMs, stale: usable }

      await sleep(pollDelayMs(pollIntervalMs, limitMs, elapsedMs), signal)

      const accept: Accept = isUsable(stale) ? 'fresh' : 'usable'
      const snapshot = await this.pollSnapshot(req, accept)
      if (snapshot.status === 'redis_error') return { outcome: 'error', err: snapshot.err }
      if (snapshot.status === 'hit') return { outcome: 'resolved', envelope: snapshot.envelope }
      if (snapshot.status === 'retry' || snapshot.status === 'locked') continue
      // The lock is free or cooling down, so no refresh is coming for a stale waiter.
      if (isUsable(stale)) return { outcome: 'resolved', envelope: stale }
      // Cold waiters keep polling through a cooldown; one acquires once Redis reports it gone.
      if (snapshot.status === 'cooldown') continue

      const attempt = await this.tryLock(req)
      if (attempt.status === 'redis_error') return { outcome: 'error', err: attempt.err }
      if (attempt.status === 'acquired') return { outcome: 'lock_takeover', lock: attempt.lock }
    }
  }

  // Only the script's atomic reply decides anything about the lock; the follow-up GET only
  // supplies a value.
  private async pollSnapshot(req: CacheRequest<Context>, accept: Accept): Promise<PollSnapshot<T>> {
    const { signal } = req
    let headerBytes: Buffer
    let lock: Buffer | null
    try {
      ;[headerBytes, lock] = await waitSnapshot(
        this.client.redis,
        req.dataKey,
        req.lockKey,
        ENVELOPE_HEADER_SIZE - 1,
      )
    } catch (err) {
      signal?.throwIfAborted()
      return { status: 'redis_error', err }
    }
    signal?.throwIfAborted()

    const header = readEnvelopeHeader(headerBytes)
    if (header && isAcceptable(header.timing, accept, Date.now())) {
      const read = await this.readValue(req, accept)
      if ('redisError' in read) return { status: 'redis_error', err: read.redisError }
      return read.entry ? { status: 'hit', envelope: read.entry.envelope } : { status: 'retry' }
    }
    if (!lock) return { status: 'unlocked' }
    return { status: isCooldownMarker(lock) ? 'cooldown' : 'locked' }
  }

  private async refreshOwned(
    req: CacheRequest<Context>,
    lock: RedisLock,
    trigger: Exclude<FetchTrigger, 'stale'>,
  ): Promise<Fetched<T>> {
    const done = this.runRefresh(req, lock, trigger)
    this.client.track(done, req.waitUntil)
    const outcome = await awaitWithin(done, req.signal)
    if (outcome.kind === 'failed') throw outcome.err
    return outcome.result
  }

  private async refreshStale(req: CacheRequest<Context>, lock: RedisLock, stale: Envelope<T>) {
    const done = this.runRefresh(req, lock, 'stale', stale)
    this.client.track(done, req.waitUntil)

    // Leaving via `signal` or `staleWait` detaches the caller; the refresh keeps running.
    // Serverless without a hook ignores staleWait: the winner waits for its refresh.
    if (req.canDetach) {
      // Return without awaiting so a microtask-fast refresh can't beat a 0 ms staleWait.
      if (req.staleWaitMs === 0) return cached(stale, 'redis')
      const outcome = await awaitWithin(done, req.signal, req.staleWaitMs)
      if (outcome) return unwrapRefresh(outcome)
      if (isUsable(stale)) return cached(stale, 'redis')
      // The snapshot expired while waiting, so keep waiting as a cold caller.
    }
    return unwrapRefresh(await awaitWithin(done, req.signal))
  }

  // Never rejects; settles after the commit or cooldown swap and memory update.
  private async runRefresh(
    req: CacheRequest<Context>,
    lock: RedisLock,
    trigger: FetchTrigger,
    stale?: Envelope<T>,
  ): Promise<RefreshOutcome<T>> {
    const { key } = req
    const renewal = lock.startRenewal(this.options.lockTtlMs, {
      onRenewError: (err) => this.emit?.({ type: 'error', reason: 'redis', key, err }),
      onLockLost: () => this.emit?.({ type: 'error', reason: 'lock_lost', key }),
    })
    // Preparing inside the fetch reports codec and validation errors as fetch failures.
    const outcome = await this.startFetch(key, trigger, false, async (signal) => {
      const result = await this.fetch(req.context, {
        key: this.options.keyOf,
        signal,
        cacheWrite: 'attempt',
      })
      // Skip the codec for a result discarded after a timeout.
      signal.throwIfAborted()
      return this.prepareCommit(req, result)
    }).result
    renewal.stop()

    if (outcome.status !== 'resolved') {
      // Cools down after preparation errors too, so a deterministic bug can't hot-loop the source.
      await this.endFailedRefresh(req, lock, renewal.lost)
      return this.refreshFailure(outcome, stale)
    }
    const prepared = outcome.value
    if (prepared.kind === 'no-cache') {
      if (!renewal.lost) this.releaseInBackground(req, lock)
      return { kind: 'ok', result: fetched(prepared.value) }
    }
    // A lost lock sends no write, so memory is left as it is.
    if (renewal.lost) return { kind: 'ok', result: fetched(prepared.primary.value) }
    return { kind: 'ok', result: await this.commit(req, lock, prepared) }
  }

  // Reports one fetch event per source call when it settles, whether or not a caller is attached.
  private startFetch<R>(
    key: string,
    trigger: FetchTrigger,
    direct: boolean,
    run: (signal: AbortSignal) => Promise<R>,
  ) {
    const fetch = startBoundedFetch(key, this.options.fetchTimeoutMs, run)
    const { emit } = this
    if (emit) {
      const startedAt = Date.now()
      // Registered before any caller awaits the result, so the event precedes the commit.
      void fetch.result.then((outcome) => {
        const durationMs = Date.now() - startedAt
        emit(
          outcome.status === 'resolved'
            ? { type: 'fetch', key, durationMs, trigger, direct, ok: true }
            : { type: 'fetch', key, durationMs, trigger, direct, ok: false, err: outcome.err },
        )
      })
    }
    return fetch
  }

  private async endFailedRefresh(req: CacheRequest<Context>, lock: RedisLock, lockLost: boolean) {
    if (lockLost) return
    const { failureCooldownMs } = this.options
    if (failureCooldownMs === 0) {
      this.releaseInBackground(req, lock)
      return
    }
    try {
      // A false return means ownership was lost, so no marker is needed.
      await lock.cooldown(failureCooldownMs)
    } catch (err) {
      this.emit?.({ type: 'error', reason: 'redis', key: req.key, err })
    }
  }

  private refreshFailure(failure: FetchFailure, stale: Envelope<T> | undefined): RefreshOutcome<T> {
    // Judged when the refresh settles: the snapshot may have expired meanwhile.
    const fallback = isUsable(stale) ? stale : undefined
    if (failure.status === 'timeout' || !fallback)
      return { kind: 'failed', err: failure.err, fallback }
    const { err, fatal } = this.classifyFailure(failure.err)
    return fatal ? { kind: 'failed', err } : { kind: 'failed', err, fallback }
  }

  // A throwing isFatal makes its own error the fatal one, so the refresh still never rejects.
  private classifyFailure(err: unknown) {
    try {
      return { err, fatal: isFatalError(err, this.options.isFatal) }
    } catch (thrown) {
      return { err: thrown, fatal: true }
    }
  }

  private async onRedisError(
    req: CacheRequest<Context>,
    err: unknown,
    trigger: Exclude<FetchTrigger, 'stale'> = 'miss',
  ) {
    this.reportRedisFailure(req.key, err)
    req.signal?.throwIfAborted()
    // A shared direct fetch may have started before this refresh was called.
    const directKey = trigger === 'refresh' ? undefined : (req.directKey ?? req.key)
    const outcome = await this.directFetches.run(directKey, req.signal, () =>
      this.startFetch(req.key, trigger, true, async (signal) => {
        const value = await this.fetchUncached(req, signal)
        // A source that ignores the signal can resolve after abort. Skip the codec for that
        // discarded result.
        signal.throwIfAborted()
        return this.toDelivered(value)
      }),
    )
    if (outcome.status !== 'resolved') throw outcome.err
    return { value: outcome.value, source: 'direct' as const }
  }

  private async fetchUncached(req: CacheRequest<Context>, signal: AbortSignal) {
    const result = await this.fetch(req.context, {
      key: this.options.keyOf,
      signal,
      cacheWrite: 'skip',
    })
    if (result instanceof SwrWriteBatch) {
      validateBatch(result, req.key)
      return result.primary
    }
    return result instanceof SwrNoCache ? result.value : result
  }

  // Apply `valueMode` when a returned value bypassed `prepareWrite`.
  toDelivered(value: T): T {
    const { codec } = this.options
    return this.client.options.valueMode === 'original' ? value : codec.decode(codec.encode(value))
  }

  private serveStaleAfterRedisError(key: string, stale: Envelope<T>, err: unknown) {
    this.emit?.({ type: 'error', reason: 'redis', key, err })
    return cached(stale, 'redis')
  }

  private reportRedisFailure(key: string, err: unknown) {
    reportRedisFailure([{ key, err }], this.options.failureStrategy, this.emit)
  }

  private prepareCommit(req: CacheRequest<Context>, result: SwrFetchResult<T>): PreparedCommit<T> {
    if (result instanceof SwrNoCache) {
      return { kind: 'no-cache', value: this.toDelivered(result.value) }
    }

    const isBatch = result instanceof SwrWriteBatch
    const batch = isBatch ? result : undefined
    const value = isBatch ? result.primary : result
    if (batch) validateBatch(batch, req.key)
    const lifetime = this.resolveLifetime(req.context, req.key, value, batch)

    const cachedAtMs = Date.now()
    const prepare = <V>(write: ResolvedWrite<V>) =>
      this.prepareWrite(write, cachedAtMs, req.useMemory)
    const { codec } = this.options
    const primary = prepare({ key: req.key, value, lifetime, codec })
    const secondary = (batch?.secondary ?? []).map((write) =>
      prepare(resolveSecondary(write, lifetime, codec)),
    )

    return { kind: 'write', primary, secondary }
  }

  private async commit(
    req: CacheRequest<Context>,
    lock: RedisLock,
    prepared: Extract<PreparedCommit<T>, { kind: 'write' }>,
  ) {
    const { memory } = this.client
    const { primary, secondary } = prepared
    const pending = memory.beginWrite(primary)

    let committed: boolean
    try {
      committed = await lock.commit(primary)
    } catch (err) {
      // The commit may still have run in Redis, so evict memory. Return the value even under
      // protect-source because fetch already succeeded.
      memory.settle(pending, 'evict')
      this.emit?.({ type: 'error', reason: 'redis', key: req.key, err })
      this.releaseInBackground(req, lock)
      return fetched(primary.value)
    }

    // Evict even when the lock was lost: if a reply was lost, a resend after reconnecting can find
    // no lock because the first run already wrote the key.
    memory.settle(pending, committed ? 'populate' : 'evict')
    if (!committed) {
      this.emit?.({ type: 'error', reason: 'lock_lost', key: req.key })
      return fetched(primary.value)
    }
    await Promise.all(secondary.map((entry) => this.writeSecondary(entry)))
    return fetched(primary.value, primary.timing)
  }

  // Secondaries may live in other Cluster slots, so each gets its own unguarded SET.
  private async writeSecondary(entry: PreparedWrite) {
    const { redis, memory } = this.client
    const pending = memory.beginWrite(entry)
    try {
      await redis.set(entry.dataKey, entry.buffer, entry.ttlMs)
    } catch (err) {
      memory.settle(pending, 'evict')
      this.emit?.({ type: 'error', reason: 'redis', key: entry.key, err })
      return
    }
    memory.settle(pending, 'populate')
  }

  private releaseInBackground(req: CacheRequest<Context>, lock: RedisLock) {
    const release = lock.release().catch((err: unknown) => {
      this.emit?.({ type: 'error', reason: 'redis', key: req.key, err })
    })
    this.client.track(release, req.waitUntil)
  }

  private prepareWrite<V>(
    write: ResolvedWrite<V>,
    cachedAtMs: number,
    useMemory: boolean,
  ): PreparedWrite<V> {
    const { key, value, lifetime, codec, secondary } = write
    const { ttl, stale } = lifetime
    const ttlMs = toRedisTtlMs(ttl + stale)
    // Freeze once so callers cannot mutate shared deadlines.
    const timing: SwrEntryTiming = Object.freeze({
      cachedAtMs,
      freshUntilMs: cachedAtMs + ttl * 1000,
      expiresAtMs: cachedAtMs + (ttl + stale) * 1000,
    })
    const dataKey = this.client.keys.data(key)
    const { buffer, payload } = encodeEnvelope(value, timing, codec, this.options.compression)
    // Decode only when a caller or memory uses the value. For `set`, this also checks the codec
    // can read its own output.
    const decodes = this.client.options.valueMode === 'decoded' && (useMemory || !secondary)
    const delivered = decodes ? codec.decode(useMemory ? ownBytes(payload) : payload) : value
    const envelope = useMemory ? { value: delivered, timing } : undefined
    return { key, dataKey, timing, buffer, ttlMs, value: delivered, envelope }
  }

  private resolveLifetime(
    context: Context,
    key: string,
    value: T,
    override?: { readonly ttl?: number; readonly stale?: number },
  ): Lifetime {
    const ttl = override?.ttl ?? this.resolveTtl(context, key, value)
    return { ttl, stale: override?.stale ?? this.resolveStale(context, key, value, ttl) }
  }

  private resolveTtl(context: Context, key: string, value: T) {
    const { ttl } = this.options
    if (typeof ttl === 'number') return ttl
    return requirePositive(ttl({ context, key, value }), 'ttl callback result')
  }

  private resolveStale(context: Context, key: string, value: T, ttl: number) {
    const { stale } = this.options
    if (typeof stale === 'number') return stale
    return requireNonNegative(stale({ context, key, value, ttl }), 'stale callback result')
  }
}

function isStale(result: SwrGetResult<unknown>) {
  return result.source === 'redis' && Date.now() >= result.timing.freshUntilMs
}

function isUsable<T>(entry: Envelope<T> | undefined): entry is Envelope<T> {
  return entry !== undefined && Date.now() < entry.timing.expiresAtMs
}

function cached<T>(entry: Envelope<T>, source: 'memory' | 'redis'): SwrPeekResult<T> {
  return { value: entry.value, source, timing: entry.timing }
}

function unwrapRefresh<T>(outcome: RefreshOutcome<T>) {
  if (outcome.kind === 'ok') return outcome.result
  if (outcome.fallback) return cached(outcome.fallback, 'redis')
  throw outcome.err
}

function fetched<T>(value: T, timing?: SwrEntryTiming): Fetched<T> {
  return timing ? { value, source: 'fetch', timing } : { value, source: 'fetch' }
}

// Copy a view that shares a much larger ArrayBuffer (Node's Buffer pool, a Redis reply, or a
// reused codec buffer) so memory entries don't keep it alive. Buffer#slice doesn't copy.
function ownBytes(payload: Uint8Array) {
  return payload.byteLength * 2 < payload.buffer.byteLength ? new Uint8Array(payload) : payload
}

function resolveSecondary(
  write: SwrCacheWrite,
  primary: Lifetime,
  primaryCodec: SwrCodec<any>,
): ResolvedWrite<unknown> {
  return {
    key: write.key,
    value: write.value,
    lifetime: { ttl: write.ttl ?? primary.ttl, stale: write.stale ?? primary.stale },
    codec: write.codec ?? primaryCodec,
    secondary: true,
  }
}

function validateBatch(batch: SwrWriteBatch<unknown>, primaryKey: string) {
  if (batch.ttl !== undefined) requirePositive(batch.ttl, 'batch ttl')
  if (batch.stale !== undefined) requireNonNegative(batch.stale, 'batch stale')
  const seenKeys = new Set([primaryKey])
  for (const { key, ttl, stale } of batch.secondary) {
    requireNonEmpty(key, 'key')
    if (seenKeys.has(key)) throw new SwrValidationError(`Duplicate cache write key: "${key}"`)
    seenKeys.add(key)
    if (ttl !== undefined) requirePositive(ttl, 'secondary ttl')
    if (stale !== undefined) requireNonNegative(stale, 'secondary stale')
  }
}
