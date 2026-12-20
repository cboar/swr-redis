import type { ClientInternals } from './client.ts'
import { DirectFetches } from './direct.ts'
import type { CommitPlan } from './entries.ts'
import { isAcceptable, isUsable, type Accept, type Envelope } from './envelope.ts'
import { isFatalError, SwrTimeoutError } from './errors.ts'
import { bindCacheEmitter, reportRedisFailure } from './events.ts'
import type { ResolvedEngineOptions } from './options.ts'
import { createStore, type KeyRequest, type OwnedLock, type UnresolvedRead } from './store.ts'
import {
  awaitWithin,
  pollDelayMs,
  sleep,
  startBoundedFetch,
  type BoundedFetchResult,
} from './timing.ts'
import type { SwrEntryTiming, SwrEvent, SwrGetOptions, SwrGetResult } from './types.ts'

// A stale result uses the caller's own read. A polled result can also be past freshness.
export type ResolveResult<T> =
  | { readonly kind: 'stale'; readonly envelope: Envelope<T> }
  | { readonly kind: 'polled'; readonly envelope: Envelope<T> }
  | { readonly kind: 'fetch'; readonly value: T; readonly timing?: SwrEntryTiming }
  | { readonly kind: 'direct'; readonly value: T }

export interface Loader<T> {
  // A loader can fetch a whole window even when it locks just one page.
  readonly directFetchKey?: string
  readonly fetchForCommit: (signal: AbortSignal) => Promise<CommitPlan<T>>
  readonly fetchDirect: (signal: AbortSignal) => Promise<T>
}

export interface GetOutcome<R> {
  readonly result: R
  readonly source: SwrGetResult<unknown>['source']
  readonly stale: boolean
}

type FetchTrigger = Extract<SwrEvent, { type: 'fetch' }>['trigger']
type Fetched<T> = Extract<ResolveResult<T>, { kind: 'fetch' }>

export function createEngine<T>(client: ClientInternals, options: ResolvedEngineOptions<T>) {
  const emit = bindCacheEmitter(client.emit, options.name)
  const store = createStore(client, options, emit)
  const directFetches = new DirectFetches<T>()

  async function recordGet<R>(key: string, run: () => Promise<GetOutcome<R>>) {
    const startedAt = Date.now()
    try {
      const { result, source, stale } = await run()
      emit?.({ type: 'get', key, durationMs: Date.now() - startedAt, ok: true, source, stale })
      return result
    } catch (err) {
      emit?.({ type: 'get', key, durationMs: Date.now() - startedAt, ok: false, err })
      throw err
    }
  }

  async function resolveRead(
    read: UnresolvedRead<T>,
    loader: Loader<T>,
  ): Promise<ResolveResult<T>> {
    switch (read.status) {
      case 'redis_error':
        return onRedisError(read.req, read.err, loader)
      case 'miss':
        return onColdMiss(read.req, loader)
      case 'stale':
        return onStaleHit(read.req, read.envelope, loader)
    }
  }

  async function refreshKey(
    key: string,
    loader: Loader<T>,
    call?: Omit<SwrGetOptions, 'staleWait'>,
  ) {
    const req = store.requestFor(key, call)
    const attempt = await store.takeover(req)
    if (attempt.status === 'redis_error') return onRedisError(req, attempt.err, loader, 'refresh')
    return refreshCold(req, attempt.lock, loader, 'refresh')
  }

  async function onColdMiss(req: KeyRequest, loader: Loader<T>) {
    const attempt = await store.acquire(req)
    if (attempt.status === 'redis_error') return onRedisError(req, attempt.err, loader)
    if (attempt.status !== 'acquired') return waitForEntry(req, undefined, loader)
    return refreshCold(req, attempt.lock, loader, 'miss')
  }

  async function onStaleHit(req: KeyRequest, stale: Envelope<T>, loader: Loader<T>) {
    const attempt = await store.acquire(req)
    const usable = isUsable(stale)

    switch (attempt.status) {
      case 'redis_error':
        return usable
          ? serveStaleAfterRedisError(req.key, stale, attempt.err)
          : onRedisError(req, attempt.err, loader)
      case 'cooldown':
        return usable ? staleResult(stale) : waitForEntry(req, undefined, loader)
      case 'busy':
        if (!usable) return waitForEntry(req, undefined, loader)
        return req.staleWaitMs === 0 ? staleResult(stale) : waitForEntry(req, stale, loader)
      case 'acquired':
        // The snapshot can expire while acquisition is in flight.
        return usable
          ? refreshStale(req, attempt.lock, stale, loader)
          : refreshCold(req, attempt.lock, loader, 'miss')
    }
  }

  async function waitForEntry(req: KeyRequest, stale: Envelope<T> | undefined, loader: Loader<T>) {
    const { fetchTimeoutMs, pollIntervalMs } = options
    const startedAt = Date.now()

    while (true) {
      // fetchTimeout is the waiting limit and caps staleWait. An expired snapshot waits as cold.
      const usable = isUsable(stale) ? stale : undefined
      const limitMs = usable ? Math.min(req.staleWaitMs, fetchTimeoutMs) : fetchTimeoutMs
      const elapsedMs = Date.now() - startedAt
      if (elapsedMs >= limitMs) {
        if (usable) return staleResult(usable)
        throw new SwrTimeoutError(req.key, elapsedMs, 'wait')
      }

      await sleep(pollDelayMs(pollIntervalMs, limitMs, elapsedMs), req.signal)
      const polled = await poll(req, isUsable(stale) ? 'fresh' : 'usable')

      switch (polled.status) {
        case 'hit':
          return { kind: 'polled', envelope: polled.envelope } as const
        case 'redis_error':
          return isUsable(stale)
            ? serveStaleAfterRedisError(req.key, stale, polled.err)
            : onRedisError(req, polled.err, loader)
        case 'unreadable':
          // An unreadable-entry observer can abort the waiting caller.
          req.signal?.throwIfAborted()
          if (isUsable(stale)) return staleResult(stale)
          throw polled.err
        case 'held':
        case 'retry':
          continue
        case 'cooldown':
        case 'free':
          // No refresh is coming. Only cold waiters keep polling through a cooldown.
          if (isUsable(stale)) return staleResult(stale)
          if (polled.status === 'cooldown') continue
      }

      const attempt = await store.acquire(req)
      if (attempt.status === 'redis_error') return onRedisError(req, attempt.err, loader)
      if (attempt.status === 'acquired') return refreshCold(req, attempt.lock, loader, 'miss')
    }
  }

  // Only the atomic header+lock read decides lock state. A miss in the follow-up GET retries.
  async function poll(req: KeyRequest, accept: Accept) {
    const state = await store.readLockState(req)
    if (state.status === 'redis_error' || !state.timing) return state
    if (!isAcceptable(state.timing, accept, Date.now())) return state
    // Cancellation can land between the lock-state read and the GET.
    req.signal?.throwIfAborted()
    const read = await store.readRedis(req, accept)
    switch (read.status) {
      case 'fresh':
      case 'stale':
        return { status: 'hit', envelope: read.envelope } as const
      case 'miss':
        return { status: 'retry' } as const
      default:
        return read
    }
  }

  async function refreshCold(
    req: KeyRequest,
    lock: OwnedLock<T>,
    loader: Loader<T>,
    trigger: Exclude<FetchTrigger, 'stale'>,
  ) {
    const done = runRefresh(req, lock, loader, trigger)
    client.track(done, req.waitUntil)
    const outcome = await awaitWithin(done, req.signal)
    if (outcome.status !== 'resolved') throw outcome.err
    return outcome.value
  }

  async function refreshStale(
    req: KeyRequest,
    lock: OwnedLock<T>,
    stale: Envelope<T>,
    loader: Loader<T>,
  ) {
    const done = runRefresh(req, lock, loader, 'stale')
    client.track(done, req.waitUntil)

    // Leaving via `signal` or `staleWait` detaches the caller. The refresh keeps running.
    // Serverless without a hook ignores staleWait, so the winner waits for its refresh.
    let outcome: BoundedFetchResult<Fetched<T>> | undefined
    if (req.canReturnStaleEarly) {
      // Return without awaiting so a microtask-fast refresh can't beat a 0 ms staleWait.
      if (req.staleWaitMs === 0) return staleResult(stale)
      outcome = await awaitWithin(done, req.signal, req.staleWaitMs)
      if (!outcome && isUsable(stale)) return staleResult(stale)
      // The snapshot expired while waiting, so keep waiting as a cold caller.
    }
    outcome ??= await awaitWithin(done, req.signal)
    if (outcome.status === 'resolved') return outcome.value
    // Judged when this caller resumes, since the snapshot may have expired during the fetch.
    const fallback =
      isUsable(stale) &&
      (outcome.status === 'timeout' || !isFatalError(outcome.err, options.isFatal))
    if (fallback) return staleResult(stale)
    throw outcome.err
  }

  // Never rejects. Settles after the commit or cooldown swap and the memory update.
  async function runRefresh(
    req: KeyRequest,
    lock: OwnedLock<T>,
    loader: Loader<T>,
    trigger: FetchTrigger,
  ): Promise<BoundedFetchResult<Fetched<T>>> {
    const stopRenewal = lock.startRenewal()
    // Validation and encoding must fail the fetch even if the caller has detached.
    const outcome = await startFetch(req.key, trigger, false, async (signal) =>
      store.prepareCommit(req, await loader.fetchForCommit(signal)),
    ).result
    const lost = stopRenewal()

    if (outcome.status !== 'resolved') {
      // Cools down after preparation errors too, so a deterministic bug can't hot-loop the source.
      if (!lost) await lock.cooldown()
      return outcome
    }
    const { value, writes } = outcome.value
    // A lost lock sends no write, so memory is left as it is.
    if (lost) return { status: 'resolved', value: fetched(value) }
    if (!writes) {
      lock.release()
      return { status: 'resolved', value: fetched(value) }
    }
    return { status: 'resolved', value: fetched(value, await lock.commit(writes)) }
  }

  async function onRedisError(
    req: KeyRequest,
    err: unknown,
    loader: Loader<T>,
    trigger: Exclude<FetchTrigger, 'stale'> = 'miss',
  ) {
    reportRedisFailure([{ key: req.key, err }], options.failureStrategy, emit)
    req.signal?.throwIfAborted()
    // A shared direct fetch may have started before this refresh was called.
    const directKey = trigger === 'refresh' ? undefined : (loader.directFetchKey ?? req.key)
    const outcome = await directFetches.run(directKey, req.signal, () =>
      startFetch(req.key, trigger, true, async (signal) => {
        const value = await loader.fetchDirect(signal)
        // A source that ignores the signal can resolve after abort. Skip the codec for that
        // discarded result.
        signal.throwIfAborted()
        return store.applyValueMode(value)
      }),
    )
    if (outcome.status !== 'resolved') throw outcome.err
    return { kind: 'direct', value: outcome.value } as const
  }

  function serveStaleAfterRedisError(key: string, stale: Envelope<T>, err: unknown) {
    emit?.({ type: 'error', reason: 'redis', key, err })
    return staleResult(stale)
  }

  // Reports one fetch event per source call when it settles, whether or not a caller is attached.
  function startFetch<R>(
    key: string,
    trigger: FetchTrigger,
    direct: boolean,
    run: (signal: AbortSignal) => Promise<R>,
  ) {
    const fetch = startBoundedFetch(key, options.fetchTimeoutMs, run)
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

  return { emit, store, recordGet, resolveRead, refreshKey }
}

function staleResult<T>(envelope: Envelope<T>) {
  return { kind: 'stale', envelope } as const
}

function fetched<T>(value: T, timing?: SwrEntryTiming): Fetched<T> {
  return timing ? { kind: 'fetch', value, timing } : { kind: 'fetch', value }
}
