import assert from 'node:assert/strict'
import type { TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { SwrCacheImpl } from '../../src/cache.ts'
import { createClientInternals } from '../../src/client.ts'
import { createEventEmitter } from '../../src/events.ts'
import { createRedisKeys, requireNonEmpty, type RedisKeys } from '../../src/keys.ts'
import { COOLDOWN_MARKER, isCooldownMarker, SCRIPTS, type Script } from '../../src/lock.ts'
import { disabledMemory, LruMemory } from '../../src/memory.ts'
import { resolveClientOptions, type ResolvedClientOptions } from '../../src/options.ts'
import type { RedisPort } from '../../src/redis.ts'
import type {
  SwrCacheOptions,
  SwrClient,
  SwrClientOptions,
  SwrEntryTiming,
  SwrEvent,
  SwrFetchMeta,
  SwrGetResult,
} from '../../src/types.ts'
import { FakeRedis } from '../fake-redis.ts'
import { tick, useRedisClock } from './clock.ts'
import { decodeEnvelope, encodeEnvelope, testCodec } from './envelope.ts'
import { recordEvents } from './events.ts'

type SetupOptions = Omit<SwrClientOptions, 'redis' | 'codec' | 'onEvent'> &
  Partial<Pick<SwrClientOptions, 'codec'>> & { timers?: boolean }

/**
 * A client on FakeRedis at time 1000, with fault injection, another process's writes, a
 * controllable source and recorded events. Teardown releases parked work, drains the client and
 * checks that memory leaked no key versions.
 */
export function setup(t: TestContext, { timers = false, waitUntil, ...config }: SetupOptions = {}) {
  const fake = new FakeRedis(1000)
  useRedisClock(t, fake)
  if (timers) {
    t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] })
    // Removes poll jitter.
    t.mock.method(Math, 'random', () => 0)
  }
  const options = resolveClientOptions({ pollInterval: 0.001, codec: testCodec, ...config })
  const keys = createRedisKeys(options.prefix)
  const memory = options.memory && new LruMemory(options.memory)
  const recorder = recordEvents()
  const redis = faultyPort(fake.port(), keys)
  const internals = createClientInternals({
    redis: redis.port,
    keys,
    memory: memory || disabledMemory,
    options,
    emit: createEventEmitter(recorder.onEvent),
    waitUntil,
  })
  const swr: SwrClient = {
    cache<T, Context>(cacheOptions: SwrCacheOptions<T, Context>) {
      const impl = new SwrCacheImpl(internals, cacheOptions)
      return {
        get: impl.get.bind(impl),
        getWithMeta: impl.getWithMeta.bind(impl),
        set: impl.set.bind(impl),
        invalidate: impl.invalidate.bind(impl),
        key: impl.key.bind(impl),
      }
    },
    async invalidateKeys(keys) {
      for (const key of keys) requireNonEmpty(key, 'key')
      await internals.invalidate(keys, options.failureStrategy)
    },
    drain: () => internals.drain(),
  }
  const source = createSource()

  // Must not wait on timers: under mock timers nothing advances them after the test body.
  t.after(async () => {
    source.close()
    redis.close()
    // Lets untracked callers of a failed gate reach their cleanup before drain() looks.
    await setImmediate()
    await internals.drain()
    if (memory) assert.equal(memory.versionCount, 0, 'leaked memory key versions')
    assert.equal(source.extraCalls(), 0, 'source called more times than it has steps')
  })

  return {
    swr,
    redis: redis.controls,
    peer: createPeer(fake, keys, options),
    source: source.create,
    events: {
      labels: recorder.labels,
      errors: () => recorder.events.filter((event) => event.type === 'error'),
      of: <K extends SwrEvent['type']>(type: K) =>
        recorder.events.filter(
          (event): event is Extract<SwrEvent, { type: K }> => event.type === type,
        ),
      clear: () => {
        recorder.events.length = 0
      },
    },
    // Flushes first, so work started just before reaches its timers before time moves.
    async tick(ms: number) {
      await setImmediate()
      if (timers) return tick(t, fake, ms)
      fake.advanceTime(ms)
      await setImmediate()
    },
  }
}

/** True if `promise` is still pending once queued I/O callbacks and microtasks have run. */
export async function isPending(promise: Promise<unknown>) {
  const pending = Symbol('pending')
  const first = await Promise.race([
    promise.then(
      () => {},
      () => {},
    ),
    setImmediate(pending),
  ])
  return first === pending
}

/** A get result without its timing, for comparing value and source. */
export async function valueAndSource<T>(result: Promise<SwrGetResult<T>>) {
  const { value, source } = await result
  return { value, source }
}

type Command = 'get' | 'set' | 'unlink' | keyof typeof SCRIPTS

interface FaultOptions {
  /** Rejects with this error. Default: `new Error('redis down')`. */
  err?: Error
  /** Applies to the next matching call only. */
  once?: boolean
  /** Matches only commands on this user key's data or lock key. */
  key?: string
  /** Lets this many matching calls through first. */
  skip?: number
}

interface Rule {
  cmd: Command
  key?: string
  skip: number
  once: boolean
  apply: (execute: () => Promise<unknown>) => Promise<unknown>
}

const commandOf = (script: Script) =>
  (Object.keys(SCRIPTS) as (keyof typeof SCRIPTS)[]).find(
    (cmd) => SCRIPTS[cmd].name === script.name,
  )!

function faultyPort(inner: RedisPort, keys: RedisKeys) {
  const counts = new Map<Command, number>()
  let rules: Rule[] = []
  const gates = new Set<(err: Error) => void>()

  async function call<R>(cmd: Command, redisKeys: readonly string[], execute: () => Promise<R>) {
    counts.set(cmd, (counts.get(cmd) ?? 0) + 1)
    const touches = (key: string) =>
      redisKeys.includes(keys.data(key)) || redisKeys.includes(keys.lock(key))
    // A rule that is still skipping passes the call on to later rules.
    const rule = rules.find(
      (r) => r.cmd === cmd && (r.key === undefined || touches(r.key)) && r.skip-- <= 0,
    )
    if (!rule) return execute()
    if (rule.once) rules = rules.filter((r) => r !== rule)
    return rule.apply(execute) as Promise<R>
  }

  function addRule(
    cmd: Command,
    { key, skip = 0, once = false }: FaultOptions,
    apply: Rule['apply'],
  ) {
    rules.push({ cmd, key, skip, once, apply })
  }

  const port: RedisPort = {
    get: (key) => call('get', [key], () => inner.get(key)),
    set: (key, value, ttlMs) => call('set', [key], () => inner.set(key, value, ttlMs)),
    unlink: (redisKeys) => call('unlink', redisKeys, () => inner.unlink(redisKeys)),
    run: (script, redisKeys, args) =>
      call(commandOf(script), redisKeys, () => inner.run(script, redisKeys, args)),
  }

  const controls = {
    /** Rejects matching calls without running them, until `heal()`. */
    fail(cmd: Command, { err = new Error('redis down'), ...options }: FaultOptions = {}) {
      addRule(cmd, options, async () => {
        throw err
      })
    },
    /** Runs matching calls, then rejects as if the reply was lost. */
    loseReply(cmd: Command, { err = new Error('redis down'), ...options }: FaultOptions = {}) {
      addRule(cmd, options, async (execute) => {
        await execute()
        throw err
      })
    },
    /** Holds the next matching call before or after it runs, until the gate opens. */
    pause(
      cmd: Command,
      when: 'before' | 'after',
      options: Pick<FaultOptions, 'key' | 'skip'> = {},
    ) {
      const entered = Promise.withResolvers<void>()
      const gate = Promise.withResolvers<void>()
      // A gate failed at teardown may never have been entered.
      gate.promise.catch(() => {})
      gates.add(gate.reject)
      addRule(cmd, { ...options, once: true }, async (execute) => {
        if (when === 'before') {
          entered.resolve()
          await gate.promise
          return execute()
        }
        const reply = await execute()
        entered.resolve()
        await gate.promise
        return reply
      })
      return {
        entered: entered.promise,
        release: () => gate.resolve(),
        fail: (err = new Error('redis down')) => gate.reject(err),
      }
    },
    heal(cmd?: Command) {
      rules = cmd ? rules.filter((r) => r.cmd !== cmd) : []
    },
    calls: (cmd: Command) => counts.get(cmd) ?? 0,
  }

  return {
    port,
    controls,
    close() {
      controls.heal()
      for (const fail of gates) fail(new Error('test ended'))
    },
  }
}

const PEER_TOKEN = Buffer.from('peer-tok')

function createPeer(fake: FakeRedis, keys: RedisKeys, options: ResolvedClientOptions) {
  const entry = (value: unknown, timing: SwrEntryTiming) => ({
    buffer: encodeEnvelope({ value, ...timing }, options.codec, options.shared.compression),
    // An entry that is already expired still lives 1 ms, so readers see the stored deadline.
    ttlMs: Math.max(1, Math.ceil(timing.expiresAtMs - fake.getTime())),
  })
  const write = async (key: string, value: unknown, timing: SwrEntryTiming) => {
    const { buffer, ttlMs } = entry(value, timing)
    await fake.set(keys.data(key), buffer, 'PX', ttlMs)
  }
  const freshTiming = (timing?: Partial<SwrEntryTiming>) => {
    const now = fake.getTime()
    return { cachedAtMs: now, freshUntilMs: now + 1000, expiresAtMs: now + 5000, ...timing }
  }

  return {
    fresh: (key: string, value: unknown, timing?: Partial<SwrEntryTiming>) =>
      write(key, value, freshTiming(timing)),
    async stale(key: string, value: unknown, timing?: Partial<SwrEntryTiming>) {
      const now = fake.getTime()
      await write(key, value, {
        cachedAtMs: now - 2000,
        freshUntilMs: now - 1000,
        expiresAtMs: now + 5000,
        ...timing,
      })
    },
    async expired(key: string, value: unknown) {
      const now = fake.getTime()
      await write(key, value, {
        cachedAtMs: now - 6000,
        freshUntilMs: now - 5000,
        expiresAtMs: now,
      })
    },
    /** Commits as the owner of a lock taken with `holdLock`, like the real commit script. */
    async commit(key: string, value: unknown) {
      const { buffer, ttlMs } = entry(value, freshTiming())
      const committed = await fake.swrCommitAndRelease(
        keys.data(key),
        keys.lock(key),
        PEER_TOKEN,
        buffer,
        ttlMs,
      )
      assert.equal(committed, '1', 'peer.commit needs the lock from peer.holdLock')
    },
    async holdLock(key: string) {
      await fake.set(keys.lock(key), PEER_TOKEN, 'PX', 5000)
    },
    async invalidate(key: string) {
      await fake.unlink([keys.data(key), keys.lock(key)])
    },
    async releaseLock(key: string) {
      await fake.unlink(keys.lock(key))
    },
    async cooldown(key: string) {
      await fake.set(keys.lock(key), COOLDOWN_MARKER, 'PX', 1000)
    },
    async lockState(key: string) {
      const lock = await fake.getBuffer(keys.lock(key))
      return lock === null ? 'free' : isCooldownMarker(lock) ? 'cooldown' : 'held'
    },
    async read(key: string) {
      const buffer = await fake.getBuffer(keys.data(key))
      return buffer && decodeEnvelope(buffer, options.codec).value
    },
    async raw(key: string, bytes: Uint8Array) {
      await fake.set(keys.data(key), Buffer.from(bytes), 'PX', 5000)
    },
  }
}

const HOLD = Symbol('hold')

type Value<S extends unknown[]> = Exclude<S[number], Error | typeof HOLD>

function createSource() {
  // Rejecting a settled call is a no-op, so calls stay here once parked.
  const parked: ((err: Error) => void)[] = []
  let closed = false
  let extraCalls = 0

  /**
   * A fetch that runs `steps` in order: a value resolves, an Error rejects and `source.HOLD`
   * parks the call until the test settles it. Calls beyond the last step fail the test.
   */
  function create<S extends unknown[]>(...steps: S) {
    const held: PromiseWithResolvers<HeldCall>[] = []
    const slot = (i: number) => (held[i] ??= Promise.withResolvers())
    let parkedCount = 0
    let takenCount = 0

    const run = async (_context: unknown, { signal }: SwrFetchMeta<unknown>) => {
      // Calls after close come from callers that teardown failed, such as a direct fallback.
      if (closed) throw new Error('test ended')
      const index = fetch.calls++
      if (index >= steps.length) {
        extraCalls++
        throw new Error(`unexpected source call ${index + 1}`)
      }
      const step = steps[index]
      if (step instanceof Error) throw step
      if (step !== HOLD) return step
      const call = Promise.withResolvers()
      parked.push(call.reject)
      slot(parkedCount++).resolve({ signal, resolve: call.resolve, reject: call.reject })
      return call.promise
    }
    // Typed without parameters so the cache infers its context from `key` alone, and as any when
    // no step resolves, so the cache's type can come from elsewhere.
    type Fetch = () => Promise<[Value<S>] extends [never] ? any : Value<S>>
    const fetch = Object.assign(run as Fetch, {
      calls: 0,
      /** The next parked call, in the order calls parked. */
      held: () => slot(takenCount++).promise,
    })
    return fetch
  }

  return {
    create: Object.assign(create, { HOLD } as const),
    extraCalls: () => extraCalls,
    close() {
      closed = true
      for (const reject of parked) reject(new Error('test ended'))
    },
  }
}

interface HeldCall {
  signal: AbortSignal
  resolve(value: unknown): void
  reject(err: unknown): void
}
