// Randomized model check of the memory cache guarantee (DECISIONS.md "Memory cache consistency").
// Two processes share one FakeRedis. A seeded scheduler picks, one step at a time, which command
// executes, which reply is delivered, which fetch resolves, and when timers or the clock advance.
// Reproduce a failure with MEMORY_MODEL_SEED=<seed>.
import test, { type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { AsyncLocalStorage } from 'node:async_hooks'
import { SwrCacheImpl } from '../src/cache.ts'
import { createClientInternals, type ClientInternals } from '../src/client.ts'
import type { Envelope } from '../src/envelope.ts'
import { createEventEmitter } from '../src/events.ts'
import { createRedisKeys } from '../src/keys.ts'
import type { RedisAdapter } from '../src/redis.ts'
import { LruMemory, type PendingWrite, type ReadGuard } from '../src/memory.ts'
import { DEFAULTS, resolveClientOptions } from '../src/options.ts'
import { SwrWriteBatch } from '../src/wrappers.ts'
import { createFakeRedis } from './fake-redis.ts'
import { decodeEnvelope, encodeEnvelope, testCodec } from './helpers/envelope.ts'
import { eventLabel } from './helpers/events.ts'

// Stale handling: the winner detaches at once, waits up to staleWait, or refreshes inline. A
// waitUntil hook lets a serverless winner detach, so only the inline config runs without one.
const STALE_HANDLING = {
  detached: { runtime: 'server', staleWait: 0 },
  staleWait: { runtime: 'server', staleWait: 2 },
  inline: { runtime: 'serverless', staleWait: 0 },
} as const
type StaleHandling = keyof typeof STALE_HANDLING
const ORDERS = ['fifo', 'reordered'] as const
const FAULTS = ['lost-replies', 'resends-and-set-failures'] as const
const RUNS = Number(process.env.MEMORY_MODEL_RUNS ?? 200)
const OPS = 10
const MAX_STEPS = 20_000
const KEYS = ['k1', 'k2'] as const
const START_MS = 10_000

type Key = (typeof KEYS)[number]
type Order = (typeof ORDERS)[number]
type Faults = (typeof FAULTS)[number]
type Fault = 'none' | 'lost-before' | 'lost-after' | 'resend'
type Reply = { ok: true; value: unknown } | { ok: false; err: unknown }

interface OpContext {
  proc: Proc
  writes: Partial<Record<Key, number>>
}

interface Command {
  label: string
  name: string
  args: unknown[]
  run: () => Promise<unknown>
  ctx?: OpContext
  // Writes this command made in Redis; they count for its op once the reply is delivered.
  writes: Partial<Record<Key, number>>
  fault: Fault
  executions: number
  executed: boolean
  reply?: Reply
  resolve: (value: unknown) => void
  reject: (err: unknown) => void
}

interface Proc {
  name: string
  memory: LruMemory
  entries: Map<string, { envelope: Envelope<unknown> }>
  internals: ClientInternals
  queue: Command[]
  constraints: Record<Key, number>
}

interface Stats {
  memoryHits: number
  staleHits: number
  readPopulations: number
  writePopulations: number
  unconfirmedHits: number
}

const redisKeys = createRedisKeys(DEFAULTS.prefix)
const logicalKey = new Map<string, Key>(KEYS.map((k) => [redisKeys.data(k), k]))
const als = new AsyncLocalStorage<OpContext>()

function splitmix32(seed: number): () => number {
  let state = seed >>> 0
  return () => {
    state = (state + 0x9e3779b9) | 0
    let z = state
    z = Math.imul(z ^ (z >>> 16), 0x85ebca6b)
    z = Math.imul(z ^ (z >>> 13), 0xc2b2ae35)
    return ((z ^ (z >>> 16)) >>> 0) / 2 ** 32
  }
}

// Commands are named by adapter method, or by script name for `run`.
const LOSSY = ['get', 'swrWaitSnapshot', 'swrAcquireLock', 'unlink', 'swrCommitAndRelease', 'set']
const RESENT = ['swrAcquireLock', 'swrCommitAndRelease', 'swrSetAndClearLock', 'unlink', 'set']

function faultFor(faults: Faults, name: string, r: number): Fault {
  const writes = faults === 'resends-and-set-failures'
  if (LOSSY.includes(name) || (writes && name === 'swrSetAndClearLock')) {
    if (r < 0.06) return 'lost-before'
    if (r < 0.16) return 'lost-after'
  }
  return writes && RESENT.includes(name) && r >= 0.84 ? 'resend' : 'none'
}

async function runOnce(
  t: TestContext,
  seed: number,
  stale: StaleHandling,
  order: Order,
  faults: Faults,
  stats: Stats,
): Promise<string | undefined> {
  const rand = splitmix32(seed)
  const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rand() * xs.length)]!
  const fake = createFakeRedis(START_MS)
  const dateNow = t.mock.method(Date, 'now', () => fake.getTime())
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] })

  const log: string[] = []
  const seq: Record<Key, number> = { k1: 0, k2: 0 }
  // Per key: the sequence number of each value's latest Redis write, used to detect memory serving
  // a value older than a settled write.
  const seqOfValue: Record<Key, Map<unknown, number>> = { k1: new Map(), k2: new Map() }
  const recordWrite = (key: Key, value: unknown, cmd: Command | undefined) => {
    seq[key]++
    if (value !== null) seqOfValue[key].set(value, seq[key])
    if (cmd) cmd.writes[key] = seq[key]
    const by = cmd?.ctx ? ` by ${cmd.ctx.proc.name}` : ''
    log.push(`  write ${key}=${String(value)} @${seq[key]}${by}`)
  }

  // Sequence a write when Redis runs the command, even if nothing changes (e.g. unlinking a missing
  // key while memory still holds it); its op is credited only once the reply arrives.
  const recordExecution = (cmd: Command, result: unknown) => {
    if (cmd.name === 'swrSetAndClearLock') {
      const [dataKey, , buffer] = cmd.args as [string, string, Buffer]
      recordWrite(logicalKey.get(dataKey)!, decodeEnvelope(buffer).value, cmd)
    } else if (cmd.name === 'set') {
      const [dataKey, buffer] = cmd.args as [string, Buffer]
      recordWrite(logicalKey.get(dataKey)!, decodeEnvelope(buffer).value, cmd)
    } else if (cmd.name === 'unlink') {
      for (const k of cmd.args as string[]) {
        const key = logicalKey.get(k)
        if (key) recordWrite(key, null, cmd)
      }
    } else if (cmd.name === 'swrCommitAndRelease' && String(result) === '1') {
      const [dataKey, , , buffer] = cmd.args as [string, string, Buffer, Buffer]
      recordWrite(logicalKey.get(dataKey)!, decodeEnvelope(buffer).value, cmd)
    }
  }

  const running = new Set<Promise<unknown>>()
  const runningTrack = (promise: Promise<unknown>) => {
    const tracked = promise.then(
      () => {},
      () => {},
    )
    running.add(tracked)
    void tracked.then(() => running.delete(tracked))
  }
  const applyConstraints = (ctx: OpContext) => {
    for (const [key, at] of Object.entries(ctx.writes) as [Key, number][]) {
      ctx.proc.constraints[key] = Math.max(ctx.proc.constraints[key], at)
    }
  }

  let unique = 0
  const fetchGates: (() => void)[] = []
  const gate = () => new Promise<void>((resolve) => fetchGates.push(resolve))
  const failures: string[] = []

  // A finite maxTtl below ttl adds misses past the bound and getUnconfirmed after lost replies.
  const maxTtl = pick([Infinity, 0.3])
  const procs = ['A', 'B'].map((name) => {
    const queue: Command[] = []
    let commands = 0
    const enqueue = (cmdName: string, args: unknown[], run: () => Promise<unknown>) =>
      new Promise((resolve, reject) => {
        queue.push({
          label: `${name}.${cmdName}#${++commands}`,
          name: cmdName,
          args,
          run,
          ctx: als.getStore(),
          writes: {},
          fault: faultFor(faults, cmdName, rand()),
          executions: 0,
          executed: false,
          resolve,
          reject,
        })
      })
    const adapter = fake.adapter()
    const conn: RedisAdapter = {
      get: (key) => enqueue('get', [key], () => adapter.get(key)) as Promise<Buffer | null>,
      set: (key, value, ttlMs) =>
        enqueue('set', [key, value, ttlMs], () => adapter.set(key, value, ttlMs)),
      unlink: (keys) => enqueue('unlink', [...keys], () => adapter.unlink(keys)),
      run: (script, keys, args) =>
        enqueue(script.name, [...keys, ...args], () => adapter.run(script, keys, args)),
    }

    const memory = new LruMemory(10)
    const entries = (memory as any).entries as Proc['entries']
    const confirm = memory.confirm.bind(memory)
    memory.confirm = (guard: ReadGuard, envelope) => {
      const before = entries.get(guard.key)
      confirm(guard, envelope)
      if (entries.has(guard.key) && entries.get(guard.key) !== before) {
        stats.readPopulations++
      }
    }
    // Only readEntry's Redis-error branch calls it, and it serves whatever comes back.
    const getUnconfirmed = memory.getUnconfirmed.bind(memory)
    memory.getUnconfirmed = <T>(key: string) => {
      const kept = getUnconfirmed<T>(key)
      if (kept) stats.unconfirmedHits++
      return kept
    }
    const settle = memory.settle.bind(memory)
    memory.settle = (pending: PendingWrite, outcome) => {
      const before = entries.get(pending.key)
      settle(pending, outcome)
      if (entries.has(pending.key) && entries.get(pending.key) !== before) stats.writePopulations++
    }

    const proc = { name, memory, entries, queue, constraints: { k1: 0, k2: 0 } } as Proc
    proc.internals = createClientInternals({
      redis: conn,
      keys: redisKeys,
      memory,
      options: resolveClientOptions({
        ttl: 1,
        lockTtl: 1,
        // Long enough that the schedule's mock-timer ticks never time out a fetch or a waiter.
        fetchTimeout: 3600,
        pollInterval: 0.001,
        ...STALE_HANDLING[stale],
        codec: testCodec,
        memory: { maxTtl },
      }),
      emit: createEventEmitter((event) => {
        if (event.type === 'get' && event.ok && event.source === 'memory') stats.memoryHits++
        // A stale entry either reaches the caller or triggers its refresh.
        if (
          (event.type === 'get' && event.ok && event.stale) ||
          (event.type === 'fetch' && event.trigger === 'stale')
        )
          stats.staleHits++
        log.push(`  ${name} event ${eventLabel(event)}`)
      }),
      // Background refresh writes count once the background promise settles.
      waitUntil:
        stale === 'inline'
          ? undefined
          : (promise) => {
              const ctx = als.getStore()
              runningTrack(
                promise.then(
                  () => ctx && applyConstraints(ctx),
                  (err: unknown) =>
                    failures.push(`${name} background refresh rejected: ${String(err)}`),
                ),
              )
            },
    })
    const fetchValue = async (label: string) => {
      await gate()
      return `${label}#${++unique}`
    }
    return Object.assign(proc, {
      shared: new SwrCacheImpl<string, string>(proc.internals, {
        key: (k) => k,
        fetch: (k) => fetchValue(`${name}-${k}-f`),
      }),
      optOut: new SwrCacheImpl<string, string>(proc.internals, {
        key: (k) => k,
        memory: false,
        fetch: (k) => fetchValue(`${name}-${k}-of`),
      }),
      batch: new SwrCacheImpl<string>(proc.internals, {
        key: () => 'k1',
        fetch: async () => {
          await gate()
          const n = ++unique
          return new SwrWriteBatch({
            primary: `${name}-k1-b#${n}`,
            secondary: [{ key: 'k2', value: `${name}-k2-b#${n}` }],
          })
        },
      }),
    })
  })

  for (const key of KEYS) {
    const r = rand()
    if (r < 0.5) {
      const value = `seed-${key}`
      const cachedAtMs = START_MS - (r < 0.35 ? 1500 : 200)
      const envelope = {
        value,
        cachedAtMs,
        freshUntilMs: cachedAtMs + 1000,
        expiresAtMs: cachedAtMs + 5000,
      }
      await fake.set(redisKeys.data(key), encodeEnvelope(envelope), 'EX', 5)
      recordWrite(key, value, undefined)
    }
    if (rand() < 0.25) {
      await fake.set(redisKeys.lock(key), 'external', 'PX', 600 + Math.floor(rand() * 1000))
    }
  }

  const kinds = [
    'get',
    'get',
    'get',
    'getNoMem',
    'getOptOut',
    'set',
    'setOptOut',
    'invalidate',
    'invalidateKeys',
    'batch',
  ] as const
  // Ops start together, or spread out so that later reads follow completed writes.
  const spread = pick([1, 0.3, 0.05])
  const trace: string[] = []
  const pendingOps = Array.from({ length: OPS }, () => {
    const proc = pick(procs)
    const key = pick(KEYS)
    const kind = pick(kinds)
    return () => {
      const label = `${proc.name}.${kind}(${key})`
      trace.push(label)
      log.push(`START ${label}`)
      const ctx: OpContext = { proc, writes: {} }
      const promise = als.run(ctx, (): Promise<unknown> => {
        switch (kind) {
          case 'get':
            return proc.shared.get(key)
          case 'getNoMem':
            return proc.shared.get(key, { memory: false })
          case 'getOptOut':
            return proc.optOut.get(key)
          case 'set':
            return proc.shared.set(key, `${proc.name}-${key}-s#${++unique}`)
          case 'setOptOut':
            return proc.optOut.set(key, `${proc.name}-${key}-os#${++unique}`)
          case 'invalidate':
            return proc.shared.invalidate(key)
          case 'invalidateKeys':
            return proc.internals.invalidate(rand() < 0.5 ? [key] : ['k1', 'k2'], 'availability')
          case 'batch':
            return proc.batch.get()
        }
      })
      runningTrack(
        promise.then(
          () => {
            log.push(`DONE ${label} writes=${JSON.stringify(ctx.writes)}`)
            applyConstraints(ctx)
          },
          (err: unknown) => failures.push(`${label} rejected: ${String(err)}`),
        ),
      )
    }
  })

  const check = (): string | undefined => {
    if (failures.length) return failures[0]
    const now = fake.getTime()
    for (const proc of procs) {
      for (const key of KEYS) {
        const entry = proc.entries.get(key)?.envelope
        if (!entry) continue
        const at = seqOfValue[key].get(entry.value)
        if (at === undefined) return `${proc.name} memory[${key}]=${entry.value} was never in Redis`
        if (now < entry.timing.freshUntilMs && at < proc.constraints[key]) {
          return `${proc.name} memory[${key}]=${entry.value} (@${at}) is older than its completed write @${proc.constraints[key]}`
        }
      }
    }
  }

  const execute = (cmd: Command) => {
    cmd.executed = true
    if (cmd.fault === 'lost-before') {
      log.push(`exec ${cmd.label} (lost before execution)`)
      cmd.reply = { ok: false, err: new Error('reply lost before execution') }
      return
    }
    cmd.executions++
    log.push(`exec ${cmd.label}${cmd.fault === 'none' ? '' : ` (${cmd.fault})`}`)
    void cmd.run().then(
      (value) => {
        recordExecution(cmd, value)
        // The reply is lost and the command is resent; the caller sees the second reply.
        if (cmd.fault === 'resend' && cmd.executions === 1) cmd.executed = false
        else if (cmd.fault === 'lost-after') cmd.reply = { ok: false, err: new Error('reply lost') }
        else cmd.reply = { ok: true, value }
      },
      (err: unknown) => (cmd.reply = { ok: false, err }),
    )
  }

  const describe = (problem: string) =>
    `${problem}\n  seed=${seed} spread=${spread} maxTtl=${maxTtl} stale=${stale} order=${order} faults=${faults}\n  ops: ${trace.join(', ')}\n  trace:\n    ${log.slice(-300).join('\n    ')}`

  try {
    for (let step = 0; ; step++) {
      await new Promise((resolve) => setImmediate(resolve))
      const violation = check()
      if (violation) return describe(violation)

      const done =
        pendingOps.length === 0 &&
        running.size === 0 &&
        fetchGates.length === 0 &&
        procs.every((p) => p.queue.length === 0)
      if (done) break
      if (step >= MAX_STEPS) return describe('schedule did not finish')

      const actions: (() => void)[] = []
      if (pendingOps.length && (running.size === 0 || rand() < spread)) {
        actions.push(() => pendingOps.shift()!())
      }
      for (const { queue } of procs) {
        const unexecuted = queue.filter((c) => !c.executed)
        const next =
          order === 'reordered' ? unexecuted[Math.floor(rand() * unexecuted.length)] : unexecuted[0]
        if (next) actions.push(() => execute(next))
        const ready =
          order === 'reordered'
            ? queue.filter((c) => c.reply)
            : queue.slice(0, 1).filter((c) => c.reply)
        const reply = ready[Math.floor(rand() * ready.length)]
        if (reply) {
          actions.push(() => {
            queue.splice(queue.indexOf(reply), 1)
            if (reply.ctx) Object.assign(reply.ctx.writes, reply.writes)
            log.push(
              `reply ${reply.label} -> ${reply.reply!.ok ? JSON.stringify(reply.reply!.value)?.slice(0, 24) : 'ERR'}`,
            )
            if (reply.reply!.ok) reply.resolve(reply.reply!.value)
            else reply.reject(reply.reply!.err)
          })
        }
      }
      if (fetchGates.length) {
        actions.push(() => {
          log.push('fetch resolves')
          fetchGates.splice(Math.floor(rand() * fetchGates.length), 1)[0]!()
        })
      }
      if (running.size) actions.push(() => t.mock.timers.tick(rand() < 0.8 ? 1 : 500))
      if (rand() < 0.03) {
        actions.push(() => {
          log.push('clock +400ms')
          fake.advanceTime(400)
        })
      }
      pick(actions)()
    }

    for (const proc of procs) {
      await proc.internals.drain()
      if (proc.memory.versionCount !== 0) {
        return describe(`${proc.name} leaked ${proc.memory.versionCount} key versions`)
      }
    }
  } finally {
    t.mock.timers.reset()
    dateNow.mock.restore()
  }
}

const only = process.env.MEMORY_MODEL_SEED ? Number(process.env.MEMORY_MODEL_SEED) : undefined

let configIndex = 0
for (const faults of FAULTS) {
  for (const order of ORDERS) {
    for (const stale of Object.keys(STALE_HANDLING) as StaleHandling[]) {
      const firstSeed = ++configIndex * 1000
      test(`memory model with ${stale} refresh, ${order}, ${faults}`, async (t) => {
        const stats: Stats = {
          memoryHits: 0,
          staleHits: 0,
          readPopulations: 0,
          writePopulations: 0,
          unconfirmedHits: 0,
        }
        for (let seed = firstSeed; seed < firstSeed + RUNS; seed++) {
          if (only !== undefined && seed !== only) continue
          const failure = await runOnce(t, seed, stale, order, faults, stats)
          if (failure) assert.fail(failure)
        }
        if (only !== undefined) return
        for (const [name, count] of Object.entries(stats)) {
          assert.ok(count > 0, `no ${name} across ${RUNS} runs: ${JSON.stringify(stats)}`)
        }
      })
    }
  }
}
