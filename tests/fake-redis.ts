import { createHash } from 'node:crypto'
import {
  ACQUIRE_LOCK_SCRIPT,
  COMMIT_AND_RELEASE_SCRIPT,
  COOLDOWN_LOCK_SCRIPT,
  COOLDOWN_MARKER,
  EXTEND_LOCK_SCRIPT,
  RELEASE_LOCK_SCRIPT,
  SET_AND_CLEAR_LOCK_SCRIPT,
  WAIT_SNAPSHOT_SCRIPT,
  type AcquireOutcome,
} from '../src/lock.ts'
import type { SwrNodeRedisClient, SwrRedis } from '../src/redis.ts'

// Captured before any test mocks Date.now with this fake's own clock (see useRedisClock).
const realNow = Date.now

// Lua compares strings byte for byte; lock tokens are raw bytes.
function toBuffer(value: unknown) {
  return Buffer.isBuffer(value) ? value : Buffer.from(String(value))
}

function holds(entry: KeyEntry | null, token: unknown) {
  return entry !== null && entry.value.equals(toBuffer(token))
}

type LuaFlag = '0' | '1'

interface KeyEntry {
  value: Buffer
  expiresAt: number | null
}

export class FakeRedis implements SwrRedis {
  private readonly store = new Map<string, KeyEntry>()
  private currentTime: number | null = null
  // Count public commands only; script-internal operations are not commands.
  public evalCallCount = 0
  public setCallCount = 0

  constructor(initialTime?: number) {
    if (initialTime !== undefined) this.currentTime = initialTime
  }

  public getTime(): number {
    return this.currentTime !== null ? this.currentTime : realNow()
  }

  public setTime(time: number): void {
    this.currentTime = time
  }

  public advanceTime(ms: number): void {
    if (this.currentTime === null) this.currentTime = realNow()
    this.currentTime += ms
  }

  public clear(): void {
    this.store.clear()
  }

  private cleanExpired(key: string): KeyEntry | null {
    const entry = this.store.get(key)
    if (!entry) return null

    if (entry.expiresAt !== null && this.getTime() >= entry.expiresAt) {
      this.store.delete(key)
      return null
    }

    return entry
  }

  async get(key: string): Promise<string | null> {
    const entry = this.cleanExpired(key)
    if (!entry) return null
    return entry.value.toString('utf-8')
  }

  async getBuffer(key: string): Promise<Buffer | null> {
    const entry = this.cleanExpired(key)
    if (!entry) return null
    return entry.value
  }

  private storeValue(key: string, value: string | Buffer | number, ...args: any[]): 'OK' | null {
    const buf = Buffer.isBuffer(value) ? value : Buffer.from(String(value))
    let expiresAt: number | null = null
    let nx = false

    for (let i = 0; i < args.length; i++) {
      const arg = String(args[i]).toUpperCase()
      if (arg === 'EX' && args[i + 1] !== undefined) {
        expiresAt = this.getTime() + Number(args[i + 1]) * 1000
        i++
      } else if (arg === 'PX' && args[i + 1] !== undefined) {
        expiresAt = this.getTime() + Number(args[i + 1])
        i++
      } else if (arg === 'NX') {
        nx = true
      }
    }

    if (nx && this.cleanExpired(key) !== null) {
      return null
    }

    this.store.set(key, { value: buf, expiresAt })
    return 'OK'
  }

  async set(key: string, value: string | Buffer, ...args: any[]): Promise<'OK' | null> {
    this.setCallCount++
    return this.storeValue(key, value, ...args)
  }

  private removeKeys(...keys: string[]): number {
    let count = 0
    for (const key of keys) {
      if (this.store.delete(key)) count++
    }
    return count
  }

  async unlink(...keys: (string | readonly string[])[]): Promise<number> {
    return this.removeKeys(...keys.flat())
  }

  async pttl(key: string): Promise<number> {
    const entry = this.cleanExpired(key)
    return !entry ? -2 : entry.expiresAt === null ? -1 : entry.expiresAt - this.getTime()
  }

  private expireKey(key: string, ms: number): number {
    const entry = this.cleanExpired(key)
    if (!entry) return 0
    entry.expiresAt = this.getTime() + Number(ms)
    return 1
  }

  async pexpire(key: string, ms: number): Promise<number> {
    return this.expireKey(key, ms)
  }

  async swrAcquireLock(lockKey: string, token: Buffer, lockTtlMs: number): Promise<AcquireOutcome> {
    this.evalCallCount++
    const owner = this.cleanExpired(lockKey)
    if (holds(owner, COOLDOWN_MARKER)) return 'cooldown'
    if (owner && !holds(owner, token)) return 'busy'
    this.storeValue(lockKey, token, 'PX', lockTtlMs)
    return 'acquired'
  }

  async swrCooldownLock(lockKey: string, token: Buffer, cooldownMs: number): Promise<LuaFlag> {
    this.evalCallCount++
    if (!holds(this.cleanExpired(lockKey), token)) return '0'
    this.storeValue(lockKey, COOLDOWN_MARKER, 'PX', cooldownMs)
    return '1'
  }

  async swrExtendLock(lockKey: string, token: Buffer, lockTtlMs: number): Promise<LuaFlag> {
    this.evalCallCount++
    const current = this.cleanExpired(lockKey)
    if (!current || !holds(current, token)) return '0'
    const currentPttl = current.expiresAt === null ? -1 : current.expiresAt - this.getTime()
    if (currentPttl >= lockTtlMs) return '1'
    return this.expireKey(lockKey, lockTtlMs) ? '1' : '0'
  }

  async swrCommitAndRelease(
    numberOfKeys: number,
    args: readonly (string | Buffer | number)[],
  ): Promise<LuaFlag> {
    this.evalCallCount++
    const keys = args.slice(0, numberOfKeys).map(String)
    const argv = args.slice(numberOfKeys)
    const lockKey = keys[0]!
    if (!holds(this.cleanExpired(lockKey), argv[0])) return '0'

    for (let i = 1; i < keys.length; i++) {
      const dataKey = keys[i]!
      const value = argv[i * 2 - 1]
      const ttlMs = argv[i * 2]
      if (value === undefined || ttlMs === undefined) {
        throw new Error("ERR wrong number of arguments for 'set' command")
      }
      this.storeValue(dataKey, value, 'PX', Number(ttlMs))
    }
    this.removeKeys(lockKey)
    return '1'
  }

  async swrSetAndClearLock(
    dataKey: string,
    lockKey: string,
    buffer: Buffer,
    ttlMs: number,
  ): Promise<LuaFlag> {
    this.evalCallCount++
    this.storeValue(dataKey, buffer, 'PX', ttlMs)
    this.removeKeys(lockKey)
    return '1'
  }

  async swrReleaseLock(lockKey: string, token: Buffer): Promise<LuaFlag> {
    this.evalCallCount++
    if (!holds(this.cleanExpired(lockKey), token)) return '0'
    this.removeKeys(lockKey)
    return '1'
  }

  async swrWaitSnapshotBuffer(
    dataKey: string,
    lockKey: string,
    lastHeaderByte: number,
  ): Promise<[Buffer, Buffer | null]> {
    this.evalCallCount++
    // GETRANGE replies with an empty string for a missing key and clamps the end.
    const data = this.cleanExpired(dataKey)
    const lock = this.cleanExpired(lockKey)
    const header = data ? Buffer.from(data.value.subarray(0, lastHeaderByte + 1)) : Buffer.alloc(0)
    return [header, lock ? lock.value : null]
  }
}

export function createFakeRedis(initialTime?: number): FakeRedis {
  return new FakeRedis(initialTime)
}

// For the packed-package consumers, which reach only the public API. The script methods already
// exist, so defineCommand has nothing to add.
export function createFakeIoredis(initialTime?: number) {
  return Object.assign(new FakeRedis(initialTime), {
    isCluster: false,
    callBuffer(): never {
      throw new Error('callBuffer is not supported by FakeRedis')
    },
    defineCommand() {},
  })
}

// For the packed-package consumers that pass a node-redis client. Scripts are found by SHA1 and
// reply NOSCRIPT until first sent with EVAL, as after a SCRIPT FLUSH.
export function createFakeNodeRedis(initialTime?: number) {
  const fake = new FakeRedis(initialTime)
  const scripts: Record<string, (args: any[], numberOfKeys: number) => Promise<unknown>> = {
    [ACQUIRE_LOCK_SCRIPT]: ([key, token, ms]) => fake.swrAcquireLock(key, token, Number(ms)),
    [COOLDOWN_LOCK_SCRIPT]: ([key, token, ms]) => fake.swrCooldownLock(key, token, Number(ms)),
    [EXTEND_LOCK_SCRIPT]: ([key, token, ms]) => fake.swrExtendLock(key, token, Number(ms)),
    [COMMIT_AND_RELEASE_SCRIPT]: (args, numberOfKeys) =>
      fake.swrCommitAndRelease(numberOfKeys, args),
    [RELEASE_LOCK_SCRIPT]: ([key, token]) => fake.swrReleaseLock(key, token),
    [SET_AND_CLEAR_LOCK_SCRIPT]: ([data, lock, value, ms]) =>
      fake.swrSetAndClearLock(data, lock, value, Number(ms)),
    [WAIT_SNAPSHOT_SCRIPT]: ([data, lock, last]) =>
      fake.swrWaitSnapshotBuffer(data, lock, Number(last)),
  }
  const loaded = new Map<string, string>()
  const client = {
    async sendCommand(args: readonly (string | Buffer)[], options?: { typeMapping?: object }) {
      const [command, target, numberOfKeys, ...rest] = args
      if (command === 'GET') return fake.getBuffer(String(target))
      if (command === 'UNLINK') return fake.unlink(args.slice(1).map(String))
      let lua: string | undefined
      if (command === 'EVAL') {
        lua = String(target)
        loaded.set(createHash('sha1').update(lua).digest('hex'), lua)
      } else if (command === 'EVALSHA') {
        lua = loaded.get(String(target))
        if (lua === undefined) throw new Error('NOSCRIPT No matching script. Please use EVAL.')
      }
      const run = lua === undefined ? undefined : scripts[lua]
      if (!run) throw new Error(`FakeNodeRedis does not support ${String(command)}`)
      const reply = await run(rest, Number(numberOfKeys))
      return typeof reply === 'string' && options?.typeMapping ? Buffer.from(reply) : reply
    },
  }
  return client satisfies SwrNodeRedisClient
}
