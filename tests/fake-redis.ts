import assert from 'node:assert/strict'
import { ENVELOPE_HEADER_SIZE } from '../src/envelope.ts'
import { COOLDOWN_MARKER, SCRIPTS, type AcquireOutcome, type Script } from '../src/lock.ts'
import type { RedisAdapter, SwrIoredisClient, SwrNodeRedisClient } from '../src/redis.ts'

// Captured before any test mocks Date.now with this fake's own clock (see useRedisClock).
const realNow = Date.now

// Lua compares strings byte for byte; lock tokens are raw bytes.
function toBuffer(value: unknown) {
  return Buffer.isBuffer(value) ? value : Buffer.from(String(value))
}

function holds(entry: KeyEntry | null, token: unknown) {
  return entry !== null && entry.value.equals(toBuffer(token))
}

// Redis Cluster hash slot: CRC16/XMODEM of the key, or of a non-empty `{tag}`, mod 16384.
function hashSlot(key: string) {
  const open = key.indexOf('{')
  const close = key.indexOf('}', open + 1)
  const hashed = open !== -1 && close > open + 1 ? key.slice(open + 1, close) : key
  let crc = 0
  for (const byte of Buffer.from(hashed)) {
    crc ^= byte << 8
    for (let bit = 0; bit < 8; bit++) crc = (crc & 0x8000 ? (crc << 1) ^ 0x1021 : crc << 1) & 0xffff
  }
  return crc % 16384
}

// Every command and script must run on Redis Cluster.
function requireOneSlot(...keys: string[]) {
  const slot = hashSlot(keys[0]!)
  if (keys.some((key) => hashSlot(key) !== slot)) {
    throw new Error("CROSSSLOT Keys in request don't hash to the same slot")
  }
}

// Redis rejects SET with a non-integer or non-positive EX/PX instead of expiring the key at once.
function expireArg(value: unknown) {
  const n = Number(value)
  if (!Number.isInteger(n)) throw new Error('ERR value is not an integer or out of range')
  if (n <= 0) throw new Error("ERR invalid expire time in 'set' command")
  return n
}

type LuaFlag = '0' | '1'

interface KeyEntry {
  value: Buffer
  expiresAt: number | null
}

export class FakeRedis {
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
    let expiresAt: number | null = null
    let nx = false

    for (let i = 0; i < args.length; i++) {
      const arg = String(args[i]).toUpperCase()
      if (arg === 'EX' && args[i + 1] !== undefined) {
        expiresAt = this.getTime() + expireArg(args[i + 1]) * 1000
        i++
      } else if (arg === 'PX' && args[i + 1] !== undefined) {
        expiresAt = this.getTime() + expireArg(args[i + 1])
        i++
      } else if (arg === 'NX') {
        nx = true
      }
    }

    if (nx && this.cleanExpired(key) !== null) {
      return null
    }

    this.store.set(key, { value: toBuffer(value), expiresAt })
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
    requireOneSlot(...keys.flat())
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
    dataKey: string,
    lockKey: string,
    token: Buffer,
    buffer: Buffer,
    ttlMs: number,
  ): Promise<LuaFlag> {
    this.evalCallCount++
    if (!holds(this.cleanExpired(lockKey), token)) return '0'
    this.storeValue(dataKey, buffer, 'PX', ttlMs)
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

  async swrWaitSnapshot(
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

  async swrRevokeAndReadHeader(dataKey: string, lockKey: string): Promise<Buffer> {
    this.evalCallCount++
    this.removeKeys(lockKey)
    return this.readHeader(dataKey)
  }

  async swrPatchHeader(dataKey: string, expected: Buffer, header: Buffer, ttlMs: number) {
    this.evalCallCount++
    const entry = this.cleanExpired(dataKey)
    if (!entry || !this.readHeader(dataKey).equals(expected)) return
    if (header.length === 0) {
      this.removeKeys(dataKey)
      return
    }
    // Builds a new Buffer, since readers may still hold the old one.
    entry.value = Buffer.concat([header, entry.value.subarray(header.length)])
    const now = this.getTime()
    if (entry.expiresAt !== null && entry.expiresAt - now > ttlMs) entry.expiresAt = now + ttlMs
  }

  private readHeader(dataKey: string) {
    const entry = this.cleanExpired(dataKey)
    return entry ? Buffer.from(entry.value.subarray(0, ENVELOPE_HEADER_SIZE)) : Buffer.alloc(0)
  }

  // The library's view of this fake. Script methods are looked up on every call because tests
  // patch them.
  adapter(): RedisAdapter {
    const scripts: Record<
      string,
      (keys: readonly string[], args: readonly any[]) => Promise<unknown>
    > = {
      [SCRIPTS.acquireLock.name]: ([key], [token, ms]) =>
        this.swrAcquireLock(key, token, Number(ms)),
      [SCRIPTS.cooldownLock.name]: ([key], [token, ms]) =>
        this.swrCooldownLock(key, token, Number(ms)),
      [SCRIPTS.extendLock.name]: ([key], [token, ms]) => this.swrExtendLock(key, token, Number(ms)),
      [SCRIPTS.commitAndRelease.name]: ([data, lock], [token, value, ms]) =>
        this.swrCommitAndRelease(data, lock, token, value, Number(ms)),
      [SCRIPTS.releaseLock.name]: ([key], [token]) => this.swrReleaseLock(key, token),
      [SCRIPTS.setAndClearLock.name]: ([data, lock], [value, ms]) =>
        this.swrSetAndClearLock(data, lock, value, Number(ms)),
      [SCRIPTS.waitSnapshot.name]: ([data, lock], [last]) =>
        this.swrWaitSnapshot(data, lock, Number(last)),
      [SCRIPTS.revokeAndReadHeader.name]: ([data, lock]) => this.swrRevokeAndReadHeader(data, lock),
      [SCRIPTS.patchHeader.name]: ([data], [expected, header, ms]) =>
        this.swrPatchHeader(data, expected, header, Number(ms)),
    }
    return {
      get: (key) => this.getBuffer(key),
      set: (key, value, ttlMs) => this.set(key, value, 'PX', ttlMs),
      unlink: (keys) => this.unlink(keys),
      run: async (script, keys, args) => {
        // On ioredis a wrong key count silently shifts KEYS into ARGV.
        assert.equal(keys.length, script.numberOfKeys, `${script.name} key count`)
        requireOneSlot(...keys)
        const reply = await scripts[script.name](keys, args)
        // Both real adapters reply to string scripts with Buffers.
        return typeof reply === 'string' ? Buffer.from(reply) : reply
      },
    }
  }
}

export function createFakeRedis(initialTime?: number): FakeRedis {
  return new FakeRedis(initialTime)
}

const scriptList = Object.values(SCRIPTS)

// For the packed-package consumers, which reach only the public API. defineCommand installs the
// `${name}Buffer` methods the ioredis adapter calls.
export function createFakeIoredis(initialTime?: number) {
  const fake = new FakeRedis(initialTime)
  const adapter = fake.adapter()
  return Object.assign(fake, {
    defineCommand(name: string, { numberOfKeys = 0 }: { numberOfKeys?: number }) {
      const script = scriptList.find((candidate) => candidate.name === name)!
      Object.assign(fake, {
        [`${name}Buffer`]: (...params: (string | Buffer)[]) => {
          const keys = params.slice(0, numberOfKeys).map(String) as [string, ...string[]]
          return adapter.run(script, keys, params.slice(numberOfKeys))
        },
      })
    },
  }) satisfies SwrIoredisClient
}

// For the packed-package consumers that pass a node-redis client. Scripts are found by SHA1 and
// reply NOSCRIPT until first sent with EVAL, as after a SCRIPT FLUSH.
export function createFakeNodeRedis(initialTime?: number) {
  const fake = new FakeRedis(initialTime)
  const adapter = fake.adapter()
  const loaded = new Map<string, Script>()
  const client = {
    async sendCommand(args: readonly (string | Buffer)[]) {
      const [command, target, numberOfKeys, ...rest] = args
      if (command === 'GET') return adapter.get(String(target))
      if (command === 'SET') return fake.set(String(target), args[2]!, ...args.slice(3))
      if (command === 'UNLINK') return fake.unlink(args.slice(1).map(String))
      let script: Script | undefined
      if (command === 'EVAL') {
        script = scriptList.find((candidate) => candidate.lua === target)
        if (script) loaded.set(script.sha, script)
      } else if (command === 'EVALSHA') {
        script = loaded.get(String(target))
        if (!script) throw new Error('NOSCRIPT No matching script. Please use EVAL.')
      }
      if (!script) throw new Error(`FakeNodeRedis does not support ${String(command)}`)
      const keys = rest.slice(0, Number(numberOfKeys)).map(String) as [string, ...string[]]
      return adapter.run(script, keys, rest.slice(Number(numberOfKeys)))
    },
  }
  return client satisfies SwrNodeRedisClient
}
