import { createHash, randomBytes } from 'node:crypto'
import { ENVELOPE_HEADER_SIZE, staleHeader } from './envelope.ts'
import type { RedisAdapter } from './redis.ts'

// Held in the lock key after a failed fetch. Owner tokens are 8 bytes, so it can't collide.
export const COOLDOWN_MARKER = 'CD'
const COOLDOWN_MARKER_BUFFER = Buffer.from(COOLDOWN_MARKER)

export type AcquireOutcome = 'acquired' | 'busy' | 'cooldown'

const ACQUIRE_LOCK_SCRIPT = `
local owner = redis.call("GET", KEYS[1])
if owner == "${COOLDOWN_MARKER}" then
  return "cooldown"
end
if owner and owner ~= ARGV[1] then
  return "busy"
end
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
return "acquired"
`

const EXTEND_LOCK_SCRIPT = `
if redis.call("GET", KEYS[1]) ~= ARGV[1] then
  return "0"
end
local ttl = tonumber(ARGV[2])
if redis.call("PTTL", KEYS[1]) >= ttl then
  return "1"
end
return tostring(redis.call("PEXPIRE", KEYS[1], ttl))
`

const COOLDOWN_LOCK_SCRIPT = `
if redis.call("GET", KEYS[1]) ~= ARGV[1] then
  return "0"
end
redis.call("SET", KEYS[1], "${COOLDOWN_MARKER}", "PX", ARGV[2])
return "1"
`

const COMMIT_AND_RELEASE_SCRIPT = `
if redis.call("GET", KEYS[2]) ~= ARGV[1] then
  return "0"
end
redis.call("SET", KEYS[1], ARGV[2], "PX", ARGV[3])
redis.call("UNLINK", KEYS[2])
return "1"
`

const RELEASE_LOCK_SCRIPT = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return tostring(redis.call("UNLINK", KEYS[1]))
end
return "0"
`

const SET_AND_CLEAR_LOCK_SCRIPT = `
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
redis.call("UNLINK", KEYS[2])
return "1"
`

// Waiters read only the entry's header with the lock, so polls never download the value.
const WAIT_SNAPSHOT_SCRIPT = `
return { redis.call("GETRANGE", KEYS[1], 0, ARGV[1]), redis.call("GET", KEYS[2]) }
`

const REVOKE_AND_READ_HEADER_SCRIPT = `
redis.call("UNLINK", KEYS[2])
return redis.call("GETRANGE", KEYS[1], 0, ${ENVELOPE_HEADER_SIZE - 1})
`

// Replaces the header if the stored one still equals ARGV[1]. An empty ARGV[2] removes the entry
// instead. SETRANGE keeps the key's TTL, and PEXPIRE only ever shortens it.
const PATCH_HEADER_SCRIPT = `
if redis.call("GETRANGE", KEYS[1], 0, ${ENVELOPE_HEADER_SIZE - 1}) ~= ARGV[1] then
  return
end
if ARGV[2] == "" then
  redis.call("UNLINK", KEYS[1])
  return
end
redis.call("SETRANGE", KEYS[1], 0, ARGV[2])
local ttl = tonumber(ARGV[3])
if redis.call("PTTL", KEYS[1]) > ttl then
  redis.call("PEXPIRE", KEYS[1], ttl)
end
`

// `name` becomes an ioredis method on the caller's client, hence the prefix.
function defineScript(name: string, numberOfKeys: number, lua: string) {
  return {
    name: `swr${name}`,
    numberOfKeys,
    lua,
    sha: createHash('sha1').update(lua).digest('hex'),
  }
}

// Yes/no scripts return "1" or "0" strings: ioredis `stringNumbers` would turn integer replies
// into strings, while string replies arrive as Buffers from both adapters.
export const SCRIPTS = {
  acquireLock: defineScript('AcquireLock', 1, ACQUIRE_LOCK_SCRIPT),
  extendLock: defineScript('ExtendLock', 1, EXTEND_LOCK_SCRIPT),
  cooldownLock: defineScript('CooldownLock', 1, COOLDOWN_LOCK_SCRIPT),
  commitAndRelease: defineScript('CommitAndRelease', 2, COMMIT_AND_RELEASE_SCRIPT),
  releaseLock: defineScript('ReleaseLock', 1, RELEASE_LOCK_SCRIPT),
  setAndClearLock: defineScript('SetAndClearLock', 2, SET_AND_CLEAR_LOCK_SCRIPT),
  waitSnapshot: defineScript('WaitSnapshot', 2, WAIT_SNAPSHOT_SCRIPT),
  revokeAndReadHeader: defineScript('RevokeAndReadHeader', 2, REVOKE_AND_READ_HEADER_SCRIPT),
  patchHeader: defineScript('PatchHeader', 1, PATCH_HEADER_SCRIPT),
}

export type Script = (typeof SCRIPTS)[keyof typeof SCRIPTS]

const isYes = (reply: unknown) => String(reply) === '1'

export async function setAndClearLock(
  redis: RedisAdapter,
  lockKey: string,
  { dataKey, buffer, ttlMs }: RedisWriteEntry,
) {
  await redis.run(SCRIPTS.setAndClearLock, [dataKey, lockKey], [buffer, String(ttlMs)])
}

export async function waitSnapshot(
  redis: RedisAdapter,
  dataKey: string,
  lockKey: string,
  lastHeaderByte: number,
) {
  const reply = await redis.run(SCRIPTS.waitSnapshot, [dataKey, lockKey], [String(lastHeaderByte)])
  return reply as [header: Buffer, lock: Buffer | null]
}

// After the lock is revoked, only set() or a fetch that started later can write the entry. If the
// header changed before the patch, the entry is newer than this call and is left alone.
export async function markStale(redis: RedisAdapter, dataKey: string, lockKey: string) {
  const stored = (await redis.run(SCRIPTS.revokeAndReadHeader, [dataKey, lockKey], [])) as Buffer
  // A missing key reads as an empty header and only needs the revocation.
  const next = stored.length > 0 && staleHeader(stored, Date.now())
  if (!next) return
  await redis.run(SCRIPTS.patchHeader, [dataKey], [stored, next.header, String(next.ttlMs)])
}

export function isCooldownMarker(value: Buffer) {
  return value.equals(COOLDOWN_MARKER_BUFFER)
}

export interface RedisWriteEntry {
  readonly dataKey: string
  readonly buffer: Buffer
  readonly ttlMs: number
}

export class RedisLock {
  readonly key: string
  readonly token = randomBytes(8)
  private readonly redis: RedisAdapter

  constructor(redis: RedisAdapter, key: string) {
    this.redis = redis
    this.key = key
  }

  async acquire(ttlMs: number) {
    return String(await this.runAsOwner(SCRIPTS.acquireLock, String(ttlMs))) as AcquireOutcome
  }

  // Replaces any owner or cooldown marker. Every script checks the token, so the displaced owner
  // can't commit, extend, cool down or release this lock.
  async takeover(ttlMs: number) {
    await this.redis.set(this.key, this.token, ttlMs)
    return 'acquired' as const
  }

  async extend(ttlMs: number) {
    return isYes(await this.runAsOwner(SCRIPTS.extendLock, String(ttlMs)))
  }

  // Renews the full lockTtlMs until stop(). Renewal errors retry on the next tick.
  startRenewal(
    lockTtlMs: number,
    callbacks: { onRenewError(err: unknown): void; onLockLost(): void },
  ) {
    let state: 'active' | 'stopped' | 'lost' = 'active'
    let renewing = false
    const timer = setInterval(
      () => {
        if (renewing) return
        renewing = true
        void this.extend(lockTtlMs).then(
          (extended) => {
            renewing = false
            // A reply after stop() may follow this fetch's own commit or cooldown swap.
            if (extended || state !== 'active') return
            state = 'lost'
            clearInterval(timer)
            callbacks.onLockLost()
          },
          (err: unknown) => {
            renewing = false
            if (state === 'active') callbacks.onRenewError(err)
          },
        )
      },
      // At 40%, a promptly failed renewal can retry with about 20% of the lock TTL left.
      Math.max(1, Math.floor(lockTtlMs * 0.4)),
    )
    timer.unref()

    return {
      // True once a renewal sees the lock gone while the fetch is still active.
      get lost() {
        return state === 'lost'
      },
      stop() {
        if (state === 'active') state = 'stopped'
        clearInterval(timer)
      },
    }
  }

  // Swaps this owner's token for the cooldown marker. Returns false if the lock is gone.
  async cooldown(cooldownMs: number) {
    return isYes(await this.runAsOwner(SCRIPTS.cooldownLock, String(cooldownMs)))
  }

  async commit({ dataKey, buffer, ttlMs }: RedisWriteEntry) {
    const args = [this.token, buffer, String(ttlMs)]
    return isYes(await this.redis.run(SCRIPTS.commitAndRelease, [dataKey, this.key], args))
  }

  async release() {
    await this.runAsOwner(SCRIPTS.releaseLock)
  }

  private runAsOwner(script: Script, ...args: string[]) {
    return this.redis.run(script, [this.key], [this.token, ...args])
  }
}
