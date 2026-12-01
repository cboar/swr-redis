import { createHash } from 'node:crypto'
import { SwrValidationError } from './errors.ts'
import {
  ACQUIRE_LOCK_SCRIPT,
  COMMIT_AND_RELEASE_SCRIPT,
  COOLDOWN_LOCK_SCRIPT,
  EXTEND_LOCK_SCRIPT,
  RELEASE_LOCK_SCRIPT,
  SET_AND_CLEAR_LOCK_SCRIPT,
  WAIT_SNAPSHOT_SCRIPT,
  type AcquireOutcome,
} from './lock.ts'

/** An ioredis 5/6 client, standalone or Sentinel. */
export interface SwrIoredisClient {
  readonly isCluster: boolean
  callBuffer(command: string, ...args: unknown[]): unknown
  getBuffer(key: string): Promise<Buffer | null>
  unlink(keys: string[]): Promise<number>
  defineCommand(name: string, definition: { lua: string; numberOfKeys?: number }): void
}

/** A connected node-redis 5/6 standalone client. */
export interface SwrNodeRedisClient {
  readonly callBuffer?: undefined
  // 36 is the RESP blob string type.
  sendCommand(
    args: readonly (string | Buffer)[],
    options?: { typeMapping?: { 36: BufferConstructor } },
  ): Promise<unknown>
}

type LuaFlag = '0' | '1'

interface SwrLockCommands {
  swrAcquireLock(lockKey: string, token: Buffer, lockTtlMs: number): Promise<AcquireOutcome>
  swrCooldownLock(lockKey: string, token: Buffer, cooldownMs: number): Promise<LuaFlag>
  swrExtendLock(lockKey: string, token: Buffer, lockTtlMs: number): Promise<LuaFlag>
  swrCommitAndRelease(
    numberOfKeys: number,
    args: readonly (string | Buffer | number)[],
  ): Promise<LuaFlag>
  swrReleaseLock(lockKey: string, token: Buffer): Promise<LuaFlag>
  swrSetAndClearLock(
    dataKey: string,
    lockKey: string,
    buffer: Buffer,
    ttlMs: number,
  ): Promise<LuaFlag>
  swrWaitSnapshotBuffer(
    dataKey: string,
    lockKey: string,
    lastHeaderByte: number,
  ): Promise<[Buffer, Buffer | null]>
}

export interface SwrRedis extends SwrLockCommands {
  getBuffer(key: string): Promise<Buffer | null>
  unlink(keys: string[]): Promise<number>
}

export function toSwrRedis(redis: SwrIoredisClient | SwrNodeRedisClient): SwrRedis {
  // ioredis also has a sendCommand, so check callBuffer first.
  if (typeof redis.callBuffer === 'function') {
    if (redis.isCluster) throw new SwrValidationError('redis: Redis Cluster is not supported')
    return registerLockCommands(redis)
  }
  return nodeRedisCommands(redis)
}

// defineCommand(name) also adds `${name}Buffer`, which replies with buffers.
type ScriptName = {
  [K in keyof SwrLockCommands]: K extends `${infer Name}Buffer` ? Name : K
}[keyof SwrLockCommands]

const LOCK_SCRIPTS = {
  swrAcquireLock: { numberOfKeys: 1, lua: ACQUIRE_LOCK_SCRIPT },
  swrCooldownLock: { numberOfKeys: 1, lua: COOLDOWN_LOCK_SCRIPT },
  swrExtendLock: { numberOfKeys: 1, lua: EXTEND_LOCK_SCRIPT },
  swrCommitAndRelease: { lua: COMMIT_AND_RELEASE_SCRIPT },
  swrReleaseLock: { numberOfKeys: 1, lua: RELEASE_LOCK_SCRIPT },
  swrSetAndClearLock: { numberOfKeys: 2, lua: SET_AND_CLEAR_LOCK_SCRIPT },
  swrWaitSnapshot: { numberOfKeys: 2, lua: WAIT_SNAPSHOT_SCRIPT },
} satisfies Record<ScriptName, Parameters<SwrIoredisClient['defineCommand']>[1]>

const registeredClients = new WeakSet<SwrIoredisClient>()

function registerLockCommands<R extends SwrIoredisClient>(redis: R) {
  if (!registeredClients.has(redis)) {
    for (const [name, definition] of Object.entries(LOCK_SCRIPTS)) {
      redis.defineCommand(name, definition)
    }
    registeredClients.add(redis)
  }
  return redis as R & SwrLockCommands
}

const BUFFER_REPLIES = { typeMapping: { 36: Buffer } }

interface Script {
  readonly lua: string
  readonly sha: string
}

function script(lua: string): Script {
  return { lua, sha: createHash('sha1').update(lua).digest('hex') }
}

const ACQUIRE = script(ACQUIRE_LOCK_SCRIPT)
const COOLDOWN = script(COOLDOWN_LOCK_SCRIPT)
const EXTEND = script(EXTEND_LOCK_SCRIPT)
const COMMIT = script(COMMIT_AND_RELEASE_SCRIPT)
const RELEASE = script(RELEASE_LOCK_SCRIPT)
const SET_AND_CLEAR = script(SET_AND_CLEAR_LOCK_SCRIPT)
const WAIT_SNAPSHOT = script(WAIT_SNAPSHOT_SCRIPT)

function nodeRedisCommands(redis: SwrNodeRedisClient): SwrRedis {
  // `command` starts with ['EVALSHA', sha]; a script flush or failover drops the script cache.
  async function run(script: Script, command: (string | Buffer)[]) {
    try {
      return await redis.sendCommand(command, BUFFER_REPLIES)
    } catch (err) {
      if (!(err instanceof Error && err.message.startsWith('NOSCRIPT'))) throw err
      return redis.sendCommand(['EVAL', script.lua, ...command.slice(2)], BUFFER_REPLIES)
    }
  }

  async function status<T extends string>(script: Script, command: (string | Buffer)[]) {
    return ((await run(script, command)) as Buffer).toString() as T
  }

  return {
    getBuffer: (key) => redis.sendCommand(['GET', key], BUFFER_REPLIES) as Promise<Buffer | null>,
    unlink: (keys) => redis.sendCommand(['UNLINK', ...keys]) as Promise<number>,
    swrAcquireLock: (lockKey, token, lockTtlMs) =>
      status(ACQUIRE, ['EVALSHA', ACQUIRE.sha, '1', lockKey, token, String(lockTtlMs)]),
    swrCooldownLock: (lockKey, token, cooldownMs) =>
      status(COOLDOWN, ['EVALSHA', COOLDOWN.sha, '1', lockKey, token, String(cooldownMs)]),
    swrExtendLock: (lockKey, token, lockTtlMs) =>
      status(EXTEND, ['EVALSHA', EXTEND.sha, '1', lockKey, token, String(lockTtlMs)]),
    swrCommitAndRelease: (numberOfKeys, args) => {
      const command: (string | Buffer)[] = ['EVALSHA', COMMIT.sha, String(numberOfKeys)]
      for (const arg of args) command.push(typeof arg === 'number' ? String(arg) : arg)
      return status(COMMIT, command)
    },
    swrReleaseLock: (lockKey, token) =>
      status(RELEASE, ['EVALSHA', RELEASE.sha, '1', lockKey, token]),
    swrSetAndClearLock: (dataKey, lockKey, buffer, ttlMs) =>
      status(SET_AND_CLEAR, [
        'EVALSHA',
        SET_AND_CLEAR.sha,
        '2',
        dataKey,
        lockKey,
        buffer,
        String(ttlMs),
      ]),
    swrWaitSnapshotBuffer: (dataKey, lockKey, lastHeaderByte) =>
      run(WAIT_SNAPSHOT, [
        'EVALSHA',
        WAIT_SNAPSHOT.sha,
        '2',
        dataKey,
        lockKey,
        String(lastHeaderByte),
      ]) as Promise<[Buffer, Buffer | null]>,
  }
}
