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

type NodeRedisArgs = readonly (string | Buffer)[]
// 36 is the RESP blob string type.
export type NodeRedisOptions = { typeMapping?: { 36: BufferConstructor } }

interface NodeRedisStandalone {
  readonly callBuffer?: undefined
  readonly getMasterNode?: undefined
  readonly getSlotMaster?: undefined
  sendCommand(args: NodeRedisArgs, options?: NodeRedisOptions): Promise<unknown>
}

interface NodeRedisSentinel {
  readonly callBuffer?: undefined
  readonly getSlotMaster?: undefined
  getMasterNode(): unknown
  sendCommand(
    isReadonly: boolean | undefined,
    args: NodeRedisArgs,
    options?: NodeRedisOptions,
  ): Promise<unknown>
}

/** A node-redis 6 client with `connect()` called, standalone or Sentinel (`createSentinel`). */
export type SwrNodeRedisClient = NodeRedisStandalone | NodeRedisSentinel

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
  if (typeof redis.getMasterNode === 'function') {
    // Scripts write and waiters need current lock state, so replicas must never serve.
    return nodeRedisCommands((args, options) => redis.sendCommand(false, args, options))
  }
  return nodeRedisCommands((args, options) => redis.sendCommand(args, options))
}

// defineCommand(name) also adds `${name}Buffer`, which replies with buffers.
type ScriptName = {
  [K in keyof SwrLockCommands]: K extends `${infer Name}Buffer` ? Name : K
}[keyof SwrLockCommands]

interface Script {
  readonly lua: string
  readonly sha: string
  readonly numberOfKeys?: number
}

function script(lua: string, numberOfKeys?: number): Script {
  return { lua, sha: createHash('sha1').update(lua).digest('hex'), numberOfKeys }
}

// ioredis defineCommand ignores sha; node-redis sends it with EVALSHA.
const LOCK_SCRIPTS = {
  swrAcquireLock: script(ACQUIRE_LOCK_SCRIPT, 1),
  swrCooldownLock: script(COOLDOWN_LOCK_SCRIPT, 1),
  swrExtendLock: script(EXTEND_LOCK_SCRIPT, 1),
  swrCommitAndRelease: script(COMMIT_AND_RELEASE_SCRIPT),
  swrReleaseLock: script(RELEASE_LOCK_SCRIPT, 1),
  swrSetAndClearLock: script(SET_AND_CLEAR_LOCK_SCRIPT, 2),
  swrWaitSnapshot: script(WAIT_SNAPSHOT_SCRIPT, 2),
} satisfies Record<ScriptName, Script>

const registeredClients = new WeakSet<SwrIoredisClient>()

function registerLockCommands(redis: SwrIoredisClient): SwrRedis {
  if (!registeredClients.has(redis)) {
    for (const [name, definition] of Object.entries(LOCK_SCRIPTS)) {
      redis.defineCommand(name, definition)
    }
    registeredClients.add(redis)
  }
  return redis as SwrIoredisClient & SwrLockCommands
}

const BUFFER_REPLIES = { typeMapping: { 36: Buffer } }

type Send = (args: NodeRedisArgs, options?: NodeRedisOptions) => Promise<unknown>

function nodeRedisCommands(send: Send): SwrRedis {
  // Scripts without a fixed numberOfKeys take the count as their first arg.
  async function run<T>(script: Script, args: (string | Buffer)[]) {
    if (script.numberOfKeys !== undefined) args.unshift(String(script.numberOfKeys))
    try {
      return (await send(['EVALSHA', script.sha, ...args], BUFFER_REPLIES)) as T
    } catch (err) {
      // A script flush or failover drops the script cache.
      if (!(err instanceof Error && err.message.startsWith('NOSCRIPT'))) throw err
      return (await send(['EVAL', script.lua, ...args], BUFFER_REPLIES)) as T
    }
  }

  async function status<T extends string>(script: Script, args: (string | Buffer)[]) {
    return (await run<Buffer>(script, args)).toString() as T
  }

  return {
    getBuffer: (key) => send(['GET', key], BUFFER_REPLIES) as Promise<Buffer | null>,
    unlink: (keys) => send(['UNLINK', ...keys]) as Promise<number>,
    swrAcquireLock: (lockKey, token, lockTtlMs) =>
      status(LOCK_SCRIPTS.swrAcquireLock, [lockKey, token, String(lockTtlMs)]),
    swrCooldownLock: (lockKey, token, cooldownMs) =>
      status(LOCK_SCRIPTS.swrCooldownLock, [lockKey, token, String(cooldownMs)]),
    swrExtendLock: (lockKey, token, lockTtlMs) =>
      status(LOCK_SCRIPTS.swrExtendLock, [lockKey, token, String(lockTtlMs)]),
    swrCommitAndRelease: (numberOfKeys, args) => {
      const scriptArgs: (string | Buffer)[] = [String(numberOfKeys)]
      for (const arg of args) scriptArgs.push(typeof arg === 'number' ? String(arg) : arg)
      return status(LOCK_SCRIPTS.swrCommitAndRelease, scriptArgs)
    },
    swrReleaseLock: (lockKey, token) => status(LOCK_SCRIPTS.swrReleaseLock, [lockKey, token]),
    swrSetAndClearLock: (dataKey, lockKey, buffer, ttlMs) =>
      status(LOCK_SCRIPTS.swrSetAndClearLock, [dataKey, lockKey, buffer, String(ttlMs)]),
    swrWaitSnapshotBuffer: (dataKey, lockKey, lastHeaderByte) =>
      run<[Buffer, Buffer | null]>(LOCK_SCRIPTS.swrWaitSnapshot, [
        dataKey,
        lockKey,
        String(lastHeaderByte),
      ]),
  }
}
