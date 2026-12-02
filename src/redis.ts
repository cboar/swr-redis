import { createHash } from 'node:crypto'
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

/** An ioredis 5/6 client: standalone, Sentinel, or Cluster. */
export interface SwrIoredisClient {
  callBuffer(command: string, ...args: unknown[]): unknown
  getBuffer(key: string): Promise<Buffer | null>
  set(key: string, value: Buffer, mode: 'PX', ttlMs: number): Promise<unknown>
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

interface NodeRedisCluster {
  readonly callBuffer?: undefined
  readonly getMasterNode?: undefined
  getSlotMaster(slot: number): unknown
  sendCommand(
    firstKey: string | Buffer | undefined,
    isReadonly: boolean | undefined,
    args: NodeRedisArgs,
    options?: NodeRedisOptions,
  ): Promise<unknown>
}

/**
 * A node-redis 6 client with `connect()` called: standalone, Sentinel (`createSentinel`), or
 * Cluster (`createCluster`).
 */
export type SwrNodeRedisClient = NodeRedisStandalone | NodeRedisSentinel | NodeRedisCluster

type LuaFlag = '0' | '1'

interface SwrLockCommands {
  swrAcquireLock(lockKey: string, token: Buffer, lockTtlMs: number): Promise<AcquireOutcome>
  swrCooldownLock(lockKey: string, token: Buffer, cooldownMs: number): Promise<LuaFlag>
  swrExtendLock(lockKey: string, token: Buffer, lockTtlMs: number): Promise<LuaFlag>
  swrCommitAndRelease(
    dataKey: string,
    lockKey: string,
    token: Buffer,
    buffer: Buffer,
    ttlMs: number,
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
  set(key: string, value: Buffer, mode: 'PX', ttlMs: number): Promise<unknown>
  unlink(keys: [string, ...string[]]): Promise<number>
}

export function toSwrRedis(redis: SwrIoredisClient | SwrNodeRedisClient): SwrRedis {
  // ioredis also has a sendCommand, so check callBuffer first.
  if (typeof redis.callBuffer === 'function') return registerLockCommands(redis)
  // Route every command to a primary so reads and lock checks never see replica lag.
  if (typeof redis.getMasterNode === 'function') {
    return nodeRedisCommands((_key, args, options) => redis.sendCommand(false, args, options))
  }
  if (typeof redis.getSlotMaster === 'function') {
    return nodeRedisCommands((key, args, options) => redis.sendCommand(key, false, args, options))
  }
  return nodeRedisCommands((_key, args, options) => redis.sendCommand(args, options))
}

// defineCommand(name) also adds `${name}Buffer`, which replies with buffers.
type ScriptName = {
  [K in keyof SwrLockCommands]: K extends `${infer Name}Buffer` ? Name : K
}[keyof SwrLockCommands]

interface Script {
  readonly lua: string
  readonly sha: string
  readonly numberOfKeys: number
}

function script(lua: string, numberOfKeys: number): Script {
  return { lua, sha: createHash('sha1').update(lua).digest('hex'), numberOfKeys }
}

// ioredis defineCommand ignores sha; node-redis sends it with EVALSHA.
const LOCK_SCRIPTS = {
  swrAcquireLock: script(ACQUIRE_LOCK_SCRIPT, 1),
  swrCooldownLock: script(COOLDOWN_LOCK_SCRIPT, 1),
  swrExtendLock: script(EXTEND_LOCK_SCRIPT, 1),
  swrCommitAndRelease: script(COMMIT_AND_RELEASE_SCRIPT, 2),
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

// Script arguments list KEYS first.
type ScriptArgs = readonly [key: string, ...rest: (string | Buffer)[]]

// Cluster routes by `key`. Standalone and Sentinel ignore it.
type Send = (key: string, args: NodeRedisArgs, options?: NodeRedisOptions) => Promise<unknown>

function nodeRedisCommands(send: Send): SwrRedis {
  async function run<T>({ lua, sha, numberOfKeys }: Script, args: ScriptArgs) {
    const scriptArgs = [String(numberOfKeys), ...args]
    try {
      return (await send(args[0], ['EVALSHA', sha, ...scriptArgs], BUFFER_REPLIES)) as T
    } catch (err) {
      // A script flush or failover drops the script cache.
      if (!(err instanceof Error && err.message.startsWith('NOSCRIPT'))) throw err
      return (await send(args[0], ['EVAL', lua, ...scriptArgs], BUFFER_REPLIES)) as T
    }
  }

  async function status<T extends string>(script: Script, args: ScriptArgs) {
    return (await run<Buffer>(script, args)).toString() as T
  }

  return {
    getBuffer: (key) => send(key, ['GET', key], BUFFER_REPLIES) as Promise<Buffer | null>,
    set: (key, value, mode, ttlMs) => send(key, ['SET', key, value, mode, String(ttlMs)]),
    unlink: (keys) => send(keys[0], ['UNLINK', ...keys]) as Promise<number>,
    swrAcquireLock: (lockKey, token, lockTtlMs) =>
      status(LOCK_SCRIPTS.swrAcquireLock, [lockKey, token, String(lockTtlMs)]),
    swrCooldownLock: (lockKey, token, cooldownMs) =>
      status(LOCK_SCRIPTS.swrCooldownLock, [lockKey, token, String(cooldownMs)]),
    swrExtendLock: (lockKey, token, lockTtlMs) =>
      status(LOCK_SCRIPTS.swrExtendLock, [lockKey, token, String(lockTtlMs)]),
    swrCommitAndRelease: (dataKey, lockKey, token, buffer, ttlMs) =>
      status(LOCK_SCRIPTS.swrCommitAndRelease, [dataKey, lockKey, token, buffer, String(ttlMs)]),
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
