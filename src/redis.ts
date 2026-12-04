import { createHash } from 'node:crypto'
import { SCRIPTS } from './lock.ts'

/** An ioredis 5/6 client: standalone, Sentinel, or Cluster. */
export interface SwrIoredisClient {
  getBuffer(key: string): Promise<Buffer | null>
  set(key: string, value: Buffer, mode: 'PX', ttlMs: number): Promise<unknown>
  unlink(...keys: string[]): Promise<unknown>
  defineCommand(name: string, definition: { lua: string; numberOfKeys?: number }): void
}

type NodeRedisArgs = readonly (string | Buffer)[]
// 36 is the RESP blob string type.
export type NodeRedisOptions = { typeMapping?: { 36: BufferConstructor } }

interface NodeRedisStandalone {
  readonly getBuffer?: undefined
  readonly getMasterNode?: undefined
  readonly getSlotMaster?: undefined
  sendCommand(args: NodeRedisArgs, options?: NodeRedisOptions): Promise<unknown>
}

interface NodeRedisSentinel {
  readonly getBuffer?: undefined
  readonly getSlotMaster?: undefined
  getMasterNode(): unknown
  sendCommand(
    isReadonly: boolean | undefined,
    args: NodeRedisArgs,
    options?: NodeRedisOptions,
  ): Promise<unknown>
}

interface NodeRedisCluster {
  readonly getBuffer?: undefined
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

export interface Script {
  readonly name: string
  readonly lua: string
  readonly sha: string
  readonly numberOfKeys: number
}

// `name` becomes an ioredis method on the caller's client, hence the prefix.
export function defineScript(name: string, numberOfKeys: number, lua: string): Script {
  return {
    name: `swr${name}`,
    numberOfKeys,
    lua,
    sha: createHash('sha1').update(lua).digest('hex'),
  }
}

export interface RedisPort {
  get(key: string): Promise<Buffer | null>
  set(key: string, value: Buffer, ttlMs: number): Promise<unknown>
  unlink(keys: readonly [string, ...string[]]): Promise<unknown>
  run(
    script: Script,
    keys: readonly [string, ...string[]],
    args: readonly (string | Buffer)[],
  ): Promise<unknown>
}

const registeredClients = new WeakSet<SwrIoredisClient>()

export function toRedisPort(redis: SwrIoredisClient | SwrNodeRedisClient): RedisPort {
  if (typeof redis.getBuffer === 'function') {
    // Defined eagerly because ioredis pipelines copy the defined scripts when created.
    if (!registeredClients.has(redis)) {
      for (const script of Object.values(SCRIPTS)) redis.defineCommand(script.name, script)
      registeredClients.add(redis)
    }
    // defineCommand(name) also adds `${name}Buffer`, which replies with buffers.
    const commands = redis as unknown as Record<string, (...args: unknown[]) => Promise<unknown>>
    return {
      get: (key) => redis.getBuffer(key),
      set: (key, value, ttlMs) => redis.set(key, value, 'PX', ttlMs),
      unlink: (keys) => redis.unlink(...keys),
      run: (script, keys, args) => commands[`${script.name}Buffer`](...keys, ...args),
    }
  }
  // Sentinel and Cluster get `isReadonly: false`, which routes every command to a primary so
  // reads and lock checks never see replica lag.
  if (typeof redis.getMasterNode === 'function') {
    return nodeRedisPort((_key, args, options) => redis.sendCommand(false, args, options))
  }
  if (typeof redis.getSlotMaster === 'function') {
    return nodeRedisPort((key, args, options) => redis.sendCommand(key, false, args, options))
  }
  return nodeRedisPort((_key, args, options) => redis.sendCommand(args, options))
}

const BUFFER_REPLIES = { typeMapping: { 36: Buffer } }

// Cluster routes by `key`. Standalone and Sentinel ignore it.
function nodeRedisPort(
  send: (key: string, args: NodeRedisArgs, options?: NodeRedisOptions) => Promise<unknown>,
): RedisPort {
  return {
    get: (key) => send(key, ['GET', key], BUFFER_REPLIES) as Promise<Buffer | null>,
    set: (key, value, ttlMs) => send(key, ['SET', key, value, 'PX', String(ttlMs)]),
    unlink: (keys) => send(keys[0], ['UNLINK', ...keys]),
    async run({ lua, sha }, keys, args) {
      const scriptArgs = [String(keys.length), ...keys, ...args]
      try {
        return await send(keys[0], ['EVALSHA', sha, ...scriptArgs], BUFFER_REPLIES)
      } catch (err) {
        // A script flush or failover drops the script cache.
        if (!(err instanceof Error && err.message.startsWith('NOSCRIPT'))) throw err
        return send(keys[0], ['EVAL', lua, ...scriptArgs], BUFFER_REPLIES)
      }
    },
  }
}
