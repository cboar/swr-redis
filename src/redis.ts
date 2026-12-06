import type { NonEmptyKeys } from './keys.ts'
import { SCRIPTS, type Script } from './lock.ts'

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
  readonly _keyPrefix?: string | Buffer | undefined
  readonly getBuffer?: undefined
  readonly getMasterNode?: undefined
  readonly getSlotMaster?: undefined
  sendCommand(args: NodeRedisArgs, options?: NodeRedisOptions): Promise<unknown>
}

interface NodeRedisSentinel {
  readonly _keyPrefix?: string | Buffer | undefined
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
  readonly _keyPrefix?: string | Buffer | undefined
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

export interface RedisAdapter {
  get(key: string): Promise<Buffer | null>
  set(key: string, value: Buffer, ttlMs: number): Promise<unknown>
  unlink(keys: NonEmptyKeys): Promise<unknown>
  run(script: Script, keys: NonEmptyKeys, args: readonly (string | Buffer)[]): Promise<unknown>
}

const registeredClients = new WeakSet<SwrIoredisClient>()

export function toRedisAdapter(redis: SwrIoredisClient | SwrNodeRedisClient): RedisAdapter {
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
  const keyPrefix = redis._keyPrefix
  if (typeof redis.getMasterNode === 'function') {
    return nodeRedisAdapter(keyPrefix, (_key, args, options) =>
      redis.sendCommand(false, args, options),
    )
  }
  if (typeof redis.getSlotMaster === 'function') {
    return nodeRedisAdapter(keyPrefix, (key, args, options) =>
      redis.sendCommand(key, false, args, options),
    )
  }
  return nodeRedisAdapter(keyPrefix, (_key, args, options) => redis.sendCommand(args, options))
}

const BUFFER_REPLIES = { typeMapping: { 36: Buffer } }

// Cluster routes by `key`. Standalone and Sentinel ignore it. Raw `sendCommand` skips the client's
// `keyPrefix`, so keys get it here from the internal `_keyPrefix` getter.
function nodeRedisAdapter(
  keyPrefix: string | Buffer | undefined,
  send: (key: string | Buffer, args: NodeRedisArgs, options?: NodeRedisOptions) => Promise<unknown>,
): RedisAdapter {
  const prefix = keyPrefix?.length ? keyPrefix : undefined
  const physical = (key: string) =>
    prefix === undefined
      ? key
      : typeof prefix === 'string'
        ? prefix + key
        : Buffer.concat([prefix, Buffer.from(key)])
  return {
    get(key) {
      const name = physical(key)
      return send(name, ['GET', name], BUFFER_REPLIES) as Promise<Buffer | null>
    },
    set(key, value, ttlMs) {
      const name = physical(key)
      return send(name, ['SET', name, value, 'PX', String(ttlMs)])
    },
    unlink(keys) {
      const names = keys.map(physical)
      return send(names[0], ['UNLINK', ...names])
    },
    async run({ lua, sha }, keys, args) {
      const names = keys.map(physical)
      const scriptArgs = [String(keys.length), ...names, ...args]
      try {
        return await send(names[0], ['EVALSHA', sha, ...scriptArgs], BUFFER_REPLIES)
      } catch (err) {
        // A script flush or failover drops the script cache.
        if (!(err instanceof Error && err.message.startsWith('NOSCRIPT'))) throw err
        return send(names[0], ['EVAL', lua, ...scriptArgs], BUFFER_REPLIES)
      }
    },
  }
}
