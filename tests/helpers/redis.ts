import type { TestContext } from 'node:test'
import { randomUUID } from 'node:crypto'
import { Redis, type RedisOptions } from 'ioredis'
import { createClient } from 'redis'
import { createClient as createMinimumClient } from 'redis-v5.6'
import type { SwrClientOptions } from '../../src/index.ts'

const host = process.env.REDIS_HOST || '127.0.0.1'
const port = Number(process.env.REDIS_PORT || 6379)

function skipUnavailable(t: TestContext, error: unknown) {
  if (process.env.REQUIRE_REDIS === '1') throw error
  t.skip('Redis unavailable; set REQUIRE_REDIS=1 to require integration coverage')
}

// Register cleanup before connecting so failed or partial setup also closes sockets.
export async function connectRedis(t: TestContext, options: RedisOptions = {}) {
  const redis = new Redis({
    host,
    port,
    lazyConnect: true,
    retryStrategy: () => null,
    maxRetriesPerRequest: 1,
    ...options,
  })
  redis.on('error', () => {})
  const prefix = options.keyPrefix
  t.after(async () => {
    try {
      if (prefix && redis.status === 'ready') {
        // KEYS returns physical names; UNLINK on this client applies its prefix.
        const keys = await redis.keys(`${prefix}*`)
        if (keys.length) await redis.unlink(...keys.map((key) => key.slice(prefix.length)))
      }
    } finally {
      redis.disconnect()
    }
  })
  try {
    await redis.connect()
    await redis.ping()
    return redis
  } catch (error) {
    skipUnavailable(t, error)
    return undefined
  }
}

// `minimum` is the oldest supported `redis` release.
const createClients = { latest: createClient, minimum: createMinimumClient }

export interface NodeRedisOptions {
  keyPrefix?: string
  /** Defaults to the release's default: RESP3 from 6.0, RESP2 before. */
  RESP?: 2 | 3
  version?: keyof typeof createClients
}

type Args = readonly (string | Buffer)[]

export async function connectNodeRedis(
  t: TestContext,
  { keyPrefix = '', RESP, version = 'latest' }: NodeRedisOptions = {},
) {
  // The 5.x factories take the same options; only their generic defaults differ.
  const create = createClients[version] as typeof createClient
  const client = create({ ...(RESP && { RESP }), socket: { host, port, reconnectStrategy: false } })
  client.on('error', () => {})
  const send = <T = unknown>(args: Args) => client.sendCommand<T>(args)
  t.after(async () => {
    try {
      if (keyPrefix && client.isReady) {
        const keys = await send<string[]>(['KEYS', `${keyPrefix}*`])
        if (keys.length) await send(['UNLINK', ...keys])
      }
    } finally {
      if (client.isOpen) client.destroy()
    }
  })
  try {
    await client.connect()
    await send(['PING'])
  } catch (error) {
    skipUnavailable(t, error)
    return undefined
  }

  // Emulates ioredis keyPrefix below the adapter, so suites isolate keys the same way on both clients.
  const key = (name: string) => keyPrefix + name
  return {
    client,
    sendCommand(args: Args, options?: { typeMapping?: { 36: BufferConstructor } }) {
      const script = args[0] === 'EVAL' || args[0] === 'EVALSHA'
      const first = script ? 3 : 1
      const end = script ? first + Number(args[2]) : args.length
      return client.sendCommand(
        args.map((arg, i) => (i >= first && i < end ? key(String(arg)) : arg)),
        options,
      )
    },
    get: (name: string) => send<string | null>(['GET', key(name)]),
    pttl: (name: string) => send<number>(['PTTL', key(name)]),
    set: (name: string, value: string | Buffer, ...rest: (string | number)[]) =>
      send(['SET', key(name), value, ...rest.map(String)]),
    unlink: (...names: string[]) => send<number>(['UNLINK', ...names.map(key)]),
    pexpire: (name: string, ms: number) => send(['PEXPIRE', key(name), String(ms)]),
  }
}

/** Direct key access shared by both clients, alongside the client passed to createSwrClient. */
export interface IntegrationRedis {
  get(key: string): Promise<string | null>
  pttl(key: string): Promise<number>
  set(key: string, value: Buffer): Promise<unknown>
  unlink(...keys: string[]): Promise<number>
}

export const integrationClients: readonly (readonly [
  label: string,
  connect: (
    t: TestContext,
    keyPrefix: string,
  ) => Promise<(IntegrationRedis & SwrClientOptions['redis']) | undefined>,
])[] = [
  ['ioredis', (t, keyPrefix) => connectRedis(t, { keyPrefix })],
  ['node-redis', (t, keyPrefix) => connectNodeRedis(t, { keyPrefix })],
]

export function uniquePrefix(label: string) {
  return `${label}:${randomUUID()}:`
}
