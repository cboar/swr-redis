import { SCRIPTS, type AcquireOutcome } from '../../src/lock.ts'
import { FakeRedis } from '../fake-redis.ts'

export type Acquire = (key: string, token: Buffer, ttlMs: number) => Promise<AcquireOutcome>

export function interceptAcquire(
  redis: FakeRedis,
  intercept: (
    acquire: Acquire,
    key: string,
    token: Buffer,
    ttlMs: number,
  ) => Promise<AcquireOutcome>,
): void {
  const acquire: Acquire = redis.swrAcquireLock.bind(redis)
  redis.swrAcquireLock = (...args) => intercept(acquire, ...args)
}

export function failAcquire(redis: FakeRedis, error = new Error('acquire failed')): void {
  interceptAcquire(redis, async () => {
    throw error
  })
}

/** Hold a lock as another owner. */
export async function holdLock(
  redis: FakeRedis,
  lockKey: string,
  ttlMs: number,
  owner = 'owner',
): Promise<void> {
  await redis.set(lockKey, owner, 'PX', ttlMs, 'NX')
}

/**
 * Resolves once `count` lock attempts have replied busy, after those callers have started waiting.
 * Tests use it to release a fetch only once concurrent callers are polling. Takes the FakeRedis, or
 * a real client after a cache client was created on it, since ioredis defines script methods then.
 */
export function busyAcquires(redis: object, count = 1): Promise<void> {
  const busy = Promise.withResolvers<void>()
  let seen = 0
  const observe = <R>(reply: R) => {
    // setImmediate lets the caller's continuation reach its first poll sleep.
    if (String(reply) === 'busy' && ++seen === count) setImmediate(busy.resolve)
    return reply
  }
  if (redis instanceof FakeRedis) {
    interceptAcquire(redis, (acquire, ...args) => acquire(...args).then(observe))
    return busy.promise
  }
  const client = redis as Record<string, (...args: unknown[]) => Promise<unknown>>
  if (typeof client.getBuffer === 'function') {
    const method = `${SCRIPTS.acquireLock.name}Buffer`
    const acquire = client[method]!
    // Auto-pipelines copy this method and call it again with the pipeline as `this`.
    client[method] = function (this: unknown, ...args) {
      const reply = acquire.apply(this, args)
      return this === redis ? reply.then(observe) : reply
    }
    return busy.promise
  }
  // node-redis sends scripts as raw commands; Cluster passes a key and flag before the arguments.
  const send = client.sendCommand!.bind(redis)
  const { sha, lua } = SCRIPTS.acquireLock
  client.sendCommand = (...params) => {
    const args = params.find(Array.isArray) as unknown[]
    const reply = send(...params)
    return args[1] === sha || args[1] === lua ? reply.then(observe) : reply
  }
  return busy.promise
}
