import type { AcquireOutcome } from '../../src/lock.ts'
import type { FakeRedis } from '../fake-redis.ts'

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
