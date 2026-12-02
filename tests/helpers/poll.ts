import { ENVELOPE_HEADER_SIZE } from '../../src/envelope.ts'
import type { FakeRedis } from '../fake-redis.ts'

export type PollReply = [Buffer, Buffer | null]
export type Poll = (dataKey: string, lockKey: string, lastHeaderByte: number) => Promise<PollReply>

// Wraps the waiter's header-and-lock poll script. Returns a function that restores it.
export function interceptPoll(
  redis: FakeRedis,
  intercept: (
    poll: Poll,
    dataKey: string,
    lockKey: string,
    lastHeaderByte: number,
  ) => Promise<PollReply>,
) {
  const poll: Poll = redis.swrWaitSnapshotBuffer.bind(redis)
  redis.swrWaitSnapshotBuffer = (...args) => intercept(poll, ...args)
  return () => {
    redis.swrWaitSnapshotBuffer = poll
  }
}

// The poll script's reply for a data key holding `data` and a lock key holding `lock`.
export function pollReply(data: Buffer | null, lock: string | Buffer | null = null): PollReply {
  return [
    data ? Buffer.from(data.subarray(0, ENVELOPE_HEADER_SIZE)) : Buffer.alloc(0),
    typeof lock === 'string' ? Buffer.from(lock) : lock,
  ]
}
