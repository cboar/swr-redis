import { lockContract } from './helpers/lock-contract.ts'
import { createFakeRedis } from './fake-redis.ts'

lockContract(
  'RedisLock (fake Redis)',
  async () => {
    const redis = createFakeRedis(1000)
    return { redis: redis.adapter(), raw: redis }
  },
  async (redis, _key, ms) => {
    redis.advanceTime(ms)
  },
)
