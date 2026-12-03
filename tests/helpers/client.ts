import { createSwrClient, type SwrClient, type SwrClientOptions } from '../../src/index.ts'
import { createSwrClientFrom } from '../../src/client.ts'
import { FakeRedis } from '../fake-redis.ts'
import { testCodec } from './envelope.ts'

export function createTestClient(
  options: Omit<SwrClientOptions, 'codec' | 'redis'> &
    Partial<Pick<SwrClientOptions, 'codec'>> & { redis: SwrClientOptions['redis'] | FakeRedis },
): SwrClient {
  const { redis, ...rest } = options
  if (redis instanceof FakeRedis)
    return createSwrClientFrom(redis.port(), { codec: testCodec, ...rest })
  return createSwrClient({ codec: testCodec, ...rest, redis })
}
