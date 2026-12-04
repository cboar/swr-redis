import assert from 'node:assert/strict'
import { createClient } from 'redis'
import { createSwrClient, SwrRedisError, SwrWriteBatch } from 'swr-redis'
import { jsonCodec } from 'swr-redis/codecs/json'
import { v8Codec } from 'swr-redis/codecs/v8'
const { createFakeNodeRedis } = await import(process.argv[2])

assert.throws(() => import.meta.resolve('ioredis'), { code: 'ERR_MODULE_NOT_FOUND' })

// An unconnected client still goes through node-redis, which rejects every command.
const closed = createSwrClient({
  redis: createClient(),
  codec: v8Codec(),
  failureStrategy: 'protect-source',
}).cache({ key: 'closed', fetch: async () => assert.fail('protect-source must not fetch') })
await assert.rejects(
  closed.get(),
  (err) => err instanceof SwrRedisError && err.cause.message === 'The client is closed',
)

const redis = createFakeNodeRedis()
let fetches = 0
const holding = Promise.withResolvers()
const waiting = Promise.withResolvers()
// Only the lock script replies busy. Resolving after setImmediate lets the waiter start polling.
const send = redis.sendCommand.bind(redis)
redis.sendCommand = async (...args) => {
  const reply = await send(...args)
  if (String(reply) === 'busy') setImmediate(waiting.resolve)
  return reply
}
const caches = [
  createSwrClient({ redis, codec: jsonCodec() }),
  createSwrClient({ redis, codec: jsonCodec(), pollInterval: 0.005 }),
].map((swr) =>
  swr.cache({
    key: (id) => `item:${id}`,
    memory: false,
    fetch: async (id) => {
      fetches++
      holding.resolve()
      await waiting.promise
      return new SwrWriteBatch({
        primary: { id },
        secondary: [{ key: `item:${id}:next`, value: { id: `${id}:next` } }],
      })
    },
  }),
)
const [holder, waiter] = caches

const held = holder.get('1')
await holding.promise
assert.deepEqual(await Promise.all([held, waiter.get('1')]), [{ id: '1' }, { id: '1' }])
assert.deepEqual(await waiter.get('1:next'), { id: '1:next' })
assert.equal(fetches, 1)

await waiter.invalidate('1')
assert.deepEqual(await holder.get('1'), { id: '1' })
await holder.set('2', { id: 'set' })
assert.deepEqual(await waiter.get('2'), { id: 'set' })
assert.equal(fetches, 2)
