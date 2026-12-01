import assert from 'node:assert/strict'
import { createSwrClient } from 'swr-redis'
import { jsonCodec } from 'swr-redis/codecs/json'
import { v8Codec } from 'swr-redis/codecs/v8'
const { createFakeIoredis } = await import(process.argv[2])

for (const optional of ['bson', 'msgpackr', 'redis']) {
  assert.throws(() => import.meta.resolve(optional), { code: 'ERR_MODULE_NOT_FOUND' })
}

for (const codec of [v8Codec(), jsonCodec()]) {
  let calls = 0
  const cache = createSwrClient({ redis: createFakeIoredis(), codec }).cache({
    key: 'minimal',
    fetch: async () => {
      calls++
      return { ok: true }
    },
  })
  assert.deepEqual(await cache.get(), { ok: true })
  assert.deepEqual(await cache.get(undefined, { memory: false }), { ok: true })
  assert.equal(calls, 1)
}
