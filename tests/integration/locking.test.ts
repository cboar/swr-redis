import test from 'node:test'
import assert from 'node:assert/strict'
import { readEnvelopeHeader } from '../../src/envelope.ts'
import {
  COOLDOWN_MARKER,
  markStale,
  RedisLock,
  setAndClearLock,
  waitSnapshot,
} from '../../src/lock.ts'
import { toRedisAdapter } from '../../src/redis.ts'
import { encodeEnvelope } from '../helpers/envelope.ts'
import { lockContract } from '../helpers/lock-contract.ts'
import { connectNodeRedis, connectRedis, uniquePrefix } from '../helpers/redis.ts'

lockContract(
  'Lock Lua (real Redis, ioredis)',
  async (t) => {
    const raw = await connectRedis(t, { keyPrefix: uniquePrefix('lock-contract') })
    return raw && { redis: toRedisAdapter(raw), raw }
  },
  async (raw, key) => {
    await raw.pexpire(key, 0)
  },
)

lockContract(
  'Lock Lua (real Redis, node-redis latest, RESP3)',
  async (t) => {
    const raw = await connectNodeRedis(t, {
      keyPrefix: uniquePrefix('lock-contract'),
      RESP: 3,
      version: 'latest',
    })
    return raw && { redis: toRedisAdapter(raw), raw }
  },
  async (raw, key) => {
    await raw.pexpire(key, 0)
  },
)

const compatVariants = [
  [
    'ioredis, stringNumbers=true',
    (t: test.TestContext) =>
      connectRedis(t, { keyPrefix: uniquePrefix('lock-compat'), stringNumbers: true }),
  ],
  [
    'node-redis latest, RESP2',
    (t: test.TestContext) =>
      connectNodeRedis(t, { keyPrefix: uniquePrefix('lock-compat'), RESP: 2, version: 'latest' }),
  ],
  [
    'node-redis minimum, RESP3',
    (t: test.TestContext) =>
      connectNodeRedis(t, { keyPrefix: uniquePrefix('lock-compat'), RESP: 3, version: 'minimum' }),
  ],
] as const

for (const [label, connect] of compatVariants) {
  test(`Lock commands compatibility (${label})`, async (t) => {
    const raw = await connect(t)
    if (!raw) return
    const redis = toRedisAdapter(raw)
    const owner = new RedisLock(redis, 'lock:compat')
    const other = new RedisLock(redis, 'lock:compat')

    assert.equal(await owner.acquire(5000), 'acquired')
    assert.equal(await other.acquire(5000), 'busy')
    assert.equal(await owner.extend(10_000), true)
    assert.deepEqual(await waitSnapshot(redis, 'data:compat', owner.key, 3), [
      Buffer.alloc(0),
      owner.token,
    ])

    const payload = Buffer.from('payload')
    assert.equal(
      await owner.commit({ dataKey: 'data:compat', buffer: payload, ttlMs: 10_000 }),
      true,
    )
    assert.deepEqual(await redis.get('data:compat'), payload)
    assert.equal(await redis.get('data:missing'), null)
    assert.deepEqual(await waitSnapshot(redis, 'data:compat', owner.key, 3), [
      Buffer.from('payl'),
      null,
    ])

    assert.equal(await owner.acquire(5000), 'acquired')
    assert.equal(await owner.cooldown(5000), true)
    assert.equal(await raw.get(owner.key), COOLDOWN_MARKER)
    assert.equal(await other.acquire(5000), 'cooldown')
    const entry = { dataKey: 'data:compat', buffer: Buffer.from('set'), ttlMs: 10_000 }
    await setAndClearLock(redis, owner.key, entry)
    assert.equal(await raw.get(owner.key), null)
    assert.equal(await owner.acquire(5000), 'acquired')
    await owner.release()
    assert.equal(await raw.get(owner.key), null)
    const now = Date.now()
    const fresh = encodeEnvelope({
      value: 'compat',
      cachedAtMs: now,
      freshUntilMs: now + 60_000,
      expiresAtMs: now + 120_000,
    })
    await redis.set('data:compat', fresh, 120_000)
    assert.equal(await owner.acquire(5000), 'acquired')
    await markStale(redis, 'data:compat', owner.key)
    assert.equal(await raw.get(owner.key), null)
    const marked = readEnvelopeHeader((await redis.get('data:compat'))!)!
    assert.ok(marked.timing.freshUntilMs <= Date.now())
    await redis.unlink(['data:compat'])
    assert.equal(await redis.get('data:compat'), null)
  })
}
