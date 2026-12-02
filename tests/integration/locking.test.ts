import test from 'node:test'
import assert from 'node:assert/strict'
import { COOLDOWN_MARKER, RedisLock } from '../../src/lock.ts'
import { toSwrRedis } from '../../src/redis.ts'
import { lockContract } from '../helpers/lock-contract.ts'
import { connectNodeRedis, connectRedis, uniquePrefix } from '../helpers/redis.ts'

lockContract(
  'Lock Lua (real Redis, ioredis)',
  async (t) => {
    const raw = await connectRedis(t, { keyPrefix: uniquePrefix('lock-contract') })
    return raw && { redis: toSwrRedis(raw), raw }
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
    return raw && { redis: toSwrRedis(raw), raw }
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
    const redis = toSwrRedis(raw)
    const owner = new RedisLock(redis, 'lock:compat')
    const other = new RedisLock(redis, 'lock:compat')

    assert.equal(await owner.acquire(5000), 'acquired')
    assert.equal(await other.acquire(5000), 'busy')
    assert.equal(await redis.swrExtendLock(owner.key, owner.token, 10_000), '1')
    assert.deepEqual(await redis.swrWaitSnapshotBuffer('data:compat', owner.key, 3), [
      Buffer.alloc(0),
      owner.token,
    ])

    const payload = Buffer.from('payload')
    assert.equal(
      await owner.commit({ dataKey: 'data:compat', buffer: payload, ttlMs: 10_000 }),
      true,
    )
    assert.deepEqual(await redis.getBuffer('data:compat'), payload)
    assert.equal(await redis.getBuffer('data:missing'), null)
    assert.deepEqual(await redis.swrWaitSnapshotBuffer('data:compat', owner.key, 3), [
      Buffer.from('payl'),
      null,
    ])

    assert.equal(await owner.acquire(5000), 'acquired')
    assert.equal(await owner.cooldown(5000), true)
    assert.equal(await raw.get(owner.key), COOLDOWN_MARKER)
    assert.equal(await other.acquire(5000), 'cooldown')
    assert.equal(
      await redis.swrSetAndClearLock('data:compat', owner.key, Buffer.from('set'), 10_000),
      '1',
    )
    assert.equal(await owner.acquire(5000), 'acquired')
    assert.equal(await owner.release(), true)
    await redis.set('data:compat', payload, 'PX', 10_000)
    assert.deepEqual(await redis.getBuffer('data:compat'), payload)
    await redis.unlink(['data:compat'])
    assert.equal(await redis.getBuffer('data:compat'), null)
  })
}
