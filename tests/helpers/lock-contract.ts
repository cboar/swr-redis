import test from 'node:test'
import assert from 'node:assert/strict'
import { ENVELOPE_HEADER_SIZE, readEnvelopeHeader } from '../../src/envelope.ts'
import { COOLDOWN_MARKER, markStale, RedisLock, SCRIPTS, setAndClearLock } from '../../src/lock.ts'
import type { RedisAdapter } from '../../src/redis.ts'
import { encodeEnvelope } from './envelope.ts'

// Direct key access for assertions and setup, outside the adapter under test.
interface RawRedis {
  get(key: string): Promise<string | null>
  pttl(key: string): Promise<number>
  set(key: string, value: Buffer, mode: 'EX', seconds: number): Promise<unknown>
}

// Shared command contract: the fake checks callers; real Redis executes the Lua.
export function lockContract<Raw extends RawRedis>(
  label: string,
  createRedis: (t: test.TestContext) => Promise<{ redis: RedisAdapter; raw: Raw } | undefined>,
  expire: (raw: Raw, key: string, ms: number) => Promise<void>,
) {
  const contract = (name: string, fn: (redis: RedisAdapter, raw: Raw) => Promise<void>) =>
    test(`${label}: ${name}`, async (t) => {
      const setup = await createRedis(t)
      if (setup) await fn(setup.redis, setup.raw)
    })
  contract(
    'RedisLock.acquire: acquires only an unowned lock without replacing its owner',
    async (redis, raw) => {
      const alpha = new RedisLock(redis, 'lock:user:123')
      const beta = new RedisLock(redis, 'lock:user:123')
      // Tokens are 8 raw random bytes, so length alone separates them from the cooldown marker.
      assert.ok(Buffer.isBuffer(alpha.token) && alpha.token.length === 8)
      assert.notDeepEqual(alpha.token, beta.token)

      assert.equal(await alpha.acquire(5000), 'acquired')
      assert.deepEqual(await redis.get(alpha.key), alpha.token)
      await assertTtl(raw, alpha.key, 5000)

      assert.equal(await beta.acquire(5000), 'busy')
      assert.deepEqual(await redis.get(alpha.key), alpha.token)
    },
  )

  contract(
    'RedisLock.acquire: replayed acquire with the same token recovers ownership and restores TTL',
    async (redis, raw) => {
      const owner = new RedisLock(redis, 'lock:replay:1')
      const other = new RedisLock(redis, 'lock:replay:1')

      assert.equal(await owner.acquire(2000), 'acquired')
      assert.equal(await owner.acquire(5000), 'acquired')
      assert.deepEqual(await redis.get(owner.key), owner.token)
      await assertTtl(raw, owner.key, 5000)

      assert.equal(await other.acquire(5000), 'busy')
      assert.deepEqual(await redis.get(owner.key), owner.token)
    },
  )

  contract('RedisLock.takeover: replaces an owner or cooldown marker', async (redis, raw) => {
    const displaced = new RedisLock(redis, 'lock:{takeover:1}')
    const first = new RedisLock(redis, 'lock:{takeover:1}')
    const second = new RedisLock(redis, 'lock:{takeover:1}')

    assert.equal(await displaced.acquire(5000), 'acquired')
    assert.equal(await first.takeover(5000), 'acquired')
    assert.deepEqual(await redis.get(first.key), first.token)
    // A token written by SET must match the one the Lua scripts compare.
    assert.equal(await first.cooldown(5000), true)

    assert.equal(await second.takeover(7000), 'acquired')
    assert.deepEqual(await redis.get(second.key), second.token)
    await assertTtl(raw, second.key, 7000)
  })

  contract(
    'COMMIT_AND_RELEASE_SCRIPT: atomically sets data key and unlinks lock',
    async (redis, raw) => {
      const lock = new RedisLock(redis, 'lock:{dataset:1}')

      assert.equal(await lock.acquire(10000), 'acquired')

      const buf = Buffer.from('payload-a')
      const result = await lock.commit({ dataKey: 'data:{dataset:1}', buffer: buf, ttlMs: 120_000 })

      assert.equal(result, true)
      assert.equal(await raw.get(lock.key), null)
      assert.deepEqual(await redis.get('data:{dataset:1}'), buf)

      await assertTtl(raw, 'data:{dataset:1}', 120_000)
      await expire(raw, 'data:{dataset:1}', 120_000)
      assert.equal(await redis.get('data:{dataset:1}'), null)
    },
  )

  contract(
    'COMMIT_AND_RELEASE_SCRIPT: aborts the write if lock ownership was lost',
    async (redis, raw) => {
      const owner = new RedisLock(redis, 'lock:{dataset:2}')
      const stale = new RedisLock(redis, 'lock:{dataset:2}')

      await owner.acquire(5000)

      const result = await stale.commit({
        dataKey: 'data:{dataset:2}',
        buffer: Buffer.from('should-not-be-written'),
        ttlMs: 60_000,
      })

      assert.equal(result, false)
      assert.equal(await raw.get('data:{dataset:2}'), null)
      assert.deepEqual(await redis.get(owner.key), owner.token)
    },
  )

  contract('SET: replaces a value with a Buffer and its PX TTL', async (redis, raw) => {
    await raw.set('dataset:secondary', Buffer.from('old'), 'EX', 300)
    const buf = Buffer.from([0, 255, 1])
    await redis.set('dataset:secondary', buf, 45_000)
    assert.deepEqual(await redis.get('dataset:secondary'), buf)
    await assertTtl(raw, 'dataset:secondary', 45_000)
  })

  contract(
    'RELEASE_LOCK_SCRIPT: compare-and-unlink releases only if token matches',
    async (redis, raw) => {
      const owner = new RedisLock(redis, 'lock:order:55')
      const other = new RedisLock(redis, 'lock:order:55')

      await owner.acquire(10000)

      await other.release()
      assert.deepEqual(await redis.get(owner.key), owner.token)

      await owner.release()
      assert.equal(await raw.get(owner.key), null)

      // A release after the lock is gone must not throw.
      await owner.release()
      assert.equal(await raw.get(owner.key), null)
    },
  )

  contract(
    'COOLDOWN_LOCK_SCRIPT: swaps only the owner token for the marker, which no token can renew or release',
    async (redis, raw) => {
      const owner = new RedisLock(redis, 'lock:cooldown:1')
      const other = new RedisLock(redis, 'lock:cooldown:1')

      assert.equal(await owner.acquire(10_000), 'acquired')
      assert.equal(await other.cooldown(5000), false)
      assert.deepEqual(await redis.get(owner.key), owner.token)

      assert.equal(await owner.cooldown(5000), true)
      assert.equal(await raw.get(owner.key), COOLDOWN_MARKER)
      await assertTtl(raw, owner.key, 5000)

      assert.equal(await owner.cooldown(5000), false)
      await owner.release()
      assert.equal(await owner.extend(50_000), false)
      assert.equal(await raw.get(owner.key), COOLDOWN_MARKER)
      await assertTtl(raw, owner.key, 5000)
    },
  )

  contract(
    'COOLDOWN_LOCK_SCRIPT: rejects a zero cooldown and keeps the owner lock',
    async (redis) => {
      const lock = new RedisLock(redis, 'lock:cooldown:zero')

      assert.equal(await lock.acquire(10_000), 'acquired')
      await assert.rejects(lock.cooldown(0))
      assert.deepEqual(await redis.get(lock.key), lock.token)
    },
  )

  contract(
    'COOLDOWN_LOCK_SCRIPT: writes no marker once the lock was cleared or expired',
    async (redis, raw) => {
      const lock = new RedisLock(redis, 'lock:cooldown:cleared')

      assert.equal(await lock.acquire(10_000), 'acquired')
      await redis.unlink([lock.key])
      assert.equal(await lock.cooldown(5000), false)
      assert.equal(await raw.get(lock.key), null)
    },
  )

  contract(
    'ACQUIRE_LOCK_SCRIPT: reports cooldown, even to the previous owner, until the marker expires',
    async (redis, raw) => {
      const owner = new RedisLock(redis, 'lock:cooldown:acquire')
      const next = new RedisLock(redis, 'lock:cooldown:acquire')

      assert.equal(await owner.acquire(10_000), 'acquired')
      assert.equal(await owner.cooldown(5000), true)
      assert.equal(await next.acquire(10_000), 'cooldown')
      assert.equal(await owner.acquire(10_000), 'cooldown')
      assert.equal(await raw.get(owner.key), COOLDOWN_MARKER)
      await assertTtl(raw, owner.key, 5000)

      await expire(raw, owner.key, 5000)
      assert.equal(await next.acquire(10_000), 'acquired')
      assert.deepEqual(await redis.get(next.key), next.token)
    },
  )

  contract('EXTEND_LOCK_SCRIPT: extends TTL only if token matches', async (redis, raw) => {
    const lock = new RedisLock(redis, 'lock:extend:1')
    const other = new RedisLock(redis, 'lock:extend:1')

    await lock.acquire(10_000)
    const before = await raw.pttl(lock.key)
    assert.equal(await other.extend(50_000), false)
    const afterWrongToken = await raw.pttl(lock.key)
    assert.ok(afterWrongToken <= before && afterWrongToken >= before - 2_000)
    assert.equal(await lock.extend(50_000), true)
    await assertTtl(raw, lock.key, 50_000)
    // A shorter TTL never shortens the lock, and ownership is still checked first.
    assert.equal(await other.extend(10_000), false)
    assert.equal(await lock.extend(10_000), true)
    await assertTtl(raw, lock.key, 50_000)
    await expire(raw, lock.key, 50_000)
    assert.equal(await raw.get(lock.key), null)
  })

  contract(
    'SET_AND_CLEAR_LOCK_SCRIPT: sets data key and unlinks an owner lock or a cooldown marker',
    async (redis, raw) => {
      const owner = new RedisLock(redis, 'lock:{k1}')
      await owner.acquire(5000)

      const buf = Buffer.from('primed-value')
      await setAndClearLock(redis, 'lock:{k1}', { dataKey: 'data:{k1}', buffer: buf, ttlMs: 1_500 })

      assert.deepEqual(await redis.get('data:{k1}'), buf)
      await assertTtl(raw, 'data:{k1}', 1_500)
      assert.equal(await raw.get('lock:{k1}'), null)

      await owner.acquire(5000)
      await owner.cooldown(5000)
      const fixed = { dataKey: 'data:{k1}', buffer: Buffer.from('fixed'), ttlMs: 60_000 }
      await setAndClearLock(redis, 'lock:{k1}', fixed)
      assert.equal(await raw.get('lock:{k1}'), null)
      assert.equal(await new RedisLock(redis, 'lock:{k1}').acquire(5000), 'acquired')
    },
  )

  contract('markStale: a miss revokes the lock without creating data', async (redis, raw) => {
    await new RedisLock(redis, 'lock:{ms1}').acquire(5000)

    await markStale(redis, 'data:{ms1}', 'lock:{ms1}')
    assert.equal(await raw.get('lock:{ms1}'), null)
    assert.equal(await raw.get('data:{ms1}'), null)
  })

  contract(
    'markStale: a fresh entry turns stale and keeps its payload and stale time',
    async (redis) => {
      // This entry has a 300 s ttl and 60 s stale time and is marked at age 100 s.
      const now = Date.now()
      const entry = entryAt(now - 100_000, 300_000, 60_000)
      await redis.set('data:{ms2}', entry, 260_000)

      await markStale(redis, 'data:{ms2}', 'lock:{ms2}')
      const marked = (await redis.get('data:{ms2}'))!
      const { timing } = readEnvelopeHeader(marked)!
      assert.ok(timing.freshUntilMs >= now && timing.freshUntilMs <= Date.now())
      assert.equal(timing.expiresAtMs, timing.freshUntilMs + 60_000)
      assert.equal(timing.cachedAtMs, now - 100_000)
      assert.deepEqual(marked.subarray(0, 8), entry.subarray(0, 8))
      assert.deepEqual(marked.subarray(24), entry.subarray(24))
    },
  )

  contract(
    'markStale: cuts the Redis TTL to the stale time but never extends it',
    async (redis, raw) => {
      await redis.set('data:{ms3}', entryAt(Date.now(), 300_000, 60_000), 360_000)
      await redis.set('data:{ms4}', entryAt(Date.now(), 300_000, 60_000), 30_000)

      await markStale(redis, 'data:{ms3}', 'lock:{ms3}')
      await markStale(redis, 'data:{ms4}', 'lock:{ms4}')
      await assertTtl(raw, 'data:{ms3}', 60_000)
      await assertTtl(raw, 'data:{ms4}', 30_000)
    },
  )

  contract('markStale: removes an entry with no stale time', async (redis, raw) => {
    await redis.set('data:{ms5}', entryAt(Date.now(), 300_000, 0), 300_000)

    await markStale(redis, 'data:{ms5}', 'lock:{ms5}')
    assert.equal(await raw.get('data:{ms5}'), null)
  })

  contract(
    'PATCH_HEADER_SCRIPT: leaves an entry whose header changed untouched',
    async (redis, raw) => {
      const now = Date.now()
      const entry = entryAt(now, 300_000, 60_000)
      await redis.set('data:{ms6}', entry, 360_000)
      const read = entryAt(now - 1, 300_000, 60_000).subarray(0, ENVELOPE_HEADER_SIZE)

      await redis.run(
        SCRIPTS.patchHeader,
        ['data:{ms6}'],
        [read, Buffer.alloc(ENVELOPE_HEADER_SIZE), '1000'],
      )
      assert.deepEqual(await redis.get('data:{ms6}'), entry)
      await assertTtl(raw, 'data:{ms6}', 360_000)
    },
  )
}

function entryAt(cachedAtMs: number, ttlMs: number, staleMs: number) {
  const freshUntilMs = cachedAtMs + ttlMs
  return encodeEnvelope({
    value: 'x'.repeat(300),
    cachedAtMs,
    freshUntilMs,
    expiresAtMs: freshUntilMs + staleMs,
  })
}

async function assertTtl(raw: RawRedis, key: string, expected: number) {
  const remaining = await raw.pttl(key)
  assert.ok(
    remaining > expected - 2_000 && remaining <= expected,
    `${key}: expected TTL near ${expected}ms, got ${remaining}ms`,
  )
}
