import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrTimeoutError } from '../src/index.ts'
import { setup } from './helpers/setup.ts'

test('a fetch renews its lock every 40% of lockTtl until it settles', async (t) => {
  const { swr, redis, source, events, tick } = setup(t, { timers: true, lockTtl: 0.1 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  // Small steps let each renewal settle before the next interval fires.
  for (let ms = 0; ms < 90; ms += 10) await tick(10)
  await tick(9)
  assert.equal(redis.calls('extendLock'), 2)

  call.resolve('v')
  assert.equal(await pending, 'v')
  await tick(100)
  assert.equal(redis.calls('extendLock'), 2)
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch'])
})

test('a renewal still in flight skips the next interval', async (t) => {
  const { swr, redis, source, tick } = setup(t, { timers: true, lockTtl: 0.1 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  const renewal = redis.pause('extendLock', 'before')
  await tick(40)
  assert.equal(redis.calls('extendLock'), 1)
  await tick(40)
  assert.equal(redis.calls('extendLock'), 1)

  renewal.release()
  await tick(40)
  assert.equal(redis.calls('extendLock'), 2)
  call.resolve('v')
  await pending
})

test('a renewal extends the lock by the full lockTtl', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, lockTtl: 0.1 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await tick(40)
  const second = redis.pause('extendLock', 'before')
  await tick(40)
  await tick(40)
  // Only the first renewal can have kept the lock past its original 100 ms.
  assert.equal(await peer.lockState('k'), 'held')

  second.release()
  call.resolve('v')
  assert.equal(await pending, 'v')
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch'])
})

test('renewal errors are reported until a renewal finds the lock gone', async (t) => {
  const { swr, redis, source, events, tick } = setup(t, { timers: true, lockTtl: 0.1 })
  const err = new Error('redis down')
  redis.fail('extendLock', { err })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await tick(40)
  await tick(40)
  // Redis is back after the 100 ms lock expired.
  redis.heal()
  await tick(40)
  assert.deepEqual(events.errors(), [
    { type: 'error', reason: 'redis', key: 'k', err },
    { type: 'error', reason: 'redis', key: 'k', err },
    { type: 'error', reason: 'lock_lost', key: 'k' },
  ])
  call.resolve('v')
  assert.equal(await pending, 'v')
})

test('a renewal that finds the lock taken reports lock_lost once and writes nothing', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, lockTtl: 0.1 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.getWithMeta()
  const call = await fetch.held()
  await peer.holdLock('k')
  await tick(40)
  await tick(40)
  assert.equal(redis.calls('extendLock'), 1)
  assert.equal(call.signal.aborted, false)

  call.resolve('v')
  assert.deepEqual(await pending, { value: 'v', source: 'fetch' })
  assert.equal(await peer.read('k'), null)
  assert.equal(await peer.lockState('k'), 'held')
  assert.deepEqual(events.labels(), ['error:lock_lost', 'fetch:miss:ok', 'get:fetch'])
})

test('a fetch that fails after losing its lock leaves the new owner lock', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, lockTtl: 0.1 })
  const err = new Error('db down')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await peer.holdLock('k')
  await tick(40)

  call.reject(err)
  await assert.rejects(pending, (e) => e === err)
  assert.equal(redis.calls('cooldownLock'), 0)
  assert.equal(await peer.lockState('k'), 'held')
  assert.deepEqual(events.labels(), ['error:lock_lost', 'fetch:miss:failed', 'get:failed'])
})

test('a commit that finds the lock taken reports lock_lost and returns the value', async (t) => {
  const { swr, peer, source, events } = setup(t)
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await peer.holdLock('k')
  call.resolve('v')
  assert.equal(await pending, 'v')
  assert.equal(await peer.read('k'), null)
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'error:lock_lost', 'get:fetch'])
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'lock_lost', key: 'k' }])
})

for (const { reply, settle } of [
  { reply: 'a lost-lock reply', settle: 'release' },
  { reply: 'a renewal error', settle: 'fail' },
] as const) {
  test(`${reply} arriving after the commit is not reported`, async (t) => {
    const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, lockTtl: 0.1 })
    const fetch = source(source.HOLD)
    const cache = swr.cache({ key: 'k', fetch })

    const pending = cache.get()
    const call = await fetch.held()
    const renewal = redis.pause('extendLock', 'before')
    await tick(40)
    assert.equal(redis.calls('extendLock'), 1)
    call.resolve('v')
    assert.equal(await pending, 'v')
    assert.equal(await peer.lockState('k'), 'free')

    renewal[settle]()
    await setImmediate()
    assert.equal(await peer.read('k'), 'v')
    assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch'])
  })
}

test('renewals keep a lock as long as fetchTimeout, so the cooldown swap succeeds', async (t) => {
  const { swr, peer, source, tick } = setup(t, {
    timers: true,
    lockTtl: 0.1,
    fetchTimeout: 0.1,
  })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const timedOut = assert.rejects(
    cache.get(),
    (e) => e instanceof SwrTimeoutError && e.phase === 'fetch',
  )
  await fetch.held()
  for (let ms = 0; ms < 100; ms += 20) await tick(20)
  await timedOut
  assert.equal(await peer.lockState('k'), 'cooldown')
})
