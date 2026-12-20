import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { isPending, setup } from './helpers/setup.ts'

const reason = new Error('caller left')

test('a pre-aborted get rejects before reading memory', async (t) => {
  const { swr, source, events } = setup(t, { memory: true })
  const cache = swr.cache({ key: 'k', fetch: source('v') })
  await cache.get()
  events.clear()

  await assert.rejects(
    cache.get(undefined, { signal: AbortSignal.abort(reason) }),
    (e) => e === reason,
  )
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during the initial read awaits the reply, then rejects', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  await peer.fresh('k', 'v')
  const read = redis.pause('get', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await read.entered
  controller.abort(reason)
  assert.equal(await isPending(pending), true)
  read.release()
  await assert.rejects(pending, (e) => e === reason)
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during a failing initial read rejects without reporting it', async (t) => {
  const { swr, redis, source, events } = setup(t)
  const read = redis.pause('get', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await read.entered
  controller.abort(reason)
  read.fail()
  await assert.rejects(pending, (e) => e === reason)
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during the initial lock acquire releases the lock', async (t) => {
  const tracked: Promise<unknown>[] = []
  const { swr, redis, peer, source, events } = setup(t, {
    waitUntil: (promise) => tracked.push(promise),
  })
  const acquire = redis.pause('acquireLock', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await acquire.entered
  controller.abort(reason)
  acquire.release()
  await assert.rejects(pending, (e) => e === reason)
  assert.equal(tracked.length, 1)
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during a lost acquire reply releases the lock instead of serving stale', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  await peer.stale('k', 'old')
  const acquire = redis.pause('acquireLock', 'after')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await acquire.entered
  controller.abort(reason)
  acquire.fail()
  await assert.rejects(pending, (e) => e === reason)
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('a failed release after an aborted acquire is reported', async (t) => {
  const { swr, redis, source, events } = setup(t)
  const releaseErr = new Error('release failed')
  const acquire = redis.pause('acquireLock', 'before')
  redis.fail('releaseLock', { err: releaseErr })
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await acquire.entered
  controller.abort(reason)
  acquire.release()
  await assert.rejects(pending, (e) => e === reason)
  await swr.drain()
  assert.deepEqual(events.labels().sort(), ['error:redis', 'get:failed'])
  assert.equal(events.errors()[0].err, releaseErr)
})

test('aborting a polling waiter leaves the other owner lock', async (t) => {
  const { swr, peer, source, events } = setup(t, { timers: true })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await setImmediate()
  controller.abort(reason)
  await assert.rejects(pending, (e) => e === reason)
  assert.equal(await peer.lockState('k'), 'held')
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during a successful poll rejects without reading the entry', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true })
  await peer.holdLock('k')
  const poll = redis.pause('waitSnapshot', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await tick(1)
  await poll.entered
  await peer.commit('k', 'v')
  controller.abort(reason)
  assert.equal(await isPending(pending), true)
  poll.release()
  await assert.rejects(pending, (e) => e === reason)
  assert.equal(redis.calls('get'), 1)
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during a failing poll rejects instead of serving stale', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  await peer.holdLock('k')
  const poll = redis.pause('waitSnapshot', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await tick(1)
  await poll.entered
  controller.abort(reason)
  poll.fail()
  await assert.rejects(pending, (e) => e === reason)
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('abort during a lock takeover releases the taken lock', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true })
  await peer.holdLock('k')
  const takeover = redis.pause('acquireLock', 'before', { skip: 1 })
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await setImmediate()
  await peer.releaseLock('k')
  await tick(1)
  await takeover.entered
  controller.abort(reason)
  takeover.release()
  await assert.rejects(pending, (e) => e === reason)
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('aborting a direct refresh aborts its fetch', async (t) => {
  const { swr, redis, source } = setup(t)
  redis.fail('set')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const controller = new AbortController()
  const pending = cache.refresh(undefined, { signal: controller.signal })
  const call = await fetch.held()
  controller.abort(reason)
  await assert.rejects(pending, (e) => e === reason)
  assert.equal(call.signal.aborted, true)
})

test('a caller waits on a refresh until it leaves, and the refresh still commits', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  const call = await fetch.held()
  await tick(1000)
  assert.equal(await isPending(pending), true)
  controller.abort(reason)
  await assert.rejects(pending, (e) => e === reason)
  assert.equal(call.signal.aborted, false)
  assert.equal(await peer.lockState('k'), 'held')

  call.resolve('v')
  await swr.drain()
  assert.equal(await peer.read('k'), 'v')
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['get:failed', 'fetch:miss:ok'])
})
