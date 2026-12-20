import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrTimeoutError } from '../src/index.ts'
import { setup, valueAndSource } from './helpers/setup.ts'

test('cold fetch failure rethrows and starts a cooldown', async (t) => {
  const { swr, peer, source, events } = setup(t)
  const err = new Error('db down')
  const cache = swr.cache({ key: 'k', fetch: source(err) })

  await assert.rejects(cache.get(), (e) => e === err)
  assert.equal(await peer.lockState('k'), 'cooldown')
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'get:failed'])
})

test('a failed cooldown swap is reported and the fetch error still rethrows', async (t) => {
  const { swr, redis, source, events } = setup(t)
  const fetchErr = new Error('db down')
  const swapErr = new Error('redis down')
  redis.fail('cooldownLock', { err: swapErr })
  const cache = swr.cache({ key: 'k', fetch: source(fetchErr) })

  await assert.rejects(cache.get(), (e) => e === fetchErr)
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'error:redis', 'get:failed'])
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 'k', err: swapErr }])
})

test('the cooldown lasts failureCooldown from the failure, not the fetch start', async (t) => {
  const { swr, peer, source, tick } = setup(t, { failureCooldown: 1 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await tick(1500)
  call.reject(new Error('db down'))
  await assert.rejects(pending)
  await tick(900)
  assert.equal(await peer.lockState('k'), 'cooldown')
  await tick(100)
  assert.equal(await peer.lockState('k'), 'free')
})

test('failureCooldown 0 releases the lock so the next call fetches at once', async (t) => {
  const { swr, peer, source } = setup(t, { failureCooldown: 0 })
  const err = new Error('db down')
  const cache = swr.cache({ key: 'k', fetch: source(err, 'v') })

  await assert.rejects(cache.get(), (e) => e === err)
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.equal(await cache.get(), 'v')
})

test('set() clears an active cooldown', async (t) => {
  const { swr, peer, source } = setup(t)
  const cache = swr.cache({ key: 'k', fetch: source() })
  await peer.cooldown('k')

  await cache.set(undefined, 'v')
  assert.equal(await peer.lockState('k'), 'free')
  assert.equal(await cache.get(), 'v')
})

test('invalidate() clears an active cooldown', async (t) => {
  const { swr, peer, source } = setup(t)
  const cache = swr.cache({ key: 'k', fetch: source('v') })
  await peer.cooldown('k')

  await cache.invalidate()
  assert.equal(await peer.lockState('k'), 'free')
  assert.equal(await cache.get(), 'v')
})

test('a set() racing the cooldown swap leaves no marker', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  const err = new Error('db down')
  const swap = redis.pause('cooldownLock', 'before')
  const cache = swr.cache({ key: 'k', fetch: source(err) })

  const pending = cache.get()
  await swap.entered
  await cache.set(undefined, 'v')
  swap.release()
  await assert.rejects(pending, (e) => e === err)
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'get:failed'])
  assert.equal(await cache.get(), 'v')
})

test('a hung cold fetch times out, aborts its signal and cools down', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true, fetchTimeout: 1 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const timedOut = assert.rejects(
    cache.get(),
    (e) => e instanceof SwrTimeoutError && e.phase === 'fetch',
  )
  const call = await fetch.held()
  await tick(1000)
  await timedOut
  assert.ok(call.signal.reason instanceof SwrTimeoutError)
  assert.equal(await peer.lockState('k'), 'cooldown')
  assert.deepEqual(events.labels(), ['fetch:miss:failed', 'get:failed'])

  call.resolve('late')
  await setImmediate()
  assert.equal(await peer.read('k'), null)
})

test('a timed-out stale refresh serves stale without asking isFatal', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, {
    timers: true,
    fetchTimeout: 1,
    runtime: 'serverless',
    isFatal: () => true,
  })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.getWithMeta()
  await fetch.held()
  await tick(1000)
  assert.deepEqual(await valueAndSource(pending), { value: 'old', source: 'redis' })
  assert.equal(await peer.lockState('k'), 'cooldown')
  assert.deepEqual(events.labels(), ['fetch:stale:failed', 'get:redis:stale'])
})

test('a stale refresh failing after the snapshot expired rethrows', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { runtime: 'serverless' })
  const err = new Error('db down')
  await peer.stale('k', 'old', { expiresAtMs: 2000 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await tick(1000)
  call.reject(err)
  await assert.rejects(pending, (e) => e === err)
  assert.deepEqual(events.labels(), ['fetch:stale:failed', 'get:failed'])
})

test('a throwing isFatal rejects a waiting stale caller with its own error', async (t) => {
  const thrown = new Error('isFatal failed')
  const { swr, peer, source, events } = setup(t, {
    runtime: 'serverless',
    isFatal: () => {
      throw thrown
    },
  })
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source(new Error('db down')) })

  await assert.rejects(cache.get(), (e) => e === thrown)
  assert.deepEqual(events.labels(), ['fetch:stale:failed', 'get:failed'])
})

test('a detached refresh failure cools down without calling isFatal', async (t) => {
  const tracked: Promise<unknown>[] = []
  let isFatalCalls = 0
  const { swr, peer, source } = setup(t, {
    isFatal: () => {
      isFatalCalls++
      return true
    },
    waitUntil: (promise) => tracked.push(promise),
  })
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source(new Error('db down')) })

  assert.equal(await cache.get(), 'old')
  assert.equal(tracked.length, 1)
  await tracked[0]
  assert.equal(await peer.lockState('k'), 'cooldown')
  assert.equal(isFatalCalls, 0)
})
