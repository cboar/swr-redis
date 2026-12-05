import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrTimeoutError, SwrValidationError } from '../src/index.ts'
import { isPending, setup } from './helpers/setup.ts'

test('staleWait 0 returns stale even when the refresh settles at once', async (t) => {
  const { swr, peer, source } = setup(t)
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source('new') })

  const { value, source: from } = await cache.getWithMeta()
  assert.deepEqual({ value, from }, { value: 'old', from: 'redis' })
  await swr.drain()
  assert.equal(await peer.read('k'), 'new')
})

test('an entry read at its freshUntilMs is served stale and refreshed', async (t) => {
  const { swr, peer, source, events } = setup(t)
  await peer.stale('k', 'old', { freshUntilMs: Date.now() })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  assert.equal(await cache.get(), 'old')
  assert.deepEqual(events.labels(), ['get:redis:stale'])
  await setImmediate()
  assert.equal(fetch.calls, 1)
})

test('a background refresh ignores the caller signal and is tracked', async (t) => {
  const tracked: Promise<unknown>[] = []
  const { swr, peer, source } = setup(t, { waitUntil: (promise) => tracked.push(promise) })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  const call = await fetch.held()
  assert.equal(await isPending(pending), false)
  assert.equal(await pending, 'old')
  controller.abort()
  assert.equal(call.signal.aborted, false)
  assert.equal(tracked.length, 1)
  assert.equal(await cache.get(), 'old')
  assert.equal(await isPending(swr.drain()), true)

  call.resolve('new')
  await swr.drain()
  assert.equal(await cache.get(), 'new')
})

test('a failed background refresh keeps the stale entry and cools down', async (t) => {
  const { swr, peer, source, events } = setup(t)
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  assert.equal(await cache.get(), 'old')
  const call = await fetch.held()
  assert.equal(await peer.lockState('k'), 'held')
  call.reject(new Error('db down'))
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'cooldown')
  assert.equal(await peer.read('k'), 'old')
  assert.equal(await cache.get(), 'old')
  assert.deepEqual(events.labels(), ['get:redis:stale', 'fetch:stale:failed', 'get:redis:stale'])
})

test('a refresh within a per-call staleWait returns the fetched value', async (t) => {
  // The client default of 0 would return stale at once.
  const { swr, peer, source } = setup(t, { timers: true })
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source('new') })

  const { value, source: from } = await cache.getWithMeta(undefined, { staleWait: 0.5 })
  assert.deepEqual({ value, from }, { value: 'new', from: 'fetch' })
})

test('a refresh slower than staleWait returns stale and keeps refreshing', async (t) => {
  const { swr, peer, source, tick } = setup(t, { timers: true, staleWait: 0.5 })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.getWithMeta()
  const call = await fetch.held()
  await tick(499)
  assert.equal(await isPending(pending), true)
  await tick(1)
  const { value, source: from } = await pending
  assert.deepEqual({ value, from }, { value: 'old', from: 'redis' })
  assert.equal(await isPending(swr.drain()), true)
  call.resolve('new')
  await swr.drain()
  assert.equal(await peer.read('k'), 'new')
})

test('a slow commit reply returns stale while drain and waitUntil wait', async (t) => {
  const tracked: Promise<unknown>[] = []
  const { swr, redis, peer, source, tick } = setup(t, {
    timers: true,
    staleWait: 0.5,
    waitUntil: (promise) => tracked.push(promise),
  })
  await peer.stale('k', 'old')
  const commit = redis.pause('commitAndRelease', 'after')
  const cache = swr.cache({ key: 'k', fetch: source('new') })

  const pending = cache.get()
  await commit.entered
  await tick(500)
  assert.equal(await pending, 'old')
  assert.equal(await isPending(swr.drain()), true)
  assert.equal(await isPending(tracked[0]), true)
  commit.release()
  await swr.drain()
  assert.equal(await cache.get(), 'new')
})

test('serverless without waitUntil ignores staleWait and waits for its refresh', async (t) => {
  const { swr, peer, source, tick } = setup(t, {
    timers: true,
    runtime: 'serverless',
    staleWait: 0.5,
  })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.getWithMeta()
  const call = await fetch.held()
  await tick(500)
  assert.equal(await isPending(pending), true)
  call.resolve('new')
  const { value, source: from } = await pending
  assert.deepEqual({ value, from }, { value: 'new', from: 'fetch' })
})

test('serverless with waitUntil honours staleWait', async (t) => {
  const tracked: Promise<unknown>[] = []
  const { swr, peer, source, tick } = setup(t, {
    timers: true,
    runtime: 'serverless',
    staleWait: 0.5,
    waitUntil: (promise) => tracked.push(promise),
  })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.get()
  const call = await fetch.held()
  await tick(500)
  assert.equal(await pending, 'old')
  assert.equal(await isPending(tracked[0]), true)
  call.resolve('new')
  await tracked[0]
  assert.equal(await peer.read('k'), 'new')
})

test('a per-get waitUntil replaces the client hook for that call', async (t) => {
  const clientTracked: Promise<unknown>[] = []
  const getTracked: Promise<unknown>[] = []
  const { swr, peer, source } = setup(t, { waitUntil: (promise) => clientTracked.push(promise) })
  await peer.stale('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source('new') })

  assert.equal(await cache.get(undefined, { waitUntil: (p) => getTracked.push(p) }), 'old')
  assert.equal(getTracked.length, 1)
  assert.equal(clientTracked.length, 0)
})

test('a winner whose stale snapshot expires during staleWait waits for its refresh', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true, staleWait: 0.5 })
  await peer.stale('k', 'old', { expiresAtMs: 1100 })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.getWithMeta()
  const call = await fetch.held()
  await tick(500)
  assert.equal(await isPending(pending), true)
  call.resolve('new')
  const { value, source: from } = await pending
  assert.deepEqual({ value, from }, { value: 'new', from: 'fetch' })
  assert.deepEqual(events.labels(), ['fetch:stale:ok', 'get:fetch'])
})

test('a stale caller returns stale at once during a cooldown', async (t) => {
  const { swr, redis, peer, source, events } = setup(t, { staleWait: Infinity })
  await peer.stale('k', 'old')
  await peer.cooldown('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  assert.equal(await cache.get(), 'old')
  assert.equal(redis.calls('waitSnapshot'), 0)
  assert.deepEqual(events.labels(), ['get:redis:stale'])
})

for (const { name, err, isFatal } of [
  { name: 'a plain error', err: new Error('db down'), isFatal: () => false },
  { name: 'a nested SwrTimeoutError', err: new SwrTimeoutError('nested', 5, 'fetch') },
]) {
  test(`${name} from a refresh serves stale to the waiting winner`, async (t) => {
    const { swr, peer, source, events } = setup(t, { staleWait: 10, isFatal })
    await peer.stale('k', 'old')
    const cache = swr.cache({ key: 'k', fetch: source(err) })

    assert.equal(await cache.get(), 'old')
    assert.equal(await peer.lockState('k'), 'cooldown')
    assert.deepEqual(events.labels(), ['fetch:stale:failed', 'get:redis:stale'])
  })
}

for (const { name, err, isFatal } of [
  {
    name: 'an error isFatal matches',
    err: new RangeError('schema mismatch'),
    isFatal: (e: unknown) => e instanceof RangeError,
  },
  {
    name: 'a SwrCacheError',
    err: new SwrValidationError('contract violation'),
    isFatal: () => false,
  },
]) {
  test(`${name} from a refresh rejects the waiting winner`, async (t) => {
    const { swr, peer, source, events } = setup(t, { staleWait: 10, isFatal })
    await peer.stale('k', 'old')
    const cache = swr.cache({ key: 'k', fetch: source(err) })

    await assert.rejects(cache.get(), (e) => e === err)
    assert.equal(await peer.read('k'), 'old')
    assert.equal(await peer.lockState('k'), 'cooldown')
    assert.deepEqual(events.labels(), ['fetch:stale:failed', 'get:failed'])
  })
}
