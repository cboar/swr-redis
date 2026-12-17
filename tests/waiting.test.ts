import test from 'node:test'
import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import { setImmediate } from 'node:timers/promises'
import { SwrTimeoutError } from '../src/index.ts'
import { pollDelayMs } from '../src/timing.ts'
import { isPending, setup, valueAndSource } from './helpers/setup.ts'

test('pollDelayMs adds up to 30% jitter and stays within the remaining wait', (t) => {
  let random = 0
  t.mock.method(Math, 'random', () => random)
  assert.equal(pollDelayMs(100, 1000, 0), 100)
  random = 0.999999
  assert.equal(pollDelayMs(100, 1000, 0), 130)
  assert.equal(pollDelayMs(100, 1000, 950), 50)
  assert.equal(pollDelayMs(100, 1000, 1200), 1)
})

test('a cold waiter reads the value the winner commits', async (t) => {
  const { swr, peer, source, tick } = setup(t, { timers: true })
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const winner = cache.getWithMeta()
  const call = await fetch.held()
  const waiter = cache.getWithMeta()
  await setImmediate()
  call.resolve('v')
  await tick(1)
  assert.equal((await winner).source, 'fetch')
  assert.deepEqual(await valueAndSource(waiter), { value: 'v', source: 'redis' })
  assert.equal(await peer.lockState('k'), 'free')
})

test('a cold waiter polls the header once per interval and reads the value once', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, {
    timers: true,
    pollInterval: 0.01,
  })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await tick(9)
  assert.equal(redis.calls('waitSnapshot'), 0)
  await tick(1)
  assert.equal(redis.calls('waitSnapshot'), 1)
  await tick(10)
  assert.equal(redis.calls('waitSnapshot'), 2)
  assert.equal(redis.calls('get'), 1)

  await peer.commit('k', 'v')
  await tick(10)
  assert.equal(await pending, 'v')
  assert.equal(redis.calls('waitSnapshot'), 3)
  assert.equal(redis.calls('get'), 2)
  assert.equal(redis.calls('acquireLock'), 1)
  assert.deepEqual(events.labels(), ['get:redis'])
})

test('a cold waiter accepts a value that went stale before its poll', async (t) => {
  const { swr, source, tick } = setup(t, {
    timers: true,
    pollInterval: 0.1,
    ttl: 0.05,
    stale: 10,
  })
  const fetch = source(source.HOLD, 'refetched')
  const cache = swr.cache({ key: 'k', fetch })

  const winner = cache.get()
  const call = await fetch.held()
  const waiter = cache.getWithMeta()
  await setImmediate()
  call.resolve('v')
  assert.equal(await winner, 'v')
  await tick(100)
  assert.deepEqual(await valueAndSource(waiter), { value: 'v', source: 'redis' })
  assert.equal(fetch.calls, 1)
})

test('a waiter takes over an expired lock and fetches once', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  const pending = cache.getWithMeta()
  await tick(5000)
  assert.equal((await pending).source, 'fetch')
  assert.equal(await peer.lockState('k'), 'free')
  assert.equal(await peer.read('k'), 'v')
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch'])
})

test('a Redis error during a lock takeover falls back to a direct fetch', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true })
  await peer.holdLock('k')
  redis.fail('acquireLock', { skip: 1, once: true })
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  const pending = cache.getWithMeta()
  await setImmediate()
  await peer.releaseLock('k')
  await tick(1)
  assert.deepEqual(await pending, { value: 'v', source: 'direct' })
  assert.deepEqual(events.labels(), ['error:redis', 'fetch:miss:direct:ok', 'get:direct'])
})

test('a cold waiter gives up at the waiting limit', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true, fetchTimeout: 0.03 })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const timedOut = assert.rejects(
    cache.get(),
    (e) => e instanceof SwrTimeoutError && e.phase === 'wait',
  )
  await tick(29)
  assert.equal(await isPending(timedOut), true)
  await tick(1)
  assert.equal(await isPending(timedOut), false)
  await timedOut
  assert.equal(await peer.lockState('k'), 'held')
  assert.deepEqual(events.labels(), ['get:failed'])
})

test('cold waiters poll through a cooldown, then one fetches for both', async (t) => {
  const { swr, peer, source, tick } = setup(t, { timers: true, pollInterval: 0.01 })
  await peer.cooldown('k')
  const fetch = source('v')
  const cache = swr.cache({ key: 'k', fetch })

  const both = Promise.all([cache.get(), cache.get()])
  await tick(990)
  assert.equal(fetch.calls, 0)
  await tick(10)
  await tick(10)
  assert.deepEqual(await both, ['v', 'v'])
})

test('a stale waiter with staleWait waits for the winner commit', async (t) => {
  const { swr, peer, source, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const winner = cache.get()
  const call = await fetch.held()
  const waiter = cache.get()
  await setImmediate()
  call.resolve('new')
  await tick(1)
  assert.deepEqual(await Promise.all([winner, waiter]), ['new', 'new'])
})

test('a stale waiter polls only the header while the entry is still stale', async (t) => {
  const { swr, redis, peer, source, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await tick(1)
  await tick(1)
  assert.equal(redis.calls('waitSnapshot'), 2)
  assert.equal(redis.calls('get'), 1)

  await peer.commit('k', 'new')
  await tick(1)
  assert.equal(await pending, 'new')
  assert.equal(redis.calls('get'), 2)
})

test('a stale waiter returns stale once it sees a cooldown', async (t) => {
  const { swr, peer, source, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await setImmediate()
  await peer.cooldown('k')
  await tick(1)
  assert.equal(await pending, 'old')
})

for (const { limit, options } of [
  { limit: 'staleWait', options: { staleWait: 0.04 } },
  { limit: 'the waiting limit', options: { staleWait: Infinity, fetchTimeout: 0.04 } },
]) {
  test(`a stale waiter returns stale when ${limit} ends`, async (t) => {
    const { swr, peer, source, events, tick } = setup(t, {
      timers: true,
      pollInterval: 1,
      ...options,
    })
    await peer.stale('k', 'old')
    await peer.holdLock('k')
    const cache = swr.cache({ key: 'k', fetch: source() })

    const pending = cache.get()
    await tick(39)
    assert.equal(await isPending(pending), true)
    await tick(1)
    assert.equal(await isPending(pending), false)
    assert.equal(await pending, 'old')
    assert.equal(await peer.lockState('k'), 'held')
    assert.deepEqual(events.labels(), ['get:redis:stale'])
  })
}

test('a stale poll ignores an entry whose freshness ends at the poll', async (t) => {
  const { swr, redis, peer, source, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  await peer.holdLock('k')
  const poll = redis.pause('waitSnapshot', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await tick(1)
  await poll.entered
  await peer.fresh('k', 'new', { freshUntilMs: Date.now() })
  await peer.releaseLock('k')
  poll.release()
  assert.equal(await pending, 'old')
})

test('a stale waiter keeps a cached undefined when the lock frees', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', undefined)
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await setImmediate()
  await peer.releaseLock('k')
  await tick(1)
  assert.equal(await pending, undefined)
  assert.deepEqual(events.labels(), ['get:redis:stale'])
})

test('a waiter whose stale snapshot expires continues as a cold waiter', async (t) => {
  const { swr, peer, source, events, tick } = setup(t, {
    timers: true,
    staleWait: 10,
    pollInterval: 0.01,
  })
  await peer.stale('k', 'old', { expiresAtMs: 1100 })
  await peer.holdLock('k')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.getWithMeta()
  await tick(100)
  await peer.releaseLock('k')
  await tick(10)
  const call = await fetch.held()
  assert.equal(await isPending(pending), true)
  call.resolve('new')
  assert.deepEqual(await valueAndSource(pending), { value: 'new', source: 'fetch' })
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'get:fetch'])
})

for (const waiter of ['cold', 'stale']) {
  test(`a ${waiter} waiter polls again when the entry vanishes before its read`, async (t) => {
    const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, staleWait: 10 })
    if (waiter === 'stale') await peer.stale('k', 'old')
    await peer.holdLock('k')
    const cache = swr.cache({ key: 'k', fetch: source() })

    const pending = cache.get()
    await setImmediate()
    await peer.commit('k', 'first')
    const read = redis.pause('get', 'before')
    await tick(1)
    await read.entered
    await peer.invalidate('k')
    read.release()
    await setImmediate()
    await peer.holdLock('k')
    await peer.commit('k', 'second')
    await tick(1)
    assert.equal(await pending, 'second')
    assert.equal(redis.calls('acquireLock'), 1)
    assert.deepEqual(events.labels(), ['get:redis'])
  })
}

test('a waiter renews the maxTtl bound from when its value read was sent', async (t) => {
  const { swr, redis, peer, source, tick } = setup(t, { timers: true, memory: { maxTtl: 2 } })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  const poll = redis.pause('waitSnapshot', 'before')
  await tick(1)
  await poll.entered
  await peer.fresh('k', 'v', {
    freshUntilMs: Date.now() + 10_000,
    expiresAtMs: Date.now() + 20_000,
  })
  await tick(1500)
  poll.release()
  assert.equal(await pending, 'v')

  await tick(1999)
  assert.equal((await cache.getWithMeta()).source, 'memory')
  await tick(1)
  assert.equal((await cache.getWithMeta()).source, 'redis')
})

test('an abort wakes a poll sleep even when another listener stops propagation', async (t) => {
  const { swr, peer, source, tick } = setup(t, { timers: true, pollInterval: 0.1 })
  await peer.holdLock('k')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const controller = new AbortController()
  const { signal } = controller
  // Registered first, so it runs before the poll sleep's listener.
  signal.addEventListener('abort', (event) => event.stopImmediatePropagation())
  const pending = cache.get(undefined, { signal })
  // A normal wake disposes of its listener before the next sleep registers another.
  await tick(200)
  assert.equal(getEventListeners(signal, 'abort').length, 2)

  const reason = new Error('caller left')
  controller.abort(reason)
  assert.equal(await isPending(pending), false)
  await assert.rejects(pending, (e) => e === reason)
})
