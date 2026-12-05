import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrRedisError, SwrTimeoutError } from '../src/index.ts'
import { isPending, setup } from './helpers/setup.ts'

test('a cold read error under availability fetches directly without caching', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  const err = new Error('redis down')
  redis.fail('get', { err })
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  assert.deepEqual(await cache.getWithMeta(), { value: 'v', source: 'direct' })
  assert.deepEqual(events.labels(), ['error:redis', 'fetch:miss:direct:ok', 'get:direct'])
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 'k', err }])
  assert.equal(await peer.read('k'), null)
})

test('a cold read error under protect-source rejects without fetching', async (t) => {
  const { swr, redis, source, events } = setup(t, { failureStrategy: 'protect-source' })
  const err = new Error('redis down')
  redis.fail('get', { err })
  const cache = swr.cache({ key: 'k', fetch: source() })

  await assert.rejects(
    cache.get(),
    (e) => e instanceof SwrRedisError && e.key === 'k' && e.cause === err,
  )
  assert.deepEqual(events.labels(), ['error:redis', 'get:failed'])
})

test('a lost acquire reply falls back without waiting for the lock release', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  redis.loseReply('acquireLock')
  const release = redis.pause('releaseLock', 'before')
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  assert.deepEqual(await cache.getWithMeta(), { value: 'v', source: 'direct' })
  assert.equal(await peer.lockState('k'), 'held')
  release.release()
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['error:redis', 'fetch:miss:direct:ok', 'get:direct'])
})

test('a cold poll error falls back to a direct fetch', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true })
  await peer.holdLock('k')
  redis.fail('waitSnapshot')
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  const pending = cache.getWithMeta()
  await tick(1)
  assert.deepEqual(await pending, { value: 'v', source: 'direct' })
  assert.deepEqual(events.labels(), ['error:redis', 'fetch:miss:direct:ok', 'get:direct'])
})

test('a stale acquire error serves stale under protect-source', async (t) => {
  const { swr, redis, peer, source, events } = setup(t, { failureStrategy: 'protect-source' })
  const err = new Error('redis down')
  await peer.stale('k', 'old')
  redis.loseReply('acquireLock', { err })
  const cache = swr.cache({ key: 'k', fetch: source() })

  assert.equal(await cache.get(), 'old')
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['error:redis', 'get:redis:stale'])
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 'k', err }])
})

test('a stale poll error serves stale and leaves the other owner lock', async (t) => {
  const { swr, redis, peer, source, events, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old')
  await peer.holdLock('k')
  redis.fail('waitSnapshot')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await tick(1)
  assert.equal(await pending, 'old')
  assert.equal(await peer.lockState('k'), 'held')
  assert.deepEqual(events.labels(), ['error:redis', 'get:redis:stale'])
})

test('a poll error after the stale snapshot expired does not serve it', async (t) => {
  const { swr, redis, peer, source, tick } = setup(t, { timers: true, staleWait: 10 })
  await peer.stale('k', 'old', { expiresAtMs: 1005 })
  await peer.holdLock('k')
  redis.fail('waitSnapshot')
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  const pending = cache.getWithMeta()
  await tick(5)
  assert.deepEqual(await pending, { value: 'v', source: 'direct' })
})

test('an expired snapshot cannot mask an acquire error', async (t) => {
  const { swr, redis, peer, source, tick } = setup(t, { failureStrategy: 'protect-source' })
  await peer.stale('k', 'old', { expiresAtMs: 2000 })
  const acquire = redis.pause('acquireLock', 'before')
  const cache = swr.cache({ key: 'k', fetch: source() })

  const pending = cache.get()
  await acquire.entered
  await tick(1000)
  acquire.fail()
  await assert.rejects(pending, SwrRedisError)
})

test('a failed commit returns the value under protect-source', async (t) => {
  const { swr, redis, peer, source, events } = setup(t, { failureStrategy: 'protect-source' })
  redis.fail('commitAndRelease')
  const release = redis.pause('releaseLock', 'before')
  const cache = swr.cache({ key: 'k', fetch: source('v') })

  assert.equal(await cache.get(), 'v')
  const drained = swr.drain()
  assert.equal(await isPending(drained), true)
  release.release()
  await drained
  assert.equal(await peer.lockState('k'), 'free')
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'error:redis', 'get:fetch'])
})

test('direct fallbacks share one fetch per key and cache instance', async (t) => {
  const { swr, redis, source, events } = setup(t)
  redis.fail('get')
  const fetch = source(source.HOLD, source.HOLD)
  const otherFetch = source(source.HOLD)
  const cache = swr.cache({ key: (id: string) => id, fetch })
  const other = swr.cache({ key: (id: string) => id, fetch: otherFetch })

  const results = Promise.all([cache.get('a'), cache.get('a'), cache.get('b'), other.get('a')])
  ;(await fetch.held()).resolve({ id: 'a' })
  ;(await fetch.held()).resolve({ id: 'b' })
  ;(await otherFetch.held()).resolve({ id: 'a' })
  const [a, sameA, b, otherA] = await results
  assert.deepEqual([a, b, otherA], [{ id: 'a' }, { id: 'b' }, { id: 'a' }])
  assert.equal(sameA, a)
  assert.notEqual(otherA, a)
  const fetchLabels = events.labels().filter((label) => label.startsWith('fetch:'))
  assert.deepEqual(fetchLabels, Array(3).fill('fetch:miss:direct:ok'))
})

test('a direct fallback whose fetch times out rejects', async (t) => {
  const { swr, redis, source, tick } = setup(t, { timers: true, fetchTimeout: 1 })
  redis.fail('get')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const timedOut = assert.rejects(
    cache.get(),
    (e) => e instanceof SwrTimeoutError && e.phase === 'fetch',
  )
  await fetch.held()
  await tick(1000)
  await timedOut
})

test('a later direct fallback starts a new fetch', async (t) => {
  const { swr, redis, source } = setup(t)
  redis.fail('get')
  const cache = swr.cache({ key: 'k', fetch: source('v1', 'v2') })

  assert.equal(await cache.get(), 'v1')
  assert.equal(await cache.get(), 'v2')
})

test('a direct fetch left by every caller is aborted and skips the codec', async (t) => {
  const { swr, redis, source } = setup(t)
  redis.fail('get')
  let codecCalls = 0
  const codec = {
    encode: (value: string) => (codecCalls++, Buffer.from(value)),
    decode: (bytes: Uint8Array) => (codecCalls++, Buffer.from(bytes).toString()),
  }
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', codec, fetch })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  const call = await fetch.held()
  controller.abort(new Error('left'))
  await assert.rejects(pending, { message: 'left' })
  assert.equal(call.signal.aborted, true)
  call.resolve('late')
  await setImmediate()
  assert.equal(codecCalls, 0)
})

test('an abandoned direct fetch that never settles reports one timeout', async (t) => {
  const { swr, redis, source, events, tick } = setup(t, { timers: true, fetchTimeout: 5 })
  redis.fail('get')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const controller = new AbortController()
  const pending = cache.get(undefined, { signal: controller.signal })
  await fetch.held()
  controller.abort(new Error('left'))
  await assert.rejects(pending, { message: 'left' })
  assert.deepEqual(events.labels(), ['error:redis', 'get:failed'])
  await tick(5000)
  assert.deepEqual(events.labels(), ['error:redis', 'get:failed', 'fetch:miss:direct:failed'])
})

test('a late failure of an abandoned direct fetch keeps its replacement shared', async (t) => {
  const { swr, redis, source, events } = setup(t)
  redis.fail('get')
  const fetch = source(source.HOLD, source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const a = new AbortController()
  const b = new AbortController()
  const first = cache.get(undefined, { signal: a.signal })
  const second = cache.get(undefined, { signal: b.signal })
  const abandoned = await fetch.held()
  a.abort(new Error('a left'))
  await assert.rejects(first, { message: 'a left' })
  assert.equal(abandoned.signal.aborted, false)
  b.abort(new Error('b left'))
  await assert.rejects(second, { message: 'b left' })
  assert.equal(abandoned.signal.aborted, true)

  const replacement = cache.getWithMeta()
  const call = await fetch.held()
  abandoned.reject(new Error('late failure'))
  await setImmediate()
  const joined = cache.getWithMeta()
  call.resolve('v')
  assert.deepEqual(await Promise.all([replacement, joined]), [
    { value: 'v', source: 'direct' },
    { value: 'v', source: 'direct' },
  ])
  const fetchLabels = events.labels().filter((label) => label.startsWith('fetch:'))
  assert.deepEqual(fetchLabels, ['fetch:miss:direct:failed', 'fetch:miss:direct:ok'])
})
