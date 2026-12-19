import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { SwrRedisError, SwrTimeoutError, SwrWriteBatch } from '../src/index.ts'
import { isPending, setup, valueAndSource } from './helpers/setup.ts'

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

for (const { name, fault } of [
  { name: 'a rejected commit', fault: 'fail' },
  { name: 'a lost commit reply', fault: 'loseReply' },
] as const) {
  test(`${name} sends no secondary write`, async (t) => {
    const { swr, redis, source } = setup(t, { memory: true })
    const cache = swr.cache({
      key: (id: string) => id,
      fetch: source(
        new SwrWriteBatch({ primary: 'p-new', secondary: [{ key: 'sec', value: 'sec-new' }] }),
      ),
    })
    await cache.set('sec', 'sec-old')
    redis[fault]('commitAndRelease')

    assert.deepEqual(await cache.getWithMeta('p'), { value: 'p-new', source: 'fetch' })
    assert.equal(redis.calls('set'), 0)
    assert.deepEqual(await valueAndSource(cache.getWithMeta('sec')), {
      value: 'sec-old',
      source: 'memory',
    })
  })
}

test('a lost secondary write reply is reported and evicts only that key', async (t) => {
  const { swr, redis, source, events } = setup(t, { memory: true })
  const err = new Error('redis down')
  const cache = swr.cache({
    key: (id: string) => id,
    fetch: source(
      new SwrWriteBatch({
        primary: 'p',
        secondary: [
          { key: 's1', value: 's1-new' },
          { key: 's2', value: 's2-new' },
        ],
      }),
    ),
  })
  await cache.set('s1', 's1-old')
  await cache.set('s2', 's2-old')
  redis.loseReply('set', { key: 's1', err })

  assert.deepEqual(await valueAndSource(cache.getWithMeta('p')), { value: 'p', source: 'fetch' })
  assert.deepEqual(events.labels(), ['fetch:miss:ok', 'error:redis', 'get:fetch'])
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 's1', err }])
  assert.equal((await cache.getWithMeta('p')).source, 'memory')
  assert.deepEqual(await valueAndSource(cache.getWithMeta('s2')), {
    value: 's2-new',
    source: 'memory',
  })
  assert.deepEqual(await valueAndSource(cache.getWithMeta('s1')), {
    value: 's1-new',
    source: 'redis',
  })
})

test('a failed set rejects under protect-source and evicts memory', async (t) => {
  const { swr, redis, source, events } = setup(t, {
    memory: true,
    failureStrategy: 'protect-source',
  })
  const err = new Error('redis down')
  const cache = swr.cache({ key: 'k', fetch: source() })
  await cache.set(undefined, 'old')
  redis.fail('setAndClearLock', { err })

  await assert.rejects(cache.set(undefined, 'new'), {
    name: 'SwrRedisError',
    message: 'SWR Redis error for key "k": redis down',
    key: 'k',
    keys: ['k'],
    cause: err,
  })
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 'k', err }])
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'old', source: 'redis' })
})

test('a failed set resolves under availability and evicts memory', async (t) => {
  const { swr, redis, source } = setup(t, { memory: true })
  const cache = swr.cache({ key: 'k', fetch: source() })
  await cache.set(undefined, 'old')
  redis.fail('setAndClearLock')

  await cache.set(undefined, 'new')
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'old', source: 'redis' })
})

test('a failed invalidate rejects under protect-source and evicts memory', async (t) => {
  const { swr, redis, source, events } = setup(t, {
    memory: true,
    failureStrategy: 'protect-source',
  })
  const err = new Error('redis down')
  const cache = swr.cache({ key: 'k', fetch: source() })
  await cache.set(undefined, 'old')
  redis.fail('unlink', { err })

  await assert.rejects(cache.invalidate(), {
    name: 'SwrRedisError',
    message: 'SWR Redis error for key "k": redis down',
    key: 'k',
    keys: ['k'],
    cause: err,
  })
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 'k', err }])
  assert.deepEqual(await valueAndSource(cache.getWithMeta()), { value: 'old', source: 'redis' })
})

test('a failed invalidateKeys rejects under protect-source and evicts memory', async (t) => {
  const { swr, redis, source, events } = setup(t, {
    memory: true,
    failureStrategy: 'protect-source',
  })
  const err = new Error('redis down')
  const keys = ['a', 'b', 'c']
  const cache = swr.cache({ key: (id: string) => id, fetch: source() })
  for (const key of keys) await cache.set(key, `old-${key}`)
  redis.fail('unlink', { err })

  await assert.rejects(swr.invalidateKeys(keys), {
    name: 'SwrRedisError',
    message: 'SWR Redis error for 3 keys ("a", ...): redis down',
    key: 'a',
    keys,
    cause: err,
  })
  assert.deepEqual(
    events.errors(),
    keys.map((key) => ({ type: 'error', reason: 'redis', key, err })),
  )
  for (const key of keys) {
    assert.deepEqual(await valueAndSource(cache.getWithMeta(key)), {
      value: `old-${key}`,
      source: 'redis',
    })
  }
})

test('invalidateKeys unlinks each key and reports only the one that failed', async (t) => {
  const { swr, redis, peer, events } = setup(t)
  const err = new Error('redis down')
  for (const key of ['a', 'b', 'c']) await peer.fresh(key, key)
  await peer.cooldown('a')
  redis.fail('unlink', { key: 'b', err })

  await swr.invalidateKeys(['a', 'b', 'c'])
  assert.equal(redis.calls('unlink'), 3)
  assert.deepEqual(await Promise.all(['a', 'b', 'c'].map((key) => peer.read(key))), [
    null,
    'b',
    null,
  ])
  // The lock key goes with the data key.
  assert.equal(await peer.lockState('a'), 'free')
  assert.deepEqual(events.errors(), [{ type: 'error', reason: 'redis', key: 'b', err }])
})

test('invalidateKeys with no keys resolves without calling Redis', async (t) => {
  const { swr, redis } = setup(t, { failureStrategy: 'protect-source' })
  redis.fail('unlink')

  await swr.invalidateKeys([])
  assert.equal(redis.calls('unlink'), 0)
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
