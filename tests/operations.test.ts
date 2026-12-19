import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrRedisError } from '../src/index.ts'
import { setup, valueAndSource } from './helpers/setup.ts'

test('peek returns undefined for a missing or stale entry without fetching', async (t) => {
  const { swr, peer, source, events } = setup(t)
  await peer.stale('old', 'v')
  const cache = swr.cache({
    key: (id: string) => id,
    codec: {
      encode: () => assert.fail('peek does not encode'),
      decode: () => assert.fail('stale entry was decoded'),
    },
    fetch: source(),
  })

  assert.equal(await cache.peek('missing'), undefined)
  assert.equal(await cache.peek('old'), undefined)
  assert.deepEqual(events.labels(), [])
})

test('peek returns a cached null from Redis, then from memory without a command', async (t) => {
  const { swr, redis, peer, source } = setup(t, { memory: true })
  await peer.fresh('k', null)
  const cache = swr.cache({ key: 'k', fetch: source() })
  const timing = { cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 6000 }

  assert.deepEqual(await cache.peek(), { value: null, source: 'redis', timing })
  assert.deepEqual(await cache.peek(), { value: null, source: 'memory', timing })
  assert.equal(redis.calls('get'), 1)
})

test('a peek read error returns undefined under availability', async (t) => {
  const { swr, redis, source, events } = setup(t)
  redis.fail('get')
  const cache = swr.cache({ key: 'k', fetch: source() })

  assert.equal(await cache.peek(), undefined)
  assert.deepEqual(events.labels(), ['error:redis'])
})

test('refresh rebuilds a fresh entry while readers keep the previous value', async (t) => {
  const { swr, peer, source, events } = setup(t)
  await peer.fresh('k', 'old')
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', ttl: 10, stale: 5, fetch })

  const pending = cache.refresh()
  const call = await fetch.held()
  assert.equal(await cache.get(), 'old')
  call.resolve('new')
  const timing = { cachedAtMs: 1000, freshUntilMs: 11_000, expiresAtMs: 16_000 }
  assert.deepEqual(await pending, { value: 'new', source: 'fetch', timing })
  assert.equal(await cache.get(), 'new')
  assert.deepEqual(events.labels(), ['get:redis', 'fetch:refresh:ok', 'get:redis'])
})

test('refresh over a busy lock stores its value and the displaced fetch does not', async (t) => {
  const { swr, peer, source } = setup(t)
  const fetch = source(source.HOLD, 'new')
  const cache = swr.cache({ key: 'k', fetch })

  const reading = cache.get()
  const displaced = await fetch.held()
  assert.deepEqual(await valueAndSource(cache.refresh()), { value: 'new', source: 'fetch' })
  displaced.resolve('old')
  assert.equal(await reading, 'old')
  assert.equal(await peer.read('k'), 'new')
})

test('a failed refresh rejects, keeps the previous deadlines and cools down', async (t) => {
  const { swr, peer, source } = setup(t)
  const err = new Error('source down')
  await peer.fresh('k', 'old')
  const cache = swr.cache({ key: 'k', fetch: source(err) })

  await assert.rejects(cache.refresh(), (e) => e === err)
  const timing = { cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 6000 }
  assert.deepEqual(await cache.peek(), { value: 'old', source: 'redis', timing })
  assert.equal(await peer.lockState('k'), 'cooldown')
})

test('a lost refresh takeover reply fetches directly without sharing or caching', async (t) => {
  const { swr, redis, peer, source, events } = setup(t)
  redis.fail('get')
  redis.loseReply('set')
  const fetch = source(source.HOLD, 'new')
  const cache = swr.cache({ key: 'k', fetch })

  const reading = cache.get()
  const earlier = await fetch.held()
  events.clear()
  assert.deepEqual(await cache.refresh(), { value: 'new', source: 'direct' })
  assert.deepEqual(events.labels(), ['error:redis', 'fetch:refresh:direct:ok'])
  earlier.resolve('old')
  assert.equal(await reading, 'old')
  await swr.drain()
  assert.equal(await peer.lockState('k'), 'free')
  assert.equal(await peer.read('k'), null)
})

test('markStale ends freshness once and keeps the stored stale time', async (t) => {
  const { swr, redis, source, tick } = setup(t, { memory: true })
  const cache = swr.cache({ key: 'k', ttl: 300, stale: 60, fetch: source('v1', 'v2') })
  await cache.get()

  await tick(100_000)
  await cache.markStale()
  await tick(20_000)
  await cache.markStale()
  assert.equal(redis.calls('patchHeader'), 1)
  const timing = { cachedAtMs: 1000, freshUntilMs: 101_000, expiresAtMs: 161_000 }
  assert.deepEqual(await cache.getWithMeta(), { value: 'v1', source: 'redis', timing })
  await swr.drain()
  assert.equal(await cache.get(), 'v2')
})

test('markStale removes an entry with no stale time or an unknown format', async (t) => {
  const { swr, peer, source } = setup(t)
  const cache = swr.cache({ key: (id: string) => id, ttl: 10, stale: 0, fetch: source('v') })
  await cache.get('zero')
  await peer.raw('unknown', Buffer.from('not-v1'))

  await cache.markStale('zero')
  await cache.markStale('unknown')
  assert.equal(await peer.read('zero'), null)
  assert.equal(await peer.read('unknown'), null)
})

test('markStale on a missing entry stops a refresh in flight from writing it', async (t) => {
  const { swr, redis, peer, source } = setup(t)
  const fetch = source(source.HOLD)
  const cache = swr.cache({ key: 'k', fetch })

  const pending = cache.refresh()
  const call = await fetch.held()
  await cache.markStale()
  assert.equal(redis.calls('patchHeader'), 0)
  call.resolve('older')
  assert.deepEqual(await pending, { value: 'older', source: 'fetch' })
  assert.equal(await peer.read('k'), null)
})

test('markStale leaves a write that lands between its round trips untouched', async (t) => {
  const { swr, redis, peer, source } = setup(t)
  await peer.fresh('k', 'first', { expiresAtMs: 10_000 })
  const cache = swr.cache({ key: 'k', fetch: source() })

  const read = redis.pause('revokeAndReadHeader', 'after')
  const marking = cache.markStale()
  await read.entered
  await peer.fresh('k', 'second', { expiresAtMs: 3000 })
  read.release()
  await marking
  const timing = { cachedAtMs: 1000, freshUntilMs: 2000, expiresAtMs: 3000 }
  assert.deepEqual(await cache.getWithMeta(), { value: 'second', source: 'redis', timing })
})

test('a markStale error evicts memory and rejects under protect-source', async (t) => {
  const { swr, redis, source, events } = setup(t, {
    memory: true,
    failureStrategy: 'protect-source',
  })
  const cache = swr.cache({ key: 'k', fetch: source('v') })
  await cache.get()
  events.clear()

  redis.fail('revokeAndReadHeader')
  await assert.rejects(cache.markStale(), SwrRedisError)
  assert.deepEqual(events.labels(), ['error:redis'])
  assert.equal((await cache.getWithMeta()).source, 'redis')
})
