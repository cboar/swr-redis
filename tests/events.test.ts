import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { createEventEmitter } from '../src/events.ts'
import { setup } from './helpers/setup.ts'

test('a named cache stamps its name on get, fetch and error events', async (t) => {
  const { swr, redis, source, events, tick } = setup(t)
  const fetchErr = new Error('db down')
  const swapErr = new Error('redis down')
  redis.fail('cooldownLock', { err: swapErr })
  const fetch = source(source.HOLD, fetchErr)
  const cache = swr.cache({ name: 'users', key: (id: string) => `u:${id}`, fetch })

  const ok = cache.get('1')
  const call = await fetch.held()
  await tick(50)
  call.resolve('v')
  await ok
  await assert.rejects(cache.get('2'))

  const users = { cache: 'users' }
  assert.deepEqual(events.of('fetch'), [
    {
      type: 'fetch',
      ...users,
      key: 'u:1',
      durationMs: 50,
      trigger: 'miss',
      direct: false,
      ok: true,
    },
    {
      type: 'fetch',
      ...users,
      key: 'u:2',
      durationMs: 0,
      trigger: 'miss',
      direct: false,
      ok: false,
      err: fetchErr,
    },
  ])
  assert.deepEqual(events.of('get'), [
    { type: 'get', ...users, key: 'u:1', durationMs: 50, ok: true, source: 'fetch', stale: false },
    { type: 'get', ...users, key: 'u:2', durationMs: 0, ok: false, err: fetchErr },
  ])
  assert.deepEqual(events.errors(), [
    { type: 'error', reason: 'redis', ...users, key: 'u:2', err: swapErr },
  ])
})

test('observer throws and rejections never reach the caller', async () => {
  const event = { type: 'error', reason: 'lock_lost', key: 'k' } as const
  const throwing = createEventEmitter(() => {
    throw new Error('sync boom')
  })!
  const rejecting = createEventEmitter(() => Promise.reject(new Error('async boom')))!

  throwing(event)
  rejecting(event)
  // An unhandled rejection would fail the test once it surfaces.
  await setImmediate()
})
