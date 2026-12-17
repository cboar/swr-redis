import test, { type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import type { Envelope } from '../src/envelope.ts'
import { LruMemory } from '../src/memory.ts'

// The store stamps reads and writes with Date.now().
const freezeClock = (t: TestContext) => t.mock.method(Date, 'now', () => 1000)

const envelope = <T>(value: T): Envelope<T> => ({
  value,
  timing: { cachedAtMs: 1000, freshUntilMs: 11_000, expiresAtMs: 31_000 },
})

function write(memory: LruMemory, key: string, stored: Envelope<unknown>): void {
  memory.settle(memory.beginWrite({ key, envelope: stored }), 'populate')
}

function confirm(memory: LruMemory, key: string, stored: Envelope<unknown>) {
  const read = memory.beginRead(key)
  memory.confirm(read, stored)
  memory.endRead(read)
}

test('evicts the least recently used entry; reads and writes refresh recency', (t) => {
  freezeClock(t)
  const memory = new LruMemory(2)
  write(memory, 'a', envelope(1))
  write(memory, 'b', envelope(2))
  assert.equal(memory.get('a', Infinity)?.value, 1)
  write(memory, 'c', envelope(3))
  assert.equal(memory.get('b', Infinity), undefined)
  write(memory, 'a', envelope(4))
  confirm(memory, 'd', envelope(5))
  assert.equal(memory.get('c', Infinity), undefined)
  assert.deepEqual(
    ['a', 'd'].map((key) => memory.get(key, Infinity)?.value),
    [4, 5],
  )
  assert.equal(memory.entryCount, 2)
})

test('an entry past maxTtl misses but stays for getUnconfirmed until its freshness', (t) => {
  const memory = new LruMemory(10)
  const stored = { value: 'v', timing: { cachedAtMs: 0, freshUntilMs: 4000, expiresAtMs: 9000 } }
  let now = 2000
  t.mock.method(Date, 'now', () => now)
  confirm(memory, 'key', stored)

  now = 2999
  assert.equal(memory.get('key', 1000), stored)
  now = 3000
  assert.equal(memory.get('key', 1000), undefined)
  now = 3999
  assert.equal(memory.getUnconfirmed('key'), stored)
  now = 4000
  assert.equal(memory.getUnconfirmed('key'), undefined)
  assert.equal(memory.get('key', 1000), undefined)
})

test('settle: a lone write populates and an evicting write removes the key', (t) => {
  freezeClock(t)
  const memory = new LruMemory(10)
  write(memory, 'key', envelope('written'))
  assert.equal(memory.get('key', Infinity)?.value, 'written')
  memory.settle(memory.beginWrite({ key: 'key', envelope: envelope('unknown') }), 'evict')
  assert.equal(memory.get('key', Infinity), undefined)
  write(memory, 'key', envelope('again'))
  memory.settle(memory.beginWrite({ key: 'key' }), 'populate')
  assert.equal(memory.get('key', Infinity), undefined)
  assert.equal(memory.versionCount, 0)
})

test('settle: of two overlapping writes the first populates, the second evicts', (t) => {
  freezeClock(t)
  const memory = new LruMemory(10)
  write(memory, 'key', envelope('old'))
  const first = memory.beginWrite({ key: 'key', envelope: envelope('first') })
  const second = memory.beginWrite({ key: 'key', envelope: envelope('second') })
  memory.settle(second, 'populate')
  assert.equal(memory.get('key', Infinity)?.value, 'second')
  memory.settle(first, 'populate')
  assert.equal(memory.get('key', Infinity), undefined)
  assert.equal(memory.versionCount, 0)
})

test('settle: a read begun before a settled write cannot confirm, but a later read can', (t) => {
  freezeClock(t)
  const memory = new LruMemory(10)
  const older = memory.beginRead('key')
  memory.settle(memory.beginWrite({ key: 'key' }), 'evict')
  memory.confirm(older, envelope('old-read'))
  assert.equal(memory.get('key', Infinity), undefined)
  const newer = memory.beginRead('key')
  memory.confirm(newer, envelope('new-read'))
  assert.equal(memory.get('key', Infinity)?.value, 'new-read')
  memory.endRead(older)
  memory.endRead(newer)
  assert.equal(memory.versionCount, 0)
})
