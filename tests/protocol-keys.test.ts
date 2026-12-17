import test from 'node:test'
import assert from 'node:assert/strict'
import { SwrValidationError } from '../src/index.ts'
import { createRedisKeys } from '../src/keys.ts'
import { setup } from './helpers/setup.ts'

// Redis Cluster hashes only the text between the first `{` and the next `}`, when nonempty.
function hashTag(name: string) {
  const open = name.indexOf('{')
  const close = name.indexOf('}', open + 1)
  return open !== -1 && close > open + 1 ? name.slice(open + 1, close) : name
}

test('the hash tag holds the escaped prefix and key, then the type letter', () => {
  for (const [prefix, key, data] of [
    ['default', 'user:42', 'SWR2:{default|user:42}:D'],
    ['my-app:prod', 'user:42', 'SWR2:{my-app:prod|user:42}:D'],
    ['a|b', 'k', 'SWR2:{a%7Cb|k}:D'],
    ['a%7C', 'k', 'SWR2:{a%257C|k}:D'],
    ['{x}', 'k', 'SWR2:{{x%7D|k}:D'],
    ['p', 'a|b', 'SWR2:{p|a|b}:D'],
    ['p', '{}', 'SWR2:{p|{%7D}:D'],
    ['p', 'a{b', 'SWR2:{p|a{b}:D'],
    ['p', '}x', 'SWR2:{p|%7Dx}:D'],
    ['p', 'a%7D', 'SWR2:{p|a%257D}:D'],
  ]) {
    const keys = createRedisKeys(prefix)
    assert.equal(keys.data(key), data)
    assert.equal(keys.lock(key), `${data.slice(0, -1)}L`)
  }
})

test('prefixes and keys that differ only by delimiters or escapes stay distinct', () => {
  const names = [
    createRedisKeys('a').data('b:c'),
    createRedisKeys('a:b').data('c'),
    createRedisKeys('a').data('b|c'),
    createRedisKeys('a|b').data('c'),
    createRedisKeys('a|').data('k'),
    createRedisKeys('a%7C').data('k'),
    createRedisKeys('a').data('b}'),
    createRedisKeys('a').data('b%7D'),
  ]
  assert.equal(new Set(names).size, names.length)
})

test('data and lock share a Cluster slot for any key and most keyPrefixes', () => {
  for (const keyPrefix of ['', 'app:', '{tenant}:', 'a{b', 'a}b', '}{']) {
    for (const prefix of ['default', 'a:b', 'a|b', '%', '{', '}', '{}', 'x{y}z']) {
      const keys = createRedisKeys(prefix)
      for (const key of ['user:42', 'a|b', '{', '}', '{}', 'a{b', '}x', 'a{b}c', '{x}', '}{']) {
        const data = keyPrefix + keys.data(key)
        assert.notEqual(hashTag(data), data, `${keyPrefix} ${prefix} ${key}`)
        assert.equal(hashTag(data), hashTag(keyPrefix + keys.lock(key)))
      }
    }
  }
})

test('keys that differ only after a nested closing brace hash differently', () => {
  const keys = createRedisKeys('default')
  const key = (id: number) => keys.data(JSON.stringify({ filter: { status: 'open' }, id }))
  assert.notEqual(hashTag(key(1)), hashTag(key(2)))
})

test('an empty first tag in the keyPrefix splits data and lock', () => {
  const keys = createRedisKeys('default')
  assert.notEqual(hashTag(`x{}${keys.data('k')}`), hashTag(`x{}${keys.lock('k')}`))
})

test('a prefix with a lone surrogate is rejected', (t) => {
  assert.throws(() => setup(t, { prefix: 'acct:\uD800' }), {
    name: 'SwrValidationError',
    message: 'prefix must not contain lone surrogates',
  })
})

for (const key of ['acct:\uD800', 'acct:\uDFFF', '\uDC00acct']) {
  test(`a key with a lone surrogate is rejected (${JSON.stringify(key)})`, async (t) => {
    const { swr, source } = setup(t)
    const cache = swr.cache({ key: (id: string) => id, fetch: source() })

    await assert.rejects(cache.get(key), SwrValidationError)
    await assert.rejects(cache.set(key, 'v'), SwrValidationError)
    assert.throws(() => swr.cache({ key, fetch: source() }), SwrValidationError)
  })
}

test('U+FFFD and surrogate pairs are valid in prefixes and keys', async (t) => {
  const { swr, source } = setup(t, { prefix: 'acct:\uFFFD' })
  const cache = swr.cache({ key: (id: string) => id, fetch: source('a', 'b') })

  assert.equal(await cache.get('acct:\uFFFD'), 'a')
  assert.equal(await cache.get('acct:\uD83D\uDE00'), 'b')
})
