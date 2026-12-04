import test from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { createSwrClient } from '../src/index.ts'
import { RedisLock, SCRIPTS, setAndClearLock, waitSnapshot } from '../src/lock.ts'
import { toRedisPort, type SwrIoredisClient, type SwrNodeRedisClient } from '../src/redis.ts'
import { testCodec } from './helpers/envelope.ts'

const BUFFER_REPLIES = { typeMapping: { 36: Buffer } }
const sha = (lua: string) => createHash('sha1').update(lua).digest('hex')

function createIoredisStub() {
  const defined: string[] = []
  const calls: unknown[][] = []
  const record =
    <T>(name: string, reply: T) =>
    async (...args: unknown[]) => {
      calls.push([name, ...args])
      return reply
    }
  const stub = {
    sendCommand: () => assert.fail('sendCommand must not be used on ioredis'),
    getBuffer: record('getBuffer', null),
    set: record('set', 'OK'),
    unlink: record('unlink', 2),
    defineCommand(name: string, { numberOfKeys }: { numberOfKeys?: number }) {
      defined.push(name)
      Object.assign(stub, { [`${name}Buffer`]: record(`${name}Buffer:${numberOfKeys}`, 'reply') })
    },
  }
  return { stub: stub satisfies SwrIoredisClient, defined, calls }
}

type Args = readonly (string | Buffer)[]

interface SentCommand {
  args: Args
  options: unknown
}

// Each reply is a value to resolve with, or an Error to reject with.
function createNodeRedisStub(...replies: unknown[]) {
  const sent: SentCommand[] = []
  const client: SwrNodeRedisClient = {
    async sendCommand(args: Args, options?: unknown) {
      sent.push({ args, options })
      const reply = replies.shift()
      if (reply instanceof Error) throw reply
      return reply
    },
  }
  return { redis: toRedisPort(client), sent }
}

const noscript = () => new Error('NOSCRIPT No matching script. Please use EVAL.')

test('toRedisPort: a client with getBuffer takes the ioredis path even though it also has sendCommand', () => {
  const { stub, defined } = createIoredisStub()
  toRedisPort(stub)
  assert.deepEqual(defined.sort(), [
    'swrAcquireLock',
    'swrCommitAndRelease',
    'swrCooldownLock',
    'swrExtendLock',
    'swrReleaseLock',
    'swrSetAndClearLock',
    'swrWaitSnapshot',
  ])
})

test('ioredis adapter: maps the port to getBuffer, SET PX, variadic UNLINK, and the Buffer script methods', async () => {
  const { stub, calls } = createIoredisStub()
  const redis = toRedisPort(stub)
  const value = Buffer.from('value')

  assert.equal(await redis.get('k'), null)
  await redis.set('k', value, 45_000)
  assert.equal(await redis.unlink(['k1', 'k2']), 2)
  const args = [Buffer.from('tokentok'), value, '1000']
  assert.equal(await redis.run(SCRIPTS.commitAndRelease, ['data', 'lock'], args), 'reply')

  assert.deepEqual(calls, [
    ['getBuffer', 'k'],
    ['set', 'k', value, 'PX', 45_000],
    ['unlink', 'k1', 'k2'],
    ['swrCommitAndReleaseBuffer:2', 'data', 'lock', ...args],
  ])
})

test('createSwrClient: defines the lock scripts once per ioredis client', () => {
  const { stub, defined } = createIoredisStub()
  createSwrClient({ redis: stub, codec: testCodec })
  const count = defined.length
  assert.ok(count > 0)
  createSwrClient({ redis: stub, codec: testCodec })
  assert.equal(defined.length, count)

  const other = createIoredisStub()
  createSwrClient({ redis: other.stub, codec: testCodec })
  assert.equal(other.defined.length, count)
})

test('node-redis adapter: GET maps blob strings to Buffers, and SET and UNLINK send no reply mapping', async () => {
  const value = Buffer.from('entry')
  const { redis, sent } = createNodeRedisStub(value, null, 'OK', 2)

  assert.equal(await redis.get('k1'), value)
  assert.equal(await redis.get('k2'), null)
  await redis.set('k1', value, 45_000)
  assert.equal(await redis.unlink(['k1', 'k2']), 2)

  assert.deepEqual(sent, [
    { args: ['GET', 'k1'], options: BUFFER_REPLIES },
    { args: ['GET', 'k2'], options: BUFFER_REPLIES },
    { args: ['SET', 'k1', value, 'PX', '45000'], options: undefined },
    { args: ['UNLINK', 'k1', 'k2'], options: undefined },
  ])
  // SET sends the caller's buffer without copying it.
  assert.equal(sent[2]!.args[2], value)
  assert.equal(sent[0]!.options, sent[1]!.options)
})

test('node-redis adapter: lock scripts send EVALSHA with stringified numbers and decode status replies', async () => {
  const { redis, sent } = createNodeRedisStub(
    Buffer.from('acquired'),
    Buffer.from('1'),
    Buffer.from('0'),
    Buffer.from('1'),
    Buffer.from('1'),
  )
  const lock = new RedisLock(redis, 'lock')
  const { token } = lock

  assert.equal(await lock.acquire(5000), 'acquired')
  assert.equal(await lock.cooldown(30_000), true)
  assert.equal(await lock.extend(12_500), false)
  await lock.release()
  const data = Buffer.from('payload')
  await setAndClearLock(redis, 'lock', { dataKey: 'data', buffer: data, ttlMs: 60_000 })

  assert.deepEqual(
    sent.map((command) => command.args),
    [
      ['EVALSHA', sha(SCRIPTS.acquireLock.lua), '1', 'lock', token, '5000'],
      ['EVALSHA', sha(SCRIPTS.cooldownLock.lua), '1', 'lock', token, '30000'],
      ['EVALSHA', sha(SCRIPTS.extendLock.lua), '1', 'lock', token, '12500'],
      ['EVALSHA', sha(SCRIPTS.releaseLock.lua), '1', 'lock', token],
      ['EVALSHA', sha(SCRIPTS.setAndClearLock.lua), '2', 'data', 'lock', data, '60000'],
    ],
  )
  assert.deepEqual(sent[0]!.options, BUFFER_REPLIES)
  for (const command of sent) assert.equal(command.options, sent[0]!.options)
  assert.equal(sent[0]!.args[4], token)
  assert.equal(sent[4]!.args[5], data)
})

test('node-redis adapter: a commit sends the data and lock keys, then token, value, and PX', async () => {
  const value = Buffer.from('primary')
  const { redis, sent } = createNodeRedisStub(Buffer.from('1'))
  const lock = new RedisLock(redis, 'lock')

  assert.equal(await lock.commit({ dataKey: 'data', buffer: value, ttlMs: 120_000 }), true)
  assert.deepEqual(sent, [
    {
      args: [
        'EVALSHA',
        sha(SCRIPTS.commitAndRelease.lua),
        '2',
        'data',
        'lock',
        lock.token,
        value,
        '120000',
      ],
      options: BUFFER_REPLIES,
    },
  ])
})

test('node-redis adapter: waitSnapshot returns the header and lock Buffers as replied', async () => {
  const snapshot = [Buffer.from([2, 0, 1]), null]
  const { redis, sent } = createNodeRedisStub(snapshot)

  assert.equal(await waitSnapshot(redis, 'data', 'lock', 17), snapshot)
  assert.deepEqual(sent, [
    {
      args: ['EVALSHA', sha(SCRIPTS.waitSnapshot.lua), '2', 'data', 'lock', '17'],
      options: BUFFER_REPLIES,
    },
  ])
})

test('node-redis adapter: NOSCRIPT retries once with EVAL, the Lua source, and the same arguments', async () => {
  const { redis, sent } = createNodeRedisStub(noscript(), Buffer.from('busy'))
  const lock = new RedisLock(redis, 'lock')

  assert.equal(await lock.acquire(5000), 'busy')
  assert.equal(sent.length, 2)
  const [evalsha, evalCommand] = sent as [SentCommand, SentCommand]
  assert.deepEqual(evalCommand.args, ['EVAL', SCRIPTS.acquireLock.lua, ...evalsha.args.slice(2)])
  assert.equal(evalCommand.args[4], lock.token)
  assert.equal(evalCommand.options, evalsha.options)
})

test('node-redis adapter: other script errors propagate without an EVAL retry', async () => {
  const failure = new Error('READONLY You cannot write against a read only replica.')
  const { redis, sent } = createNodeRedisStub(failure)

  await assert.rejects(new RedisLock(redis, 'lock').release(), failure)
  assert.equal(sent.length, 1)
  assert.equal(sent[0]!.args[0], 'EVALSHA')
})

test('node-redis adapter: a failing EVAL retry propagates instead of retrying again', async () => {
  const retryFailure = noscript()
  const { redis, sent } = createNodeRedisStub(noscript(), retryFailure, Buffer.from('1'))

  await assert.rejects(waitSnapshot(redis, 'data', 'lock', 0), retryFailure)
  assert.deepEqual(
    sent.map((command) => command.args[0]),
    ['EVALSHA', 'EVAL'],
  )
})

test('node-redis Sentinel: every command, including the EVAL retry, is routed to the primary', async () => {
  const replies: unknown[] = [null, 0, noscript(), Buffer.from('1')]
  const sent: (SentCommand & { isReadonly: boolean | undefined })[] = []
  const redis = toRedisPort({
    getMasterNode: () => undefined,
    async sendCommand(isReadonly: boolean | undefined, args: Args, options?: unknown) {
      sent.push({ isReadonly, args, options })
      const reply = replies.shift()
      if (reply instanceof Error) throw reply
      return reply
    },
  })

  assert.equal(await redis.get('k'), null)
  assert.equal(await redis.unlink(['k']), 0)
  await new RedisLock(redis, 'lock').release()

  assert.deepEqual(
    sent.map(({ isReadonly, args }) => [isReadonly, args[0]]),
    [
      [false, 'GET'],
      [false, 'UNLINK'],
      [false, 'EVALSHA'],
      [false, 'EVAL'],
    ],
  )
  assert.equal(sent[0]!.options, sent[2]!.options)
})

test('node-redis Cluster: every command, including the EVAL retry, is routed to the primary by its first key', async () => {
  const replies: unknown[] = [null, 'OK', 0, noscript(), Buffer.from('1')]
  const sent: (SentCommand & { firstKey: unknown; isReadonly: boolean | undefined })[] = []
  const redis = toRedisPort({
    getSlotMaster: () => undefined,
    async sendCommand(
      firstKey: string | Buffer | undefined,
      isReadonly: boolean | undefined,
      args: Args,
      options?: unknown,
    ) {
      sent.push({ firstKey, isReadonly, args, options })
      const reply = replies.shift()
      if (reply instanceof Error) throw reply
      return reply
    },
  })

  assert.equal(await redis.get('data'), null)
  await redis.set('data', Buffer.from('value'), 1000)
  assert.equal(await redis.unlink(['data', 'lock']), 0)
  await setAndClearLock(redis, 'lock', {
    dataKey: 'data',
    buffer: Buffer.from('value'),
    ttlMs: 1000,
  })

  assert.deepEqual(
    sent.map(({ firstKey, isReadonly, args }) => [firstKey, isReadonly, args[0]]),
    [
      ['data', false, 'GET'],
      ['data', false, 'SET'],
      ['data', false, 'UNLINK'],
      ['data', false, 'EVALSHA'],
      ['data', false, 'EVAL'],
    ],
  )
})

for (const [label, keyPrefix, prefixed] of [
  ['string', 'app:', (key: string) => `app:${key}`],
  [
    'Buffer',
    Buffer.from([0xff, 0x3a]),
    (key: string) => Buffer.from([0xff, 0x3a, ...Buffer.from(key)]),
  ],
  ['empty', '', (key: string) => key],
  ['empty Buffer', Buffer.alloc(0), (key: string) => key],
  ['undefined', undefined, (key: string) => key],
] as const) {
  test(`node-redis Cluster: a ${label} client keyPrefix is applied to every key and the routing key`, async () => {
    const replies: unknown[] = [null, 'OK', 2, noscript(), Buffer.from('1')]
    const sent: { firstKey: unknown; args: Args }[] = []
    const redis = toRedisPort({
      _keyPrefix: keyPrefix,
      getSlotMaster: () => undefined,
      async sendCommand(firstKey: string | Buffer | undefined, _readonly: unknown, args: Args) {
        sent.push({ firstKey, args })
        const reply = replies.shift()
        if (reply instanceof Error) throw reply
        return reply
      },
    })
    const value = Buffer.from('value')

    await redis.get('data')
    await redis.set('data', value, 1000)
    await redis.unlink(['data', 'lock'])
    await setAndClearLock(redis, 'lock', { dataKey: 'data', buffer: value, ttlMs: 1000 })

    const [data, lock] = [prefixed('data'), prefixed('lock')]
    const scriptArgs = ['2', data, lock, value, '1000']
    assert.deepEqual(sent, [
      { firstKey: data, args: ['GET', data] },
      { firstKey: data, args: ['SET', data, value, 'PX', '1000'] },
      { firstKey: data, args: ['UNLINK', data, lock] },
      { firstKey: data, args: ['EVALSHA', sha(SCRIPTS.setAndClearLock.lua), ...scriptArgs] },
      { firstKey: data, args: ['EVAL', SCRIPTS.setAndClearLock.lua, ...scriptArgs] },
    ])
  })
}

test('node-redis standalone and Sentinel: the client keyPrefix is applied to command and script keys', async () => {
  const sent: Args[] = []
  const standalone = toRedisPort({
    _keyPrefix: 'app:',
    async sendCommand(args: Args) {
      sent.push(args)
      return null
    },
  })
  const sentinel = toRedisPort({
    _keyPrefix: 'app:',
    getMasterNode: () => undefined,
    async sendCommand(_readonly: unknown, args: Args) {
      sent.push(args)
      return null
    },
  })

  for (const redis of [standalone, sentinel]) {
    await redis.get('data')
    await waitSnapshot(redis, 'data', 'lock', 3)
  }
  const evalsha = ['EVALSHA', sha(SCRIPTS.waitSnapshot.lua), '2', 'app:data', 'app:lock', '3']
  assert.deepEqual(sent, [['GET', 'app:data'], evalsha, ['GET', 'app:data'], evalsha])
})
