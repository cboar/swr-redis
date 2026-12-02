import test from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { createSwrClient } from '../src/index.ts'
import {
  ACQUIRE_LOCK_SCRIPT,
  COMMIT_AND_RELEASE_SCRIPT,
  COOLDOWN_LOCK_SCRIPT,
  EXTEND_LOCK_SCRIPT,
  RELEASE_LOCK_SCRIPT,
  SET_AND_CLEAR_LOCK_SCRIPT,
  WAIT_SNAPSHOT_SCRIPT,
} from '../src/lock.ts'
import { toSwrRedis, type SwrIoredisClient, type SwrNodeRedisClient } from '../src/redis.ts'
import { testCodec } from './helpers/envelope.ts'

const BUFFER_REPLIES = { typeMapping: { 36: Buffer } }
const sha = (lua: string) => createHash('sha1').update(lua).digest('hex')

function createIoredisStub() {
  const defined: string[] = []
  const stub = {
    callBuffer: () => assert.fail('callBuffer must not be used'),
    sendCommand: () => assert.fail('sendCommand must not be used on ioredis'),
    getBuffer: async () => null,
    set: async () => 'OK',
    unlink: async () => 0,
    defineCommand: (name: string) => {
      defined.push(name)
    },
  }
  return { stub: stub satisfies SwrIoredisClient, defined }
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
  return { redis: toSwrRedis(client), sent }
}

const noscript = () => new Error('NOSCRIPT No matching script. Please use EVAL.')

test('toSwrRedis: a client with callBuffer takes the ioredis path even though it also has sendCommand', () => {
  const { stub, defined } = createIoredisStub()
  assert.equal(toSwrRedis(stub), stub)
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

  assert.equal(await redis.getBuffer('k1'), value)
  assert.equal(await redis.getBuffer('k2'), null)
  await redis.set('k1', value, 'PX', 45_000)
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
  const token = Buffer.from('tokentok')
  const { redis, sent } = createNodeRedisStub(
    Buffer.from('acquired'),
    Buffer.from('1'),
    Buffer.from('0'),
    Buffer.from('1'),
    Buffer.from('1'),
  )

  assert.equal(await redis.swrAcquireLock('lock', token, 5000), 'acquired')
  assert.equal(await redis.swrCooldownLock('lock', token, 30_000), '1')
  assert.equal(await redis.swrExtendLock('lock', token, 12_500), '0')
  assert.equal(await redis.swrReleaseLock('lock', token), '1')
  const data = Buffer.from('payload')
  assert.equal(await redis.swrSetAndClearLock('data', 'lock', data, 60_000), '1')

  assert.deepEqual(
    sent.map((command) => command.args),
    [
      ['EVALSHA', sha(ACQUIRE_LOCK_SCRIPT), '1', 'lock', token, '5000'],
      ['EVALSHA', sha(COOLDOWN_LOCK_SCRIPT), '1', 'lock', token, '30000'],
      ['EVALSHA', sha(EXTEND_LOCK_SCRIPT), '1', 'lock', token, '12500'],
      ['EVALSHA', sha(RELEASE_LOCK_SCRIPT), '1', 'lock', token],
      ['EVALSHA', sha(SET_AND_CLEAR_LOCK_SCRIPT), '2', 'data', 'lock', data, '60000'],
    ],
  )
  assert.deepEqual(sent[0]!.options, BUFFER_REPLIES)
  for (const command of sent) assert.equal(command.options, sent[0]!.options)
  assert.equal(sent[0]!.args[4], token)
  assert.equal(sent[4]!.args[5], data)
})

test('node-redis adapter: swrCommitAndRelease sends the data and lock keys, then token, value, and PX', async () => {
  const token = Buffer.from('tokentok')
  const value = Buffer.from('primary')
  const { redis, sent } = createNodeRedisStub(Buffer.from('1'))

  assert.equal(await redis.swrCommitAndRelease('data', 'lock', token, value, 120_000), '1')
  assert.deepEqual(sent, [
    {
      args: [
        'EVALSHA',
        sha(COMMIT_AND_RELEASE_SCRIPT),
        '2',
        'data',
        'lock',
        token,
        value,
        '120000',
      ],
      options: BUFFER_REPLIES,
    },
  ])
})

test('node-redis adapter: swrWaitSnapshotBuffer returns the header and lock Buffers as replied', async () => {
  const snapshot = [Buffer.from([2, 0, 1]), null]
  const { redis, sent } = createNodeRedisStub(snapshot)

  assert.equal(await redis.swrWaitSnapshotBuffer('data', 'lock', 17), snapshot)
  assert.deepEqual(sent, [
    {
      args: ['EVALSHA', sha(WAIT_SNAPSHOT_SCRIPT), '2', 'data', 'lock', '17'],
      options: BUFFER_REPLIES,
    },
  ])
})

test('node-redis adapter: NOSCRIPT retries once with EVAL, the Lua source, and the same arguments', async () => {
  const token = Buffer.from('tokentok')
  const { redis, sent } = createNodeRedisStub(noscript(), Buffer.from('busy'))

  assert.equal(await redis.swrAcquireLock('lock', token, 5000), 'busy')
  assert.equal(sent.length, 2)
  const [evalsha, evalCommand] = sent as [SentCommand, SentCommand]
  assert.deepEqual(evalCommand.args, ['EVAL', ACQUIRE_LOCK_SCRIPT, ...evalsha.args.slice(2)])
  assert.equal(evalCommand.args[4], token)
  assert.equal(evalCommand.options, evalsha.options)
})

test('node-redis adapter: other script errors propagate without an EVAL retry', async () => {
  const failure = new Error('READONLY You cannot write against a read only replica.')
  const { redis, sent } = createNodeRedisStub(failure)

  await assert.rejects(redis.swrReleaseLock('lock', Buffer.from('tokentok')), failure)
  assert.equal(sent.length, 1)
  assert.equal(sent[0]!.args[0], 'EVALSHA')
})

test('node-redis adapter: a failing EVAL retry propagates instead of retrying again', async () => {
  const retryFailure = noscript()
  const { redis, sent } = createNodeRedisStub(noscript(), retryFailure, Buffer.from('1'))

  await assert.rejects(redis.swrWaitSnapshotBuffer('data', 'lock', 0), retryFailure)
  assert.deepEqual(
    sent.map((command) => command.args[0]),
    ['EVALSHA', 'EVAL'],
  )
})

test('node-redis Sentinel: every command, including the EVAL retry, is routed to the primary', async () => {
  const replies: unknown[] = [null, 0, noscript(), Buffer.from('1')]
  const sent: (SentCommand & { isReadonly: boolean | undefined })[] = []
  const redis = toSwrRedis({
    getMasterNode: () => undefined,
    async sendCommand(isReadonly: boolean | undefined, args: Args, options?: unknown) {
      sent.push({ isReadonly, args, options })
      const reply = replies.shift()
      if (reply instanceof Error) throw reply
      return reply
    },
  })

  assert.equal(await redis.getBuffer('k'), null)
  assert.equal(await redis.unlink(['k']), 0)
  assert.equal(await redis.swrReleaseLock('lock', Buffer.from('tokentok')), '1')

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
  const redis = toSwrRedis({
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

  assert.equal(await redis.getBuffer('data'), null)
  await redis.set('data', Buffer.from('value'), 'PX', 1000)
  assert.equal(await redis.unlink(['data', 'lock']), 0)
  assert.equal(await redis.swrSetAndClearLock('data', 'lock', Buffer.from('value'), 1000), '1')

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
