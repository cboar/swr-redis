import test from 'node:test'
import assert from 'node:assert/strict'
import { ENVELOPE_HEADER_SIZE, readEnvelopeHeader } from '../src/envelope.ts'
import { decodeEnvelope, encodeEnvelope } from './helpers/envelope.ts'

const timing = { cachedAtMs: 1000, freshUntilMs: 6000, expiresAtMs: 26_000 }
const bytes = { encode: (value: Uint8Array) => value, decode: (data: Uint8Array) => data }
const header = (buffer: Uint8Array) => readEnvelopeHeader(buffer)

test('the v1 header keeps every field at a fixed offset', () => {
  const buffer = encodeEnvelope({ value: 'hi', ...timing })

  assert.equal(buffer[0], 1, 'formatVersion')
  assert.equal(buffer[1], 0, 'flags')
  assert.equal(buffer.readUInt16BE(2), ENVELOPE_HEADER_SIZE, 'headerLength')
  assert.equal(buffer[4], 0, 'compression')
  assert.deepEqual([...buffer.subarray(5, 8)], [0, 0, 0], 'reserved')
  assert.equal(buffer.readDoubleBE(8), 6000, 'freshUntilMs')
  assert.equal(buffer.readDoubleBE(16), 26_000, 'expiresAtMs')
  assert.equal(buffer.readDoubleBE(24), 1000, 'cachedAtMs')
  assert.deepEqual(header(buffer), { headerLength: ENVELOPE_HEADER_SIZE, deflated: false, timing })
  assert.deepEqual(decodeEnvelope(buffer), { value: 'hi', ...timing })
})

test('a large payload is deflated by default and round trips', () => {
  const envelope = { value: 'a'.repeat(1000), ...timing }
  const buffer = encodeEnvelope(envelope)

  assert.equal(buffer[4], 1)
  assert.ok(buffer.byteLength < 200)
  assert.deepEqual(decodeEnvelope(buffer), envelope)
})

test('a payload is deflated from exactly minBytes', () => {
  const deflated = (length: number) =>
    header(encodeEnvelope({ value: new Uint8Array(length), ...timing }, bytes, { minBytes: 100 }))!
      .deflated

  assert.equal(deflated(99), false)
  assert.equal(deflated(100), true)
})

for (const { name, compression } of [
  { name: 'compression false', compression: false },
  { name: 'compression level 0', compression: { level: 0 } },
] as const) {
  test(`${name} stores a large payload raw`, () => {
    const envelope = { value: 'a'.repeat(1000), ...timing }
    const buffer = encodeEnvelope(envelope, undefined, compression)

    assert.equal(header(buffer)!.deflated, false)
    assert.deepEqual(decodeEnvelope(buffer), envelope)
  })
}

test('readers skip ignorable flags, reserved bytes and a longer header', () => {
  for (const value of ['hi', 'a'.repeat(1000)]) {
    const base = encodeEnvelope({ value, ...timing })
    const extended = Buffer.concat([
      base.subarray(0, ENVELOPE_HEADER_SIZE),
      Buffer.alloc(300 - ENVELOPE_HEADER_SIZE, 0xee),
      base.subarray(ENVELOPE_HEADER_SIZE),
    ])
    // Past what a u8 length could hold.
    extended.writeUInt16BE(300, 2)
    extended[1] = 0xf0
    extended.fill(0xff, 5, 8)
    assert.deepEqual(decodeEnvelope(extended), { value, ...timing })
  }
})

for (const [format, corrupt] of [
  ['an unknown formatVersion', (buffer: Buffer) => (buffer[0] = 2)],
  ['an unknown must-understand flag', (buffer: Buffer) => (buffer[1] = 0x01)],
  ['an unknown compression', (buffer: Buffer) => (buffer[4] = 2)],
  ['a headerLength below 32', (buffer: Buffer) => buffer.writeUInt16BE(31, 2)],
] as const) {
  test(`a header with ${format} is unreadable`, () => {
    const buffer = encodeEnvelope({ value: 'hi', ...timing })
    corrupt(buffer)

    assert.equal(header(buffer), undefined)
  })
}

test('a header cut short is unreadable', () => {
  const buffer = encodeEnvelope({ value: 'hi', ...timing })
  // The rest of the backing buffer must not be read as the deadlines.
  assert.equal(header(buffer.subarray(0, ENVELOPE_HEADER_SIZE - 1)), undefined)
})

test('an empty payload is stored as the header alone', () => {
  const buffer = encodeEnvelope({ value: new Uint8Array(0), ...timing }, bytes)

  assert.equal(buffer.byteLength, ENVELOPE_HEADER_SIZE)
  assert.equal(decodeEnvelope(buffer, bytes).value.byteLength, 0)
})

test('payloads round trip through views with a nonzero offset', () => {
  const text = {
    encode: () => new Uint8Array([0xaa, 0xbb, 0x68, 0x69, 0xcc]).subarray(2, 4),
    decode: (data: Uint8Array) => Buffer.from(data).toString(),
  }
  const buffer = encodeEnvelope({ value: 'hi', ...timing }, text, false)
  const padded = Buffer.concat([Buffer.from([1, 2, 3]), buffer, Buffer.from([4, 5])])

  assert.deepEqual(decodeEnvelope(padded.subarray(3, 3 + buffer.byteLength), text), {
    value: 'hi',
    ...timing,
  })
})
