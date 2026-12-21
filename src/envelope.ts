import zlib from 'node:zlib'
import type { ResolvedCompression } from './options.ts'
import type { SwrCodec, SwrEntryTiming } from './types.ts'

export type Accept = 'fresh' | 'usable'

export interface Envelope<T> {
  value: T
  timing: SwrEntryTiming
}

type EnvelopeHeader = NonNullable<ReturnType<typeof readEnvelopeHeader>>

// Layout: u8 version, u8 flags, u16 header length, u8 compression, 3 reserved bytes, then
// big-endian float64 freshUntilMs, expiresAtMs, cachedAtMs. Deadline offsets never move.
// Waiters read only this prefix, so every field needed to accept an entry must live in it.
export const ENVELOPE_HEADER_SIZE = 32
const FORMAT_VERSION = 1
// Flag bits 0-3 must be understood; none are defined yet.
const MUST_UNDERSTAND_FLAGS = 0x0f
const COMPRESSION_NONE = 0
// 1 was zlib DEFLATE in earlier releases, so it can't be reused.
const COMPRESSION_ZSTD = 2

// Deadline patches only need a known header layout, even if the payload uses newer compression.
function parseEnvelopeHeader(buffer: Uint8Array) {
  if (buffer.byteLength < ENVELOPE_HEADER_SIZE) return undefined
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
  const headerLength = view.getUint16(2)
  if (
    view.getUint8(0) !== FORMAT_VERSION ||
    (view.getUint8(1) & MUST_UNDERSTAND_FLAGS) !== 0 ||
    headerLength < ENVELOPE_HEADER_SIZE
  ) {
    return undefined
  }
  return {
    headerLength,
    compression: view.getUint8(4),
    // Freeze once so callers cannot mutate shared deadlines.
    timing: Object.freeze({
      cachedAtMs: view.getFloat64(24),
      freshUntilMs: view.getFloat64(8),
      expiresAtMs: view.getFloat64(16),
    }),
  }
}

// Waiters and full reads must agree on which payloads this reader can decode.
export function readEnvelopeHeader(buffer: Uint8Array) {
  const header = parseEnvelopeHeader(buffer)
  if (!header) return undefined
  const { compression } = header
  if (compression !== COMPRESSION_NONE && compression !== COMPRESSION_ZSTD) return undefined
  return header
}

export function isAcceptable(timing: SwrEntryTiming, accept: Accept, now: number) {
  return now < (accept === 'fresh' ? timing.freshUntilMs : timing.expiresAtMs)
}

export function isUsable<T>(entry: Envelope<T> | undefined): entry is Envelope<T> {
  return entry !== undefined && Date.now() < entry.timing.expiresAtMs
}

// Builds a header that ends freshness at `now` and keeps the entry's stale time, with the matching
// Redis TTL. Returns undefined if the entry is already stale, or an empty header to remove it.
export function staleHeader(bytes: Buffer, now: number) {
  const header = parseEnvelopeHeader(bytes)
  if (header && now >= header.timing.freshUntilMs) return undefined
  // An unknown format can't be patched, so it is removed like an entry with no stale time.
  const staleMs = header ? header.timing.expiresAtMs - header.timing.freshUntilMs : 0
  if (staleMs <= 0) return { header: Buffer.alloc(0), ttlMs: 0 }
  const out = Buffer.from(bytes)
  out.writeDoubleBE(now, 8)
  out.writeDoubleBE(now + staleMs, 16)
  return { header: out, ttlMs: Math.ceil(staleMs) }
}

export function encodeEnvelope<T>(
  value: T,
  timing: SwrEntryTiming,
  codec: SwrCodec<T>,
  compression: ResolvedCompression,
) {
  const payload = codec.encode(value)
  const compressed =
    compression.level > 0 && payload.byteLength >= compression.minBytes
      ? compress(payload, compression.level)
      : payload
  const smaller = compressed.byteLength < payload.byteLength
  const body = smaller ? compressed : payload

  const out = Buffer.allocUnsafe(ENVELOPE_HEADER_SIZE + body.byteLength)
  out[0] = FORMAT_VERSION
  out[1] = 0
  out.writeUInt16BE(ENVELOPE_HEADER_SIZE, 2)
  out[4] = smaller ? COMPRESSION_ZSTD : COMPRESSION_NONE
  out.fill(0, 5, 8)
  out.writeDoubleBE(timing.freshUntilMs, 8)
  out.writeDoubleBE(timing.expiresAtMs, 16)
  out.writeDoubleBE(timing.cachedAtMs, 24)
  out.set(body, ENVELOPE_HEADER_SIZE)
  return { buffer: out, payload }
}

function compress(payload: Uint8Array, level: number) {
  return zlib.zstdCompressSync(payload, {
    params: {
      [zlib.constants.ZSTD_c_compressionLevel]: level,
      // Without a checksum, a corrupt payload can decompress into a wrong value.
      [zlib.constants.ZSTD_c_checksumFlag]: 1,
    },
  })
}

export function readEnvelopePayload(buffer: Uint8Array, header: EnvelopeHeader) {
  const payload = buffer.subarray(header.headerLength)
  return header.compression === COMPRESSION_ZSTD ? zlib.zstdDecompressSync(payload) : payload
}

// Copy a view that shares a much larger ArrayBuffer (Node's Buffer pool, a Redis reply, or a
// reused codec buffer) so memory entries don't keep it alive. Buffer#slice doesn't copy.
export function ownBytes(payload: Uint8Array) {
  return payload.byteLength * 2 < payload.buffer.byteLength ? new Uint8Array(payload) : payload
}
