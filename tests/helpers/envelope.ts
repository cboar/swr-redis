import { v8Codec } from '../../src/codecs/v8.ts'
import {
  encodeEnvelope as encode,
  readEnvelopeHeader,
  readEnvelopePayload,
} from '../../src/envelope.ts'
import { resolveCompression } from '../../src/options.ts'
import type { SwrClientOptions, SwrCodec, SwrEntryTiming } from '../../src/types.ts'

// Shared by every test client so core tests don't depend on an optional peer.
export const testCodec = v8Codec()

type EnvelopeFields<T> = SwrEntryTiming & { value: T }

export function encodeEnvelope<T>(
  envelope: EnvelopeFields<T>,
  codec: SwrCodec<T> = testCodec,
  compression?: SwrClientOptions['compression'],
): Buffer {
  return encode(envelope.value, envelope, codec, resolveCompression(compression)).buffer
}

export function decodeEnvelope<T>(
  buffer: Uint8Array,
  codec: SwrCodec<T> = testCodec,
): EnvelopeFields<T> {
  const header = readEnvelopeHeader(buffer)!
  return {
    value: codec.decode(readEnvelopePayload(buffer, header)),
    ...header.timing,
  }
}
