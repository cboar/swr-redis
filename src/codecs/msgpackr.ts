import { Packr } from 'msgpackr'
import type { SwrCodec } from '../types.ts'

// These options define the stored format. Changing any of them requires a namespace bump.
const FORMAT = {
  structuredClone: true, // cycles, shared references, Map, Set, Error, RegExp
  moreTypes: true, // typed arrays and other extended types
  int64AsType: 'bigint',
  mapsAsObjects: false, // decode Map as Map
} as const

/** MessagePack via `msgpackr`, preserving most JS values. Requires the `msgpackr` package. */
export function msgpackrCodec(): SwrCodec<any> {
  // Not part of FORMAT: it changes neither the stored bytes nor decoded types; copied binary
  // fields just don't keep a large input alive.
  const packr = new Packr({ ...FORMAT, copyBuffers: true })
  return {
    encode: (value) => packr.pack(value),
    // unpack returns binary fields as Buffers only for a Buffer input.
    decode: (bytes) =>
      packr.unpack(
        Buffer.isBuffer(bytes)
          ? bytes
          : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
      ),
  }
}
