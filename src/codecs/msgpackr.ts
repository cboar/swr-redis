import { Packr } from 'msgpackr'
import type { SwrGenericCodec } from '../types.ts'

// Changing these changes the stored format.
const FORMAT = {
  structuredClone: true,
  moreTypes: true,
  int64AsType: 'bigint',
  mapsAsObjects: false,
} as const

/** Stores values with `msgpackr`, keeping types such as `Date`, `Map`, `Set` and `bigint`. */
export function msgpackrCodec(): SwrGenericCodec {
  // copyBuffers copies decoded binary fields so they don't hold onto the input buffer.
  const packr = new Packr({ ...FORMAT, copyBuffers: true })
  return {
    encode: (value) => packr.pack(value),
    // Binary fields decode as Buffers only from a Buffer input.
    decode: (bytes) =>
      packr.unpack(
        Buffer.isBuffer(bytes)
          ? bytes
          : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
      ),
  }
}
