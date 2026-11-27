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
  const packr = new Packr(FORMAT)
  return { encode: (value) => packr.pack(value), decode: (bytes) => packr.unpack(bytes) }
}
