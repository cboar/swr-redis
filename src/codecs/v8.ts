import v8 from 'node:v8'
import type { SwrGenericCodec } from '../types.ts'

/**
 * Stores values with `node:v8` serialization. Older Node.js versions may fail to read values
 * written by newer ones, such as during a rolling upgrade.
 */
export function v8Codec(): SwrGenericCodec {
  return { encode: v8.serialize, decode: v8.deserialize }
}
