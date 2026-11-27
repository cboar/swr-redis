import v8 from 'node:v8'
import type { SwrCodec } from '../types.ts'

/** Node's structured serialization. Lossless for Node values; the format follows the Node version. */
export function v8Codec(): SwrCodec<any> {
  return { encode: v8.serialize, decode: v8.deserialize }
}
