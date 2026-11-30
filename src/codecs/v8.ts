import v8 from 'node:v8'
import type { SwrGenericCodec } from '../types.ts'

export function v8Codec(): SwrGenericCodec {
  return { encode: v8.serialize, decode: v8.deserialize }
}
