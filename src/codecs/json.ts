import type { SwrGenericCodec } from '../types.ts'

const EMPTY = new Uint8Array(0)
const decoder = new TextDecoder()

export interface JsonCodecOptions {
  replacer?: (this: unknown, key: string, value: unknown) => unknown
  reviver?: (this: unknown, key: string, value: unknown) => unknown
}

/**
 * Stores values as JSON. Pass `replacer` and `reviver` to keep types JSON can't represent, such as
 * `Date`, `Map` and `bigint`.
 */
export function jsonCodec({ replacer, reviver }: JsonCodecOptions = {}): SwrGenericCodec {
  return {
    // JSON.stringify(undefined) handled to preserve top-level undefined.
    encode: (value) => {
      const text = JSON.stringify(value, replacer)
      return text === undefined ? EMPTY : Buffer.from(text)
    },
    decode: (bytes) =>
      bytes.byteLength === 0 ? undefined : JSON.parse(decoder.decode(bytes), reviver),
  }
}
