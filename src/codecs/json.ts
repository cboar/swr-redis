import type { SwrCodec } from '../types.ts'

const EMPTY = new Uint8Array(0)
const decoder = new TextDecoder()

export interface JsonCodecOptions {
  replacer?: (this: unknown, key: string, value: unknown) => unknown
  reviver?: (this: unknown, key: string, value: unknown) => unknown
}

/** UTF-8 JSON, for entries other services or languages read. Loses non-JSON types. */
export function jsonCodec({ replacer, reviver }: JsonCodecOptions = {}): SwrCodec<any> {
  return {
    // JSON.stringify(undefined) returns undefined, so store it as an empty payload.
    encode: (value) => {
      const text = JSON.stringify(value, replacer)
      return text === undefined ? EMPTY : Buffer.from(text)
    },
    decode: (bytes) =>
      bytes.byteLength === 0 ? undefined : JSON.parse(decoder.decode(bytes), reviver),
  }
}
