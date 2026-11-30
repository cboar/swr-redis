import type { SwrGenericCodec } from '../types.ts'

// Only the read options that change which JS types a hit returns.
const TYPE_OPTIONS = [
  'promoteLongs',
  'promoteValues',
  'promoteBuffers',
  'useBigInt64',
  'bsonRegExp',
] as const

export type BsonTypeOptions = { [K in (typeof TYPE_OPTIONS)[number]]?: boolean }

export interface BsonModule {
  serialize(document: { v: unknown }): Uint8Array
  deserialize(bytes: Uint8Array, options: BsonTypeOptions): Record<string, unknown>
}

export interface BsonCodecOptions {
  /** `BSON` imported from the `mongodb` or `bson` package */
  BSON: BsonModule
  /** MongoClient, Db, or Collection to inherit read options from. */
  from?: { readonly bsonOptions: BsonTypeOptions }
  deserialize?: BsonTypeOptions
}

export function bsonCodec({ BSON, from, deserialize }: BsonCodecOptions): SwrGenericCodec {
  const options: BsonTypeOptions = {}
  for (const key of TYPE_OPTIONS) {
    const value = deserialize?.[key] ?? from?.bsonOptions[key]
    if (value !== undefined) options[key] = value
  }
  return {
    encode: (value) => BSON.serialize({ v: value }), // BSON's top level must be a document
    decode: <T>(bytes: Uint8Array) => BSON.deserialize(bytes, options).v as T,
  }
}
