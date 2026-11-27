import type { SwrCodec } from '../types.ts'

// Only the read options that change which JS types a hit returns.
const TYPE_OPTIONS = [
  'promoteLongs',
  'promoteValues',
  'promoteBuffers',
  'useBigInt64',
  'bsonRegExp',
] as const

export type BsonTypeOptions = { [K in (typeof TYPE_OPTIONS)[number]]?: boolean }

// Structural, so neither `bson` nor `mongodb` is a dependency.
export interface BsonModule {
  serialize(document: { v: unknown }): Uint8Array
  deserialize(bytes: Uint8Array, options: BsonTypeOptions): Record<string, unknown>
}

export interface BsonCodecOptions {
  /** `BSON` from `mongodb` (or `bson`): the same copy that creates your values. */
  BSON: BsonModule
  /** MongoClient, Db, or Collection whose read options cache hits should match. */
  from?: { readonly bsonOptions: BsonTypeOptions }
  /** Overrides applied after `from`, for example to match a query's own options. */
  deserialize?: BsonTypeOptions
}

/** BSON via the app's own `BSON`, decoding cache hits as the MongoDB driver does. */
export function bsonCodec({ BSON, from, deserialize }: BsonCodecOptions): SwrCodec<any> {
  const options: BsonTypeOptions = {}
  for (const key of TYPE_OPTIONS) {
    if (from?.bsonOptions[key] !== undefined) options[key] = from.bsonOptions[key]
  }
  Object.assign(options, deserialize)
  return {
    encode: (value) => BSON.serialize({ v: value }), // BSON's top level must be a document
    decode: (bytes) => BSON.deserialize(bytes, options).v,
  }
}
