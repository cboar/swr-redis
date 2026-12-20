import type { SwrGenericCodec } from '../types.ts'

// Only the read options that change which JS types a hit returns.
const TYPE_OPTIONS = [
  'promoteLongs',
  'promoteValues',
  'promoteBuffers',
  'useBigInt64',
  'bsonRegExp',
] as const

type BsonTypeOptions = { [K in (typeof TYPE_OPTIONS)[number]]?: boolean }

interface BsonModule {
  serialize(document: { v: unknown }): Uint8Array
  deserialize(bytes: Uint8Array, options: BsonTypeOptions): Record<string, unknown>
}

export interface BsonCodecOptions {
  /** Pass `BSON` from the `mongodb` or `bson` package that creates your values. */
  BSON: BsonModule
  /**
   * Copies the BSON type options of a `MongoClient`, `Db` or `Collection`, so cached values decode
   * to the same types as query results.
   */
  from?: { readonly bsonOptions: BsonTypeOptions }
  /** Sets BSON type options, overriding any copied from `from`. */
  deserialize?: BsonTypeOptions
}

/** Stores values as BSON, for MongoDB documents with types such as `ObjectId` and `Decimal128`. */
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
