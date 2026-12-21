---
title: Codecs and compression
description: Pick a built-in codec (msgpackr, v8, bson, json), write a custom SwrCodec, and configure payload compression.
---

`createSwrClient` requires a `codec`. Every process that reads or writes the
same key must use the same codec. When you change the codec or the shape of
cached values, change the key version too, such as from `:v1` to `:v2`.

## `msgpackr`

```ts
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'
```

Use `msgpackr` as a general default. It is compact and fast, works across
Node.js versions, and keeps JavaScript types such as `Date`, `Map`, `Set`,
`bigint`, typed arrays, `Buffer`, `RegExp`, `Error`, and circular references.
Install it with `npm install msgpackr`.

## `v8`

```ts
import { v8Codec } from 'swr-redis/codecs/v8'
```

Use `v8` if you don't want to install another package. It uses `node:v8`
serialization, which keeps types such as `Date`, `Map`, `Set`, `bigint`, typed
arrays, and circular references. Newer Node.js versions can read values written by older ones, but older versions may fail to
read values written by newer ones, such as during a rolling upgrade. See the
[Node.js serialization API](https://nodejs.org/api/v8.html#serialization-api).

## `bson`

```ts
import { BSON } from 'mongodb'
import { bsonCodec } from 'swr-redis/codecs/bson'

const swr = createSwrClient({ redis, codec: bsonCodec({ BSON, from: db }) })
```

Use `bson` for MongoDB documents with types such as `ObjectId` and `Decimal128`.
Pass `BSON` from `mongodb`, or from the same `bson` package that creates your
values. Pass a `MongoClient`, `Db`, or `Collection` as `from` to reuse its type
options. To change individual options, pass `deserialize`.

## `json`

```ts
import { jsonCodec } from 'swr-redis/codecs/json'
```

Use `json` when your values are plain JSON data. It has no dependencies. Values
that JSON cannot represent lose their types: a `Date` becomes a string, a
`bigint` throws, and `Map`, `Set`, and `Buffer` become plain objects. Pass
`{ replacer, reviver }` to keep them.

## Custom codec

Implement `SwrCodec<T>` for a typed per-cache codec or `SwrGenericCodec` for a
client-wide codec. TypeScript cannot verify that a generic codec decodes back
to the stored type. Return fresh bytes from `encode` without overwriting them
later. Never change the `bytes` passed to `decode`, because a decoded value, such
as a `Buffer`, can share memory with them.

```ts
import type { SwrCodec } from 'swr-redis'

const countsCodec: SwrCodec<Map<string, number>> = {
  encode: (counts) => Buffer.from(JSON.stringify([...counts])),
  decode: (bytes) => new Map(JSON.parse(Buffer.from(bytes).toString())),
}

const featureCounts = swr.cache({
  key: 'feature-counts:v1',
  codec: countsCodec,
  fetch: () => db.loadFeatureCounts(),
})
```

## Compression

By default, the cache compresses values of 2048 bytes or more with Zstandard at
level 2. Pass `compression: false` to turn it off, or `{ level, minBytes }` to
tune it. `level` goes from 0 to 19, and 0 also turns it off. Higher levels make
values smaller but take longer to compress. You can change compression settings
without changing the key version.

If the cache finds a value in an unknown format, it treats the value as missing
and fetches a new one. It never serves that value as stale. If a value fails to
decode or decompress, the read throws instead. Invalidate the key or change its
version to recover. Both cases emit an `unreadable`
[error event](/swr-redis/observability/#error-event-reasons).
