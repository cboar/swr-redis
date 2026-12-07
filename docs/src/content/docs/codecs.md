---
title: Codecs and compression
description: Pick a built-in codec (msgpackr, v8, bson, json), write a custom SwrCodec, and configure payload compression.
---

`createSwrClient` requires a `codec`. Processes sharing a key must use the same
codec, and changing the codec or cached value shape requires a new key version
(such as `:v2`).

## `msgpackr`

```ts
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'
```

Good general default. Compact and fast, preserves rich JS types (`Date`, `Map`,
`Set`, `bigint`, typed arrays, `Buffer`, `RegExp`, `Error`, and cycles), and
works across Node versions. Requires `npm install msgpackr`.

## `v8`

```ts
import { v8Codec } from 'swr-redis/codecs/v8'
```

Zero-dependency codec using `node:v8` structured serialization. Lossless for
Node values, but its format follows the Node version, so reads fail across a
rolling Node upgrade when older processes read entries written by newer ones.

## `bson`

```ts
import { BSON } from 'mongodb'
import { bsonCodec } from 'swr-redis/codecs/bson'

const swr = createSwrClient({ redis, codec: bsonCodec({ BSON, from: db }) })
```

For MongoDB documents (`ObjectId`, `Decimal128`, etc.). Pass `BSON` from
`mongodb` (or the same `bson` copy that creates your values), and pass a
`MongoClient`, `Db`, or `Collection` as `from` to inherit its type options (or
override individual options with `deserialize`).

## `json`

```ts
import { jsonCodec } from 'swr-redis/codecs/json'
```

Zero-dependency UTF-8 JSON for cross-language sharing. Values JSON cannot
represent lose their types (`Date` becomes a string, `bigint` throws, and `Map`,
`Set`, and `Buffer` become plain objects) unless you pass
`{ replacer, reviver }`.

## Custom codec

Implement `SwrCodec<T>` for a typed per-cache codec or `SwrGenericCodec` for a
client-wide codec. TypeScript cannot verify that a generic codec decodes back
to the stored type. Return fresh bytes from `encode` without overwriting them
later, and never mutate the `bytes` passed to `decode`, since returned values
may hold views into them.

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

Payloads of 256 bytes or more are zlib-compressed at level `1` by default. Pass
`compression: false` or `level: 0` to disable it, or `{ level, minBytes }` to
tune it (`level` `0` to `9`). Changing compression settings doesn't require a
new key version.

Entries in an unknown format are treated as misses (never served stale) and
refetched while emitting an `unreadable`
[error event](/swr-redis/observability/#error-event-reasons). A decode or
decompression failure emits `unreadable` and the read throws (it is not
refetched), so invalidate the key or bump its version.
