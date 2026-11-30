---
title: Codecs and compression
description: Pick a built-in codec (msgpackr, v8, bson, json), write a custom SwrCodec, and configure payload compression.
---

`createSwrClient` requires a `codec`. Processes sharing a key must use the same
codec. A new codec cannot read entries written by the old one, so bump a version
segment in your key when you change codecs.

## `msgpackr`

```ts
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

const swr = createSwrClient({ redis, codec: msgpackrCodec() })
```

Good general default. Compact and fast, preserves rich JS types (`Date`, `Map`,
`Set`, `bigint`, typed arrays, `Buffer`, `RegExp`, `Error`, and cycles), and
works across Node versions and runtimes. Requires `npm install msgpackr`.

## `v8`

```ts
import { v8Codec } from 'swr-redis/codecs/v8'

const swr = createSwrClient({ redis, codec: v8Codec() })
```

Zero-dependency codec using Node's `node:v8` structured serialization. Lossless
for Node values, but its format follows the Node version. During a rolling
Node upgrade, older processes cannot read entries written by newer ones (reads
throw).

## `bson`

```ts
import { BSON } from 'mongodb'
import { bsonCodec } from 'swr-redis/codecs/bson'

const swr = createSwrClient({
  redis,
  codec: bsonCodec({ BSON, from: db }),
})
```

For MongoDB documents (`ObjectId`, `Decimal128`, etc.). Pass `BSON` from
`mongodb` (or `bson`), the same copy that creates your values. Pass a
`MongoClient`, `Db`, or `Collection` as `from` to inherit the driver's type
options. Use `deserialize` to override individual options for a cache or query.

## `json`

```ts
import { jsonCodec } from 'swr-redis/codecs/json'

const swr = createSwrClient({ redis, codec: jsonCodec() })
```

Zero-dependency UTF-8 JSON for entries read by other services or languages.
By default, values that JSON can't represent don't come back from the cache as
the same type you stored: `Date` becomes a string, `bigint` throws, and `Map`,
`Set`, and `Buffer` come back as plain objects. Pass `{ replacer, reviver }` to
convert them.

## Custom codec

Implement `SwrCodec<T>` for a typed per-cache codec, or `SwrGenericCodec` for
a serializer that handles any value (like the built-ins). TypeScript can't
check what a generic codec gives back, so make sure that a value read from the
cache has the same type as the value you stored. For example, the `json` codec
turns a `Date` into a string. See the notes on each built-in above.

- Return fresh bytes from each `encode` call. Do not overwrite them later,
  because values returned to callers or kept in memory may hold views into them.
- Do not mutate the `bytes` passed to `decode`. Decoded values may hold views
  into them (for example, `Buffer` or `Uint8Array` fields).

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

Compression runs after `codec.encode`. Payloads of 256 bytes or more are
zlib-compressed at level `1` by default. Pass `compression: false` or
`level: 0` to disable it, or `{ level, minBytes }` to tune it (`level` `0`–`9`).
You can change compression settings without invalidating existing keys.

Decode and decompression errors throw unless an unexpired stale value is
available. Entries in an unknown format are treated as misses. See
[failure strategies](/swr-redis/consistency/#failure-strategies) and
[error events](/swr-redis/observability/#error-event-reasons) for details.
