---
title: Codecs and compression
description: Pick a built-in codec (msgpackr, v8, bson, json), write a custom SwrCodec, and configure payload compression.
---

`createSwrClient` requires a `codec`, and any cache can override it. Processes
sharing a key must use the same codec; changing a codec cannot decode old
entries, so bump a version segment in your key.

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
`MongoClient`, `Db`, or `Collection` as `from` so cache hits decode with the
driver's type options, and `deserialize` to override them for a specific cache
or query.

## `json`

```ts
import { jsonCodec } from 'swr-redis/codecs/json'

const swr = createSwrClient({ redis, codec: jsonCodec() })
```

Zero-dependency UTF-8 JSON for entries read by other services or languages.
Loses non-JSON types (`Date` becomes a string; `Map`, `Set`, `bigint`, and
`Buffer` do not round-trip) unless handled with optional `{ replacer, reviver }`.

## Custom codec

Implement `SwrCodec<T>` (`{ encode(value: T): Uint8Array; decode(bytes: Uint8Array): T }`)
for a custom serializer or a typed per-cache codec. Both methods are
synchronous. Don't overwrite bytes after `encode` returns them, and don't modify
the bytes passed to `decode`; decoded values may reference them.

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

Compression is applied after `codec.encode`. Payloads of 256
bytes or more are zlib-compressed at level `1` by default; pass
`compression: false` or `level: 0` to disable it, or `{ level, minBytes }` to
tune it (`level` `0`–`9`). Compression settings can be changed without
invalidating existing keys.

Decode and decompression errors throw unless an unexpired stale value is
available; entries in an unknown format are treated as misses (see
[failure strategies](/swr-redis/consistency/#failure-strategies) and
[error events](/swr-redis/observability/#error-event-reasons)).
