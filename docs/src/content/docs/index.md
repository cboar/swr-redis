---
title: Stale-while-revalidate caching in Redis
description: Get started with swr-redis to define typed Redis caches that serve stale values while one process refreshes them.
head:
  - tag: meta
    attrs:
      property: og:type
      content: website
---

`swr-redis` caches the results of your data loaders in Redis. When an
entry goes stale, callers keep getting the cached value while one process
refreshes it. On a miss, one process fetches and concurrent callers wait instead
of querying your database in parallel.

## Install

```sh
npm install swr-redis redis
```

`ioredis` is fully supported too. Install it instead and pass an `ioredis`
client wherever the examples use `redis`:

```sh
npm install swr-redis ioredis
```

The example below uses `msgpackrCodec()`, which needs the optional peer
`msgpackr` (`^2.1.4`). Install it with `npm install msgpackr`. See
[codecs](/swr-redis/codecs/) for zero-dependency and MongoDB options.

The package is ESM-only, requires Node.js 24 or newer, and supports `redis`
`^6.0.0` (node-redis: call `client.connect()` first, no need to await it) or
`ioredis` `^5.11.1 || ^6.0.0`. Standalone Redis and Redis Sentinel are
supported. Redis Cluster is not supported.

## Create a client

A client holds your Redis connection and defaults shared across its caches.
Create one per connection and prefix.

```ts
import { createClient } from 'redis'
import { createSwrClient } from 'swr-redis'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

const redis = await createClient({ url: process.env.REDIS_URL })
  .on('error', (err) => console.error('Redis client error', err))
  .connect()

const swr = createSwrClient({
  redis,
  codec: msgpackrCodec(),
  prefix: 'my-app:prod',
  ttl: 120,
  stale: 480,
})
```

Later examples assume a `redis` client like this one and a `codec` such as
`msgpackrCodec()`.

`codec` serializes cached values. `prefix` namespaces every key the client
writes. Use a distinct prefix for each application and environment that shares a
Redis server. Entries stay fresh for `ttl` seconds and can be served stale for
`stale` seconds after that (default `({ ttl }) => ttl * 4`).

The client does not open or close `redis`. Close the connection when your
application shuts down.

## Define a cache

Pair a key builder with a loader. In the examples, `db` stands for your
application's data access layer.

```ts
interface User {
  id: string
  name: string
}

const userCache = swr.cache({
  name: 'users',
  key: (userId: string) => `user:${userId}`,
  fetch: (userId, { signal }): Promise<User | null> => db.getUser(userId, { signal }),
})
```

TypeScript infers the context argument from `key` and the cached value type from
`fetch`. `name` labels the cache in telemetry events; see
[observability](/swr-redis/observability/).

For a single-entry cache, pass a string `key`:

```ts
const settingsCache = swr.cache({
  name: 'settings',
  key: 'settings:v1',
  ttl: 300,
  fetch: () => db.getSettings(),
})

const settings = await settingsCache.get()
```

`get()`, `invalidate()`, and `key()` then take no context argument. Pass
`undefined` when supplying a second argument, such as
`settingsCache.set(undefined, value)` or
`settingsCache.get(undefined, { memory: false })`.

## Read cached values

`get` returns a fresh cached value, serves stale entries while refreshing (or
waits up to `staleWait`), or fetches on a miss while concurrent callers wait.
Pass a `signal` to bound how long a call waits:

```ts
const user = await userCache.get('u_123', {
  signal: AbortSignal.timeout(2_500),
})
```

A caller's `signal` cancels only that call; the shared fetch keeps running to
fill the cache.

Use `getWithMeta()` when you need per-call metadata alongside the value. It
returns `value`, `source`, and an optional `timing` object.

`source` is `'memory'`, `'redis'` (including stale values), `'fetch'` (this
call's own fetch under the lock), or `'direct'` (an uncached fallback fetch
after a Redis failure).

`timing` carries the `cachedAtMs`, `freshUntilMs`, and `expiresAtMs` timestamps
recorded by the writer. It is omitted for `'direct'` results and for `'fetch'`
results that do not commit to Redis (`SwrNoCache`, lost locks, or failed
commits).

```ts
const { value, source, timing } = await userCache.getWithMeta('u_123')
res.setHeader('X-Cache', source)
if (timing) res.setHeader('Age', Math.max(0, Math.floor((Date.now() - timing.cachedAtMs) / 1000)))
```

## Update cached values

Always update your source of truth before updating or invalidating the cache:

```ts
const updatedUser = await db.updateUser('u_123', { name: 'Ada' })
await userCache.set('u_123', updatedUser)
```

Or remove the entry so the next read fetches it:

```ts
await db.updateUser('u_123', { name: 'Ada' })
await userCache.invalidate('u_123')
```

To remove multiple keys in one call, pass an array of keys to
`swr.invalidateKeys` using `cache.key`:

```ts
await swr.invalidateKeys([userCache.key('u_123'), userCache.key('u_456')])
```

## Before you deploy

- **Put every input in the key.** Include every value that changes the result,
  such as tenant, permission scope, locale, or filter.
- **Version your keys.** Processes sharing a key must use the same `codec`. Bump
  a version segment (such as `:v2`) when the cached shape or codec changes.
- **Update the source before the cache.** A concurrent read that started before
  your `set` or `invalidate` can still fetch and write what it reads. See
  [write ordering](/swr-redis/consistency/#write-ordering).
- **Configure serverless runtimes and shutdown.** In serverless runtimes, set
  `runtime: 'serverless'` or pass `waitUntil` so refreshes aren't frozen after
  the response. On long-lived servers, call `await swr.drain()` before closing
  Redis. See
  [background refresh lifecycle](/swr-redis/consistency/#background-refresh-lifecycle).
- **Memory caching is per process.** When `memory` is enabled, invalidations in
  one process do not notify other processes. See
  [cache values in memory](/swr-redis/configuration/#cache-values-in-memory).

## Next steps

- [Codecs](/swr-redis/codecs/): built-in codecs (`msgpackr`, `v8`, `bson`,
  `json`), custom `SwrCodec`, and compression.
- [Configuration](/swr-redis/configuration/): option defaults, dynamic
  TTLs, in-memory caching, and timeouts.
- [Fetch results](/swr-redis/fetch-results/): skip caching a result or
  write related keys together.
- [Pagination](/swr-redis/pagination/): cache offset-paginated queries
  and prefetch following pages.
- [Consistency and failures](/swr-redis/consistency/): stale handling,
  timeouts, failure strategies, and write ordering.
- [Observability and errors](/swr-redis/observability/): `onEvent`
  telemetry and typed errors.
