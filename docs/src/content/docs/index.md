---
title: Stale-while-revalidate Redis cache for Node.js
description: Get started with swr-redis, a typed Redis cache for Node.js that serves stale values while one process refreshes them and prevents cache stampedes.
head:
  - tag: meta
    attrs:
      property: og:type
      content: website
---

`swr-redis` caches data loader results in Redis. Stale entries are served while
one process refreshes them, and concurrent misses wait on one fetch instead of
querying your database in parallel, which prevents cache stampedes.

## Install

```sh
npm install swr-redis redis msgpackr
```

The package is ESM-only, requires Node.js 22+, and works with `redis`
(node-redis, connected before the first cache call) or `ioredis` across
Standalone, Sentinel, and Cluster (`msgpackr` is optional and only needed for
`msgpackrCodec()`, see [codecs](/swr-redis/codecs/)).

## Create a client

Create one client per Redis connection and namespace prefix:

```ts
import { createClient } from 'redis'
import { createSwrClient } from 'swr-redis'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

const redis = createClient({ url: process.env.REDIS_URL })
redis.on('error', (err) => console.error('Redis client error', err))

const swr = createSwrClient({
  redis,
  codec: msgpackrCodec(),
  prefix: 'my-app:prod',
  ttl: 120,
  stale: 480,
})

// Connect anywhere in your startup, before the first cache call.
await redis.connect()
```

`createSwrClient` doesn't need a connection, but call `redis.connect()` before
the first cache call. A client that was never connected fails every command,
and the default `'availability'` strategy then fetches straight from your
source on every call.

`prefix` isolates every key per app and environment, while `ttl` and `stale`
set fresh and stale lifetimes in seconds (default `stale` is
`({ ttl }) => ttl * 4`). Your application owns the `redis` connection and closes
it on shutdown.

## Define a cache

Pair a key builder with a loader (`name` labels telemetry in
[observability](/swr-redis/observability/)):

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

For a single-entry cache, pass a string `key`:

```ts
const settingsCache = swr.cache({
  key: 'settings:v1',
  fetch: () => db.getSettings(),
})
```

`get()`, `invalidate()`, and `key()` then take no arguments, so pass `undefined`
when supplying a second argument like `settingsCache.set(undefined, value)` or
`settingsCache.get(undefined, { memory: false })`.

## Read cached values

Pass a `signal` to bound how long a call waits without aborting a shared fetch:

```ts
const user = await userCache.get('u_123', {
  signal: AbortSignal.timeout(2_500),
})
```

Call `getWithMeta()` when you need `{ value, source, timing }` alongside the
result (`source` is `'memory'`, `'redis'`, `'fetch'`, or `'direct'`). `timing`
holds the value's write time and deadlines (`cachedAtMs`, `freshUntilMs`,
`expiresAtMs`), which you can use to report its age, and is absent when nothing
was cached.

## Update cached values

Always update your source of truth before calling `set`, `invalidate`, or
`invalidateKeys`, and don't let `fetch` read from a lagging replica. A fetch
already in flight can still finish and repopulate the cache after your write or
invalidation.

```ts
const updatedUser = await db.updateUser('u_123', { name: 'Ada' })
await userCache.set('u_123', updatedUser)
```

Call `userCache.invalidate('u_123')` to remove an entry instead, or
`swr.invalidateKeys([userCache.key('u_123'), userCache.key('u_456')])` to
remove several keys at once.

## Before you deploy

- **Include every input in the key**, such as tenant, permission scope, locale,
  and filters.
- **Version your keys.** Bump a version segment like `:v2` whenever the cached
  shape or codec changes.
- **Configure lifecycle hooks.** In serverless runtimes set
  `runtime: 'serverless'` or pass `waitUntil`, and on servers call
  `await swr.drain()` before closing Redis (see
  [background refresh lifecycle](/swr-redis/stale-and-failures/#background-refresh-lifecycle)).
- **Memory caching is per process.** Invalidations in one process leave copies
  in other clients readable until their `ttl` ends, or for up to
  `memory.maxTtl` if you set one (see
  [cache values in memory](/swr-redis/configuration/#cache-values-in-memory)).
