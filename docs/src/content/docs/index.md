---
title: Stale-while-revalidate Redis cache for Node.js
description: Get started with swr-redis, a typed Redis cache for Node.js that serves stale values while one process refreshes them and prevents cache stampedes.
head:
  - tag: meta
    attrs:
      property: og:type
      content: website
---

`swr-redis` caches the results of slow or expensive calls in Redis, such as
database queries or API requests. Once a value goes stale, callers keep getting
it immediately while one process fetches the new value in the background. When
many requests miss the same key at once, only one of them calls your source,
and the rest wait for its result.

## Install

```sh
npm install swr-redis redis msgpackr
```

The package is ESM-only and requires Node.js 22.15 or later. It works with
`redis` (node-redis) or `ioredis`, on Standalone, Sentinel, and Cluster.
Install `msgpackr` only if you use `msgpackrCodec()`. See
[codecs](/swr-redis/codecs/) for the alternatives.

## Create a client

Create one client per Redis connection and namespace prefix:

```ts
import { createClient } from 'redis'
import { createSwrClient } from 'swr-redis'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

const redis = createClient({ url: process.env.REDIS_URL })
redis.on('error', (err) => console.error('Redis client error', err))
// With ioredis: const redis = new Redis(process.env.REDIS_URL)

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

`createSwrClient` doesn't need a connected client, but call `redis.connect()` before
the first cache call. ioredis connects on its own. A client that was never connected fails every command,
and the default `'availability'` strategy then fetches straight from your
source on every call.

`prefix` keeps each app and environment in its own key space. `ttl` sets how
long a value stays fresh, and `stale` sets how long it can then be served
stale, both in seconds. By default, `stale` is four times `ttl`. Your
application owns the `redis` connection and closes it on shutdown.

## Define a cache

Give each cache a `key` function and a `fetch` function.

```ts
interface User {
  id: string
  name: string
}

const userCache = swr.cache({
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

Its methods then take no key argument. Pass `undefined` in its place when you
need a later argument, such as `settingsCache.set(undefined, value)` or
`settingsCache.get(undefined, { memory: false })`.

## Read cached values

Use `get` to read a value. If the cache has no value for the key, it calls `fetch`.

```ts
const user = await userCache.get('u_123')
```

See [Cache methods](/swr-redis/cache-methods/#get-read-cached-values) to check
where a value came from or read it without calling `fetch`.

## Update cached values

Update your database first. Then call `set` to cache the new value or
`invalidate` to remove the old one.

```ts
const updatedUser = await db.updateUser('u_123', { name: 'Ada' })
await userCache.set('u_123', updatedUser)

await db.deleteUser('u_456')
await userCache.invalidate('u_456')
```

See [Cache methods](/swr-redis/cache-methods/#set-and-invalidate-update-cached-values)
to remove several keys at once or choose when to refresh a value.

## Before you deploy

- **Include every input in the key**, such as tenant, permission scope, locale,
  and filters.
- **Version your keys.** Add a version such as `:v2` to the key, and change it
  whenever the cached shape or codec changes.
- **Keep background refreshes alive.** In serverless runtimes, set
  `runtime: 'serverless'` or pass `waitUntil`. On servers, call
  `await swr.drain()` before closing Redis. See
  [background refresh lifecycle](/swr-redis/stale-and-failures/#background-refresh-lifecycle).
- **Expect memory copies to lag.** Each process keeps its own
  [memory cache](/swr-redis/configuration/#cache-values-in-memory). After an
  update in one process, other processes can serve their copy until its `ttl`
  ends, or for up to `maxTtl` if you set one.
