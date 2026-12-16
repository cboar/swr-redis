[![swr-redis: stale-while-revalidate Redis cache for Node.js and TypeScript](https://raw.githubusercontent.com/cboar/swr-redis/main/docs/public/og-image.png)](https://cboar.github.io/swr-redis/)

# swr-redis

[![npm version](https://img.shields.io/npm/v/swr-redis)](https://www.npmjs.com/package/swr-redis)
[![Release](https://github.com/cboar/swr-redis/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/cboar/swr-redis/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/npm/l/swr-redis)](https://github.com/cboar/swr-redis/blob/main/LICENSE)

Stale-while-revalidate Redis cache for Node.js and TypeScript. Works with ioredis and node-redis on Standalone, Sentinel and Cluster.

[Documentation](https://cboar.github.io/swr-redis/) · [npm package](https://www.npmjs.com/package/swr-redis) · [GitHub](https://github.com/cboar/swr-redis)

## Features

- **[Stampede protection](https://cboar.github.io/swr-redis/cache-stampede/):** a per-key Redis lock lets one process fetch a missing or stale key while the others wait or keep serving stale data.
- **Stale-while-revalidate:** stale values return immediately while the refresh runs in the background (or callers wait up to `staleWait`).
- **Optional in-memory LRU:** a per-process memory tier in front of Redis serves fresh entries without a Redis round trip, with per-cache or per-call opt-out.
- **Redis outage handling:** if Redis is down, callers still get unexpired stale values. Without one, the cache either fetches straight from your source (the default) or throws to protect it.
- **Failing-source protection:** `fetchTimeout` bounds every fetch, and `failureCooldown` limits a failing source to about one attempt per key per cooldown across all processes.
- **Serverless and long-lived servers:** background refreshes run through `waitUntil` or inline with `runtime: 'serverless'`, and `drain()` finishes them before shutdown.
- **And more:** zero runtime dependencies, built-in codecs (msgpackr, v8, bson, json) or your own, payload compression, per-value TTLs, `AbortSignal` support, inferred TypeScript key and value types, telemetry event hooks, read metadata (hit source and timing), and optionally skipping the cache or writing related keys from a fetch.

## Install

```sh
npm install swr-redis redis msgpackr
```

ESM-only, requires Node.js 22+, and works with `redis` (node-redis, connected before the first cache call) or `ioredis` across Standalone, Sentinel, and Cluster (`msgpackr` is only needed for `msgpackrCodec()`).

## Quick start

```ts
import { createClient } from 'redis'
import { createSwrClient } from 'swr-redis'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

interface User {
  id: string
  name: string
}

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

const userCache = swr.cache({
  name: 'users',
  key: (userId: string) => `user:${userId}`,
  fetch: (userId, { signal }): Promise<User | null> => db.getUser(userId, { signal }),
})

const user = await userCache.get('u_123') // User | null

const updatedUser = await db.updateUser('u_123', { name: 'Ada' })
await userCache.set('u_123', updatedUser)

await db.deleteUser('u_456')
await userCache.invalidate('u_456')
```

## Before you deploy

- **Codec required.** Pass a `codec` to `createSwrClient` (`msgpackr`, `v8`, `bson`, `json`, or a custom codec). See [Codecs](https://cboar.github.io/swr-redis/codecs/).
- **Lifecycle.** In serverless runtimes, set `runtime: 'serverless'` or pass `waitUntil`. On long-lived servers, call `await swr.drain()` before closing Redis. See [Background refresh lifecycle](https://cboar.github.io/swr-redis/stale-and-failures/#background-refresh-lifecycle).
- **Version your keys** whenever the cached shape or codec changes.

Review the full [before you deploy](https://cboar.github.io/swr-redis/#before-you-deploy) checklist before shipping.

## Documentation

- [Getting started](https://cboar.github.io/swr-redis/)
- [Cache stampedes](https://cboar.github.io/swr-redis/cache-stampede/)
- [Codecs](https://cboar.github.io/swr-redis/codecs/)
- [Configuration](https://cboar.github.io/swr-redis/configuration/)
- [Fetch results](https://cboar.github.io/swr-redis/fetch-results/)
- [Stale data & failures](https://cboar.github.io/swr-redis/stale-and-failures/)
- [Paginated lists](https://cboar.github.io/swr-redis/pagination/)
- [Observability & errors](https://cboar.github.io/swr-redis/observability/)
