# swr-redis

Stale-while-revalidate Redis cache for Node.js and TypeScript. Serve cached values instantly, refresh them in the background, and protect your database from cache stampedes with a distributed fetch lock. Works with ioredis and node-redis on Standalone, Sentinel and Cluster, with an optional in-memory LRU cache.

[Documentation](https://cboar.github.io/swr-redis/) · [npm package](https://www.npmjs.com/package/swr-redis) · [GitHub](https://github.com/cboar/swr-redis)

> [!IMPORTANT]
> This branch is **v2**, which is in development and not yet published to npm. `npm install swr-redis` installs v1, documented on the [`v1` branch](https://github.com/cboar/swr-redis/tree/v1#readme).

## Install

```sh
npm install swr-redis redis msgpackr
```

ESM-only, requires Node.js 24+, and works with `redis` (node-redis, after `connect()`) or `ioredis` across Standalone, Sentinel, and Cluster (`msgpackr` is only needed for `msgpackrCodec()`).

## Quick start

```ts
import { createClient } from 'redis'
import { createSwrClient } from 'swr-redis'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

interface User {
  id: string
  name: string
}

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

const userCache = swr.cache({
  name: 'users',
  key: (userId: string) => `user:${userId}`,
  fetch: (userId, { signal }): Promise<User | null> => db.getUser(userId, { signal }),
})

const user = await userCache.get('u_123') // User | null

const updatedUser = await db.updateUser('u_123', { name: 'Ada' })
await userCache.set('u_123', updatedUser)
await userCache.invalidate('u_123')
```

## Key behaviors

- **Codec required.** Pass a `codec` to `createSwrClient` (`msgpackr`, `v8`, `bson`, `json`, or a custom codec). See [Codecs](https://cboar.github.io/swr-redis/codecs/).
- **Stale reads and stampede protection.** Stale reads return immediately while one process refreshes in the background (or wait up to `staleWait`). On a miss, a Redis lock lets one process fetch while concurrent callers wait, so a popular key can't cause a cache stampede.
- **Lifecycle.** In serverless runtimes, set `runtime: 'serverless'` or pass `waitUntil`. On long-lived servers, call `await swr.drain()` before closing Redis. See [Stale handling](https://cboar.github.io/swr-redis/consistency/#stale-handling).
- **Redis outages.** Both strategies serve an unexpired stale value when one is available. Otherwise `'availability'` (default) runs one shared direct fetch per key per cache instance without caching, while `'protect-source'` rejects with `SwrRedisError`. See [Failure strategies](https://cboar.github.io/swr-redis/consistency/#failure-strategies).

Version your cache keys whenever the cached shape or codec changes, and review the [before you deploy](https://cboar.github.io/swr-redis/#before-you-deploy) checklist before shipping.

## Documentation

- [Getting started](https://cboar.github.io/swr-redis/)
- [Codecs](https://cboar.github.io/swr-redis/codecs/)
- [Configuration](https://cboar.github.io/swr-redis/configuration/)
- [Fetch results](https://cboar.github.io/swr-redis/fetch-results/)
- [Consistency & failures](https://cboar.github.io/swr-redis/consistency/)
- [Observability & errors](https://cboar.github.io/swr-redis/observability/)
