---
title: Prevent cache stampedes in Node.js with Redis
description: Why a plain Redis cache-aside pattern causes cache stampedes, and how swr-redis lets one caller fetch while every other caller waits or serves stale data.
---

A cache stampede (also called a thundering herd or dogpile) happens when a
popular key expires and every request that misses it queries your database at
the same time. The database slows down, more requests miss while they wait, and
a single expiring key can take down the source the cache was meant to protect.

## Why cache-aside stampedes

The common cache-aside pattern checks Redis, and on a miss, fetches and writes
the result:

```ts
async function getUser(id: string) {
  const cached = await redis.get(`user:${id}`)
  if (cached) return JSON.parse(cached)

  // Every request that misses runs this query, all at once.
  const user = await db.getUser(id)
  await redis.set(`user:${id}`, JSON.stringify(user), {
    expiration: { type: 'EX', value: 120 },
  })
  return user
}
```

Nothing coordinates the misses. If 20 app instances each receive 50 requests
for `user:u_123` in the moment after it expires, the database sees up to 1,000
identical queries. An in-process deduplication map only brings that down to 20,
one per instance.

## Coordinate fetches across processes

`swr-redis` coordinates through Redis itself, so normally only one process
fetches a key at a time:

```ts
import { createSwrClient } from 'swr-redis'
import { msgpackrCodec } from 'swr-redis/codecs/msgpackr'

const swr = createSwrClient({ redis, codec: msgpackrCodec(), ttl: 120 })

const userCache = swr.cache({
  key: (userId: string) => `user:${userId}`,
  fetch: (userId, { signal }) => db.getUser(userId, { signal }),
})

const user = await userCache.get('u_123')
```

Take two app instances, A and B, that request `u_123` at the same moment.

**Cold miss.** Neither instance has a value. A takes a short per-key lock in
Redis and calls `fetch`. B finds the lock and waits until A writes the entry.
Both return the same value, and the database sees one query.

**Stale entry.** After `ttl`, the entry is stale but still usable until
`ttl + stale` (by default `stale` is `ttl * 4`). A and B both return the stale
value immediately, and whichever takes the lock refreshes it in the
background. The database again sees one query, and no caller waits for it.

**Failing source.** If A's fetch throws or exceeds `fetchTimeout`, the key
waits for `failureCooldown` (default 1s) before any process retries, instead
of every caller retrying at once. Callers with an unexpired stale value keep
getting it while the source recovers.

**Crashed fetcher.** The lock renews while `fetch` runs. If the process dies,
the lock expires after `lockTtl` (default 3s), and another caller takes over.

**Limits.** The lock prevents stampedes but doesn't guarantee that `fetch` runs
exactly once. A pause longer than `lockTtl` or a Redis failover can let a
second process fetch the same key, and during a Redis outage the
`'availability'` strategy fetches independently in each cache instance. A fetch
that lost its lock never overwrites a newer value, but the fetch itself still
runs, so make sure `fetch` is safe to call more than once for the same key.

To trade freshness for latency, bound how long callers wait, or run on
serverless platforms, see
[stale data, timeouts, and failures](/swr-redis/stale-and-failures/). To set
up a client, see [getting started](/swr-redis/).
