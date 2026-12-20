---
title: Prevent cache stampedes in Node.js with Redis
description: Why a plain Redis cache-aside pattern causes cache stampedes, and how swr-redis lets one caller fetch while every other caller waits or serves stale data.
---

A cache stampede (also called a thundering herd) happens when a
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

`swr-redis` coordinates through Redis itself, so one process fetches a key while
the others wait or serve the stale value:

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

**Missing value.** Neither instance has a value. A takes a short per-key lock in
Redis and calls `fetch`. B finds the lock and waits until A writes the entry.
Both return the same value, and the database sees one query.

**Stale value.** After `ttl`, the value is stale but can still be served until
`ttl + stale`. By default, `stale` is four times `ttl`. A and B both return the stale
value immediately, and whichever takes the lock refreshes it in the
background. The database again sees one query, and no caller waits for it.

**Failing source.** If A's fetch throws or exceeds `fetchTimeout`, no process
retries the key until `failureCooldown` ends, 1 second by default. Callers don't
all retry at once. Callers with an unexpired stale value keep
getting it while the source recovers.

**Crashed process.** The lock renews while `fetch` runs. If the process dies,
the lock expires after `lockTtl`, 3 seconds by default, and another caller
takes over.

**Limits.** A fetch that lost its lock never overwrites a newer value, but
`fetch` can still run more than once for the same key. Make sure `fetch` is safe
to repeat.

To trade freshness for latency, bound how long callers wait, or run on
serverless platforms, see
[stale data, timeouts, and failures](/swr-redis/stale-and-failures/).
