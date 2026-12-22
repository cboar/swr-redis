---
title: Configure clients and caches
description: Option defaults and scopes, dynamic TTLs, the in-memory LRU cache, and Redis timeout and Cluster settings.
---

Set an option on `createSwrClient` to apply it to all of its caches, or on
`swr.cache` to apply it to one cache. The table shows where each option can be
set. You can destructure client and cache methods, such as
`const { get, set } = userCache`.

## Options

All durations are in seconds.

| Option | Set on | Default | Description |
| --- | --- | --- | --- |
| `redis` | Client | required | Your `redis` (node-redis) or `ioredis` client. |
| `codec` | Client, cache | required on client | Turns values into bytes and back. See [codecs](/swr-redis/codecs/). |
| `key` | Cache | required | Builds the cache key from the context. Pass a string for a cache with a single value. |
| `fetch` | Cache | required | Loads the value from your source. See [fetch results](/swr-redis/fetch-results/). |
| `ttl` | Client, cache | `120` | Sets how long a value stays fresh. A cache can also pass a [callback](#set-the-ttl-from-the-fetched-value). |
| `stale` | Client, cache | `ttl * 4` | Sets how long a value can be served stale after `ttl`. Pass `0` to never serve stale values. |
| `memory` | Client, cache, `get()`, `peek()`, `refresh()` | `false` | Turns on the [memory cache](#cache-values-in-memory) for a client. A cache can override `maxTtl`, and a cache or call can pass `false` to skip it. |
| `staleWait` | Client, cache, `get()` | `0` | Limits how long a caller [waits for fresh data](/swr-redis/stale-and-failures/#stale-handling) when a stale value is available. |
| `runtime` | Client | `'server'` | Pass `'serverless'` on platforms that stop work after the response. Refreshes then finish before the response unless you pass `waitUntil`. |
| `waitUntil` | Client, `get()`, `refresh()` | | Keeps a [background refresh](/swr-redis/stale-and-failures/#background-refresh-lifecycle) running after the response. |
| `signal` | `get()`, `peek()`, `refresh()` | | Cancels this call without aborting a shared fetch. |
| `fetchTimeout` | Client, cache | `30` | Limits how long a fetch, or a wait for another caller's fetch, can run. See [timeouts](/swr-redis/stale-and-failures/#timeouts-cancellation-and-cooldowns). |
| `failureStrategy` | Client, cache | `'availability'` | Decides what a call does when Redis fails. See [failure strategies](/swr-redis/stale-and-failures/#failure-strategies). |
| `isFatal` | Client, cache | | Decides which fetch errors are thrown instead of serving a stale value. Return `true` for a [fatal fetch error](/swr-redis/stale-and-failures/#mark-fatal-fetch-errors). |
| `prefix` | Client | `'default'` | Starts every Redis key on this client, so apps and environments don't share keys. |
| `compression` | Client, cache | `{ level: 2, minBytes: 2048 }` | Compresses large values with Zstandard. See [compression](/swr-redis/codecs/#compression). |
| `failureCooldown` | Client, cache | `1` | Pauses fetching a key after a fetch fails or times out. Pass `0` to disable it. |
| `valueMode` | Client | `'decoded'` | Decides whether a fetched value is returned as Redis would return it or as `fetch` returned it. |
| `lockTtl` | Client, cache | `3` | Sets how soon another caller can take over a key after the fetching process crashes. |
| `pollInterval` | Client, cache | `0.08` | Sets how often a waiting caller checks Redis. A longer interval means fewer Redis reads and more latency. |
| `name` | Cache | | Labels the cache's events as `event.cache`. |
| `onEvent` | Client | | Receives cache events. See [observability](/swr-redis/observability/). |

## Set the TTL from the fetched value

On a cache, `ttl` can be a function. `stale` can be a function on a client or a
cache. Both run synchronously. `ttl` receives `{ context, key, value }`, and
`stale` also receives the resolved `ttl`.

```ts
const userCache = swr.cache({
  key: (id: string) => `user:${id}`,
  fetch: (id) => db.getUser(id), // Promise<User | null>
  ttl: ({ value }) => (value === null ? 5 : 120),
  stale: ({ value, ttl }) => (value === null ? 0 : ttl * 4),
})
```

Place `fetch` before `ttl` and `stale` so TypeScript can infer `value`. You can
also annotate `fetch`, or pass type arguments such as
`swr.cache<User | null, string>()`.

## Cache values in memory

Set `memory: true | { maxEntries, maxTtl }` on `createSwrClient` to keep fresh
values in memory. All caches on that client share one LRU cache. A cache can set
its own `maxTtl`. To skip memory for a cache or a call, pass `memory: false`.

```ts
const swrWithMemory = createSwrClient({
  redis,
  codec,
  memory: { maxEntries: 2_000 },
})

const priceCache = swrWithMemory.cache({
  key: (sku: string) => `price:${sku}`,
  memory: { maxTtl: 5 },
  fetch: (sku) => db.getPrice(sku),
})

const auditCache = swrWithMemory.cache({
  key: (id: string) => `audit:${id}`,
  memory: false,
  fetch: (id) => db.getAuditRecord(id),
})

const userFromRedis = await userCache.get('u_123', { memory: false })
```

- **Each client keeps its own copies.** A memory cache holds up to `maxEntries`
  values, 1,000 by default, and serves them only while they are fresh. `maxTtl`
  limits how far a memory copy can lag behind Redis, except during a Redis
  outage. It counts from when this client last read or wrote the value in
  Redis, and it never exceeds the value's `ttl`. By default it has no limit.
- **Set a short `maxTtl` when other processes change the data.** If other
  processes call `set`, `invalidate`, `refresh`, or `markStale` on a cache, set
  its `maxTtl` to a few seconds. Their changes then show up here within about
  `maxTtl`. Otherwise, leave it unset.
- **Treat cached values as immutable.** A memory hit returns the same object to
  every caller. With the default `valueMode: 'decoded'`, the cache runs fetched
  values through the codec, so a fetch, a memory hit, and a Redis hit return
  the same types. `'original'` skips that step and is faster, but a Redis hit
  can then return different types than a fetch.

## Set Redis command timeouts

Caller `signal` cancellation is checked between Redis commands, so set a
command or socket timeout on your Redis client to bound stalled calls and fail
fast on a dead connection, such as after a serverless freeze. A timed-out
command counts as a
[Redis failure](/swr-redis/stale-and-failures/#failure-strategies).

- **node-redis.** Set `commandOptions.timeout` with `rejectInFlight: true`
  (experimental) to bound stalled replies, and `disableOfflineQueue: true` to
  fail fast while disconnected. Set `socket.socketTimeout` only with a custom
  `reconnectStrategy`, because the default strategy does not reconnect after a
  socket timeout and causes a silent outage.
- **ioredis.** Set `commandTimeout` (in milliseconds) and
  `maxRetriesPerRequest`.

On a slow network, reading a large value can take longer than the command
timeout. Give caches with large values their own client, on a duplicate Redis
connection with a longer timeout and the same `prefix`. Each client tracks its
own background refreshes, so call `drain()` on both clients before closing Redis
on shutdown.

## Redis Cluster

If you set a `keyPrefix` on your Redis client, the client adds it to the start
of every key the cache uses. A hash tag in the `keyPrefix` pins all of the
client's keys to one slot, and the tag must not be empty.
For example, `{tenant}:` works, but `{}` fails with `CROSSSLOT`. Keep ioredis
`scaleReads: 'master'` so replica reads cannot put stale values into memory.
