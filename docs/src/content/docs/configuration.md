---
title: Configure clients and caches
description: Option defaults and scopes, dynamic TTLs, the in-memory LRU cache, and Redis timeout and Cluster settings.
---

Set shared defaults on `createSwrClient` and override them per cache on
`swr.cache`. All client and cache methods are bound, so you can destructure
them.

## Options

Durations are in seconds.

| Option | Set on | Default | Description |
| --- | --- | --- | --- |
| `redis` | Client | required | `redis` (node-redis) or `ioredis` client. |
| `codec` | Client, cache | required on client | Value serializer ([codecs](/swr-redis/codecs/)). |
| `prefix` | Client | `'default'` | Namespace prefix isolating every Redis key on this client. |
| `key` | Cache | required | Static string or `(context) => string`. |
| `fetch` | Cache | required | Loader `(context, meta) => Promise<value>` ([fetch results](/swr-redis/fetch-results/)). |
| `ttl` | Client, cache | `120` | Fresh lifetime in seconds, or a cache callback. |
| `stale` | Client, cache | `({ ttl }) => ttl * 4` | Stale window after `ttl`, or a callback (`0` disables). |
| `staleWait` | Client, cache, `get()` | `0` | Seconds a caller holding stale data waits for fresh data ([stale handling](/swr-redis/stale-and-failures/#stale-handling)). |
| `runtime` | Client | `'server'` | `'server'` allows background refreshes, `'serverless'` refreshes inline without `waitUntil`. |
| `waitUntil` | Client, `get()` | | Keep-alive hook for background refreshes ([lifecycle](/swr-redis/stale-and-failures/#background-refresh-lifecycle)). |
| `fetchTimeout` | Client, cache | `30` | Seconds each fetch or waiter may run ([timeouts](/swr-redis/stale-and-failures/#timeouts-cancellation-and-cooldowns)). |
| `failureCooldown` | Client, cache | `1` | Seconds a key rests after a fetch fails or times out (`0` disables). |
| `failureStrategy` | Client, cache | `'availability'` | Outage mode: `'availability'` or `'protect-source'` ([failure strategies](/swr-redis/stale-and-failures/#failure-strategies)). |
| `memory` | Client, cache, `get()` | `false` | Enables a process-local LRU cache on the client (`true` or `{ maxEntries, maxTtl }`), overrides `maxTtl` per cache, or opts out with `false` ([memory](#cache-values-in-memory)). |
| `valueMode` | Client | `'decoded'` | `'decoded'` matches Redis types, `'original'` returns the fetched object directly. |
| `compression` | Client, cache | `{ level: 1, minBytes: 256 }` | zlib settings: `true`, `false`, or `{ level, minBytes }` ([compression](/swr-redis/codecs/#compression)). |
| `lockTtl` | Client, cache | `3` | How fast a crashed fetcher's lock expires (renewed while `fetch` runs). |
| `pollInterval` | Client, cache | `0.08` | Interval between waiter checks (longer means fewer Redis reads, more latency). |
| `isFatal` | Client, cache | | Marks fetch errors that throw instead of serving stale ([fatal errors](/swr-redis/observability/#mark-fatal-fetch-errors)). |
| `signal` | `get()` | | Cancels this call without aborting a shared fetch. |
| `name` | Cache | | Low-cardinality label reported as `event.cache`. |
| `onEvent` | Client | | Telemetry callback ([observability](/swr-redis/observability/)). |

## Set the TTL from the fetched value

`ttl` (on a cache) and `stale` (on a client or cache) can be synchronous
callbacks. `ttl` receives `{ context, key, value }`, and `stale` also receives
the resolved `ttl`:

```ts
const userById = swr.cache({
  name: 'users',
  key: (id: string) => `user:${id}`,
  fetch: (id) => db.getUser(id), // Promise<User | null>
  ttl: ({ value }) => (value === null ? 5 : 120),
  stale: ({ value, ttl }) => (value === null ? 0 : ttl * 4), // null: 5s fresh, no stale. User: 120s fresh, 480s stale.
})
```

Place `fetch` before `ttl` and `stale` so TypeScript infers `value` (or annotate
`fetch` or pass explicit type arguments `swr.cache<User | null, string>()`).

## Cache values in memory

Enable `memory` on `createSwrClient` to keep fresh entries in a process-local
LRU cache shared by every cache on that client. On a cache, pass
`memory: { maxTtl }` to override the client's `maxTtl`, or `memory: false` on a
cache or `get()` call to opt out.

```ts
const swrWithMemory = createSwrClient({
  redis,
  codec,
  prefix: 'my-app:prod',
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

- **Per-client copies.** Each client has its own memory cache (`maxEntries`
  defaults to 1,000) and serves entries only while they are fresh. `maxTtl`
  (default `Infinity`) is the most a memory hit can lag Redis, except during a
  Redis outage. It counts from when this client last read or wrote the entry in
  Redis and is capped by the entry's `ttl`.
- **Changes from other processes.** Set a `maxTtl` of a few seconds on caches
  whose data other processes change through `set` or `invalidate`, so those
  changes show up within about `maxTtl`. Leave it unset otherwise.
- **Shared objects and `valueMode`.** Memory hits return one shared object, so
  treat cached values as immutable. Default `valueMode: 'decoded'` runs values
  through the codec so fetches and memory hits match Redis hits, while
  `'original'` returns the fetched object directly (faster, but Redis hits can
  return different types).

## Advanced

### Set Redis command timeouts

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

For caches with large payloads, create a second client on a duplicated Redis
connection with a longer timeout and the same `prefix` (each client keeps its
own memory cache and `drain()`).

### Redis Cluster

A client `keyPrefix` goes in front of `prefix`. If it contains a hash tag, the
tag must be non-empty (`{tenant}:` works, `{}` fails with `CROSSSLOT`) and pins
all of the client's keys to one slot. Keep ioredis `scaleReads: 'master'` so
replica reads cannot put stale values into memory.
