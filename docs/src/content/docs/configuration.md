---
title: Configure clients and caches
description: Option defaults and scopes, dynamic TTLs, the in-memory LRU cache, and advanced tuning for locks and Redis timeouts.
---

Set shared defaults on `createSwrClient` and override them per cache on
`swr.cache`. All client and cache methods are bound, so you can destructure
them. Examples build on `redis`, `swr`, and `userCache` from
[getting started](/swr-redis/).

## Options

Durations are in seconds.

| Option | Set on | Description |
| --- | --- | --- |
| `redis` | Client | Required. Your `redis` (node-redis) or `ioredis` client. |
| `prefix` | Client | Namespace isolating every Redis key written by this client. A `keyPrefix` set on the ioredis or node-redis client goes in front of these keys. Default: `'default'`. |
| `key` | Cache | Required. Static string, or `(context) => string`. |
| `fetch` | Cache | Required. `(context, meta) => Promise<value>`. See [fetch results](/swr-redis/fetch-results/). |
| `ttl` | Client, cache | Fresh lifetime in seconds. A cache can pass a callback. Default: `120`. |
| `stale` | Client, cache | Seconds an entry stays usable as stale after `ttl` (`0` disables the stale window), or a callback. Total Redis lifetime is `ttl + stale`. Default: `({ ttl }) => ttl * 4`. |
| `staleWait` | Client, cache, `get()` | Seconds a caller holding stale data waits for fresh data (`0` returns stale immediately, `Infinity` waits until settled). Default: `0`. |
| `runtime` | Client | What happens without a `waitUntil` hook: `'server'` (background work allowed) or `'serverless'` (lock winner waits inline). Default: `'server'`. |
| `fetchTimeout` | Client, cache | Seconds a single `fetch` call may run; also bounds how long waiters wait. Default: `30`. |
| `failureCooldown` | Client, cache | Seconds a key rests after a fetch fails or times out (`0` disables). Default: `1`. |
| `failureStrategy` | Client, cache | Behavior on Redis errors when no stale value is available: `'availability'` or `'protect-source'`. Default: `'availability'`. |
| `memory` | Client, cache, `get()` | Process-local LRU cache. Enable on the client with `true` or `{ maxEntries, maxTtl }`. Pass `false` on a cache or `get()` to opt out. Default: `false`. |
| `signal` | `get()` | Cancels this call (checked between steps) without aborting a shared refresh (a direct fallback fetch under `'availability'` aborts once its last caller leaves). Pass `AbortSignal.timeout(ms)` for a request deadline. |
| `name` | Cache | Low-cardinality label reported as `event.cache`. |
| `codec` | Client, cache | Serializes cached values. Required on the client. See [codecs](/swr-redis/codecs/). |
| `valueMode` | Client | `'decoded'` runs every value through the codec so fetches, memory hits, and Redis hits return the same types. `'original'` returns the fetched object itself on fetches and memory hits. It is faster, but Redis hits can return different types. Default: `'decoded'`. |
| `compression` | Client, cache | zlib settings: `true`, `false`, or `{ level, minBytes }`. Default: `{ level: 1, minBytes: 256 }`. See [compression](/swr-redis/codecs/#compression). |
| `lockTtl` | Client, cache | Fetch lock TTL, renewed while `fetch` runs; controls crash detection. Default: `3`. |
| `pollInterval` | Client, cache | Base interval between poll checks while waiting, plus up to 30% jitter. Default: `0.08`. |
| `isFatal` | Client, cache | Predicate marking fetch errors that should throw to a waiting caller instead of falling back to stale data. |
| `onEvent` | Client | Telemetry callback. See [observability](/swr-redis/observability/). |
| `waitUntil` | Client, `get()` | Keep-alive hook for refresh promises; enables background work under either `runtime`. A per-call hook overrides the client hook. |

## Set the TTL from the fetched value

`ttl` (on a cache) and `stale` (on a client or cache) can be synchronous
callbacks. `ttl` receives `{ context, key, value }`; `stale` also receives the
resolved `ttl`:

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
`fetch` / pass explicit type arguments `swr.cache<User | null, string>()`).

Other clients reading the same key use the lifetime chosen by the writer.

## Cache values in memory

Enable `memory` on `createSwrClient` to keep fresh entries in a process-local
LRU cache shared by every cache on that client. Opt out per cache or per `get()`
call with `memory: false`.

```ts
const swrWithMemory = createSwrClient({
  redis,
  codec,
  prefix: 'my-app:prod',
  memory: {
    maxEntries: 2_000,
    maxTtl: 30,
  },
})

const auditCache = swrWithMemory.cache({
  key: (id: string) => `audit:${id}`,
  memory: false,
  fetch: (id) => db.getAuditRecord(id),
})

const userFromRedis = await userCache.get('u_123', { memory: false })
```

- **Limits.** `maxEntries` defaults to 1,000. Memory serves fresh entries only.
  Set `maxTtl` in seconds to cap their time in memory from the original write.
- **Invalidation.** Each client instance has its own memory cache. An
  invalidation elsewhere can leave a local copy readable until its freshness
  or memory TTL expires.
- **Values.** Memory hits share one object, so treat cached objects as
  immutable. With the default `valueMode: 'decoded'`, fetches and memory hits
  return codec-decoded values so they match Redis hits. Set
  `valueMode: 'original'` to return the fetched object itself on fetches and
  memory hits. This is faster, but those values can differ in type from Redis
  hits.

## Advanced

### Timing, cooldowns, and polling

`fetchTimeout` bounds each source call (including background refreshes) and also
caps how long waiters wait behind it. Set it above how long your source normally
takes, because late results are discarded and trigger a cooldown.

`failureCooldown` spaces out retries after a fetch fails or times out (about one
attempt per key per cooldown across all processes). Increase it for expensive
sources, or set `0` to disable it.

`lockTtl` controls how quickly a crashed fetcher's lock expires (locks renew
automatically until `fetch` settles or `fetchTimeout` fires). A longer
`pollInterval` reduces Redis reads at the cost of extra wait latency.

### Set Redis command timeouts

Caller `signal` cancellation is checked between Redis commands rather than
interrupting commands in flight, so your client's settings bound how long a
stalled Redis command can block a call. A timed-out command is treated as a
[Redis failure](/swr-redis/consistency/#failure-strategies).

- **node-redis.** `commandOptions.timeout` only bounds a command waiting to be
  sent. On 6.4+, add `rejectInFlight: true` (experimental) so it also bounds a
  stalled reply. `disableOfflineQueue: true` fails commands fast while
  disconnected. Sentinel retries a command on a failed primary up to
  `maxCommandRediscovers` times.
- **Keep node-redis reconnecting.** `socket.socketTimeout` is an inactivity
  timer, and the default `reconnectStrategy` does not reconnect after it fires,
  so an idle client stays closed and every call is a Redis failure. Pair it with
  a shorter `pingInterval`, or use a `reconnectStrategy` that always reconnects.
- **ioredis.** Set `commandTimeout` (in milliseconds) and `maxRetriesPerRequest`.

A manual Sentinel failover can pause node-redis commands for longer than
`lockTtl`. Fetches finishing during it are returned but not cached.

For caches with large payloads, duplicate the connection with a longer timeout
and create a second client sharing the same `prefix` (with `ioredis`, set
`commandTimeout` instead):

```ts
const fastRedis = await createClient({
  commandOptions: { timeout: 2_000, rejectInFlight: true },
}).connect()
const fastSwr = createSwrClient({
  redis: fastRedis,
  codec,
  prefix: 'my-app:prod',
})

const largePayloadRedis = await fastRedis
  .duplicate({ commandOptions: { timeout: 10_000, rejectInFlight: true } })
  .connect()
const largePayloadSwr = createSwrClient({
  redis: largePayloadRedis,
  codec,
  prefix: 'my-app:prod',
})
```

Each client keeps its own memory cache and `drain()` tracks only that client's
background refreshes. Close both connections on shutdown.

### Redis Cluster

With ioredis `enableAutoPipelining`, a slot migration can cause a short burst of
Redis errors. A client `keyPrefix` with a hash tag such as `{tenant}:` works but
puts every key of that client in one slot. A `keyPrefix` whose first `{` is
directly followed by `}` splits each key's data and lock across slots, so
scripts fail with `CROSSSLOT`. Keep ioredis `scaleReads` at its default
`'master'`, since replica reads can put stale values into memory.
