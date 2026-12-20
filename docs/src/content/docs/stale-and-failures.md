---
title: Stale data, timeouts, and failures
description: Configure stale handling, fetch timeouts, caller cancellation, serverless background refreshes, and Redis failure strategies in swr-redis.
---

After `ttl`, a value is stale, and the cache can serve it until `ttl + stale`
while one caller fetches a new value. The settings below control how long
callers wait for that fetch, and what they get when the fetch or Redis fails.

## Stale handling

When a caller finds a stale value, one caller refreshes it and the others
serve the stale value or wait. `staleWait` and `runtime` decide how long each
of them waits.

| Settings | Caller that refreshes | Other callers | Best for |
| --- | --- | --- | --- |
| The defaults: `staleWait: 0` and `runtime: 'server'` | Returns the stale value immediately and refreshes in the background. | Return the stale value immediately. | Long-running servers that need the lowest latency. |
| `staleWait: 0.5` | Waits up to 0.5 seconds for the new value, then returns the stale value while the refresh continues. | Wait up to 0.5 seconds, then return the stale value. | Fresher values with a short wait. |
| `runtime: 'serverless'` without `waitUntil` | Waits for the refresh to finish, up to `fetchTimeout`. It ignores `staleWait`. | Wait up to `staleWait`, then return the stale value. | Serverless runtimes without a keep-alive hook. |
| `runtime: 'serverless'` with `waitUntil` | Waits up to `staleWait`. The hook keeps the refresh running after the response. | Wait up to `staleWait`. | Serverless runtimes with a keep-alive hook. |

If a refresh fails or times out while a caller waits, the caller gets the
stale value if it hasn't expired. You can change this behavior for
[fatal fetch errors](#mark-fatal-fetch-errors).

## Mark fatal fetch errors

Pass `isFatal` to make the caller that started the refresh receive matching
errors instead of the stale value. This applies only while that caller is
still waiting, either because `staleWait` is positive or because you set
`runtime: 'serverless'` without `waitUntil`.

```ts
const strictUsers = swr.cache({
  staleWait: Infinity,
  isFatal: (error) => error instanceof SchemaMismatchError,
  key: (id: string) => `user:${id}`,
  fetch: (id, { signal }) => db.getUser(id, { signal }),
})
```

If `fetch` throws `SwrValidationError`, the cache always treats it as fatal.
Other library errors from nested caches are fatal only if `isFatal` matches
them.

Do not rely on `isFatal` to restrict access to data. The stale value stays
in the cache and other callers can still read it.

## Timeouts, cancellation, and cooldowns

- **`fetchTimeout` limits every fetch.** This includes background refreshes.
  When it runs out, after 30 seconds by default, the cache aborts `meta.signal`
  and ignores the late result. A caller with no usable stale value gets a
  `SwrTimeoutError`.
- **Pass a `signal` to limit how long a request waits.** A caller that finds no
  cached value can wait longer than one `fetchTimeout` if another process's
  fetch fails. When the signal aborts, the call rejects with `signal.reason`,
  even if a stale value is available. The shared fetch keeps running. To limit
  a single stalled Redis command, set a
  [Redis command timeout](/swr-redis/configuration/#set-redis-command-timeouts).
- **A failed fetch pauses fetching for that key.** After a fetch fails or times
  out, no `get` call in any process fetches the key again for
  `failureCooldown`, which is 1 second by default. A failing source then sees
  about one attempt per key per cooldown. Set it to `0` to disable the pause.
  `set`, `invalidate`, and `markStale` end it early, and `refresh` ignores it.

## Background refresh lifecycle

A background refresh can outlive the request that started it. In serverless
runtimes, pass `waitUntil` so the platform keeps it running. On servers, call
`drain()` before closing Redis on shutdown.

```ts
// AWS Lambda (no keep-alive hook): refreshing caller waits inline, bounded by fetchTimeout
const lambdaSwr = createSwrClient({
  redis,
  codec,
  runtime: 'serverless',
  fetchTimeout: 7,
})

// Vercel / Next.js: global hook keeps refreshes alive after the response
const vercelSwr = createSwrClient({
  redis,
  codec,
  runtime: 'serverless',
  waitUntil,
})

// Cloudflare Workers: per-request hook (routes that omit it refresh inline)
const workerSwr = createSwrClient({ redis, codec, runtime: 'serverless' })
const user = await userCache.get('u_123', {
  waitUntil: (promise) => ctx.waitUntil(promise),
})

// Long-running servers: stop accepting requests, drain refreshes, then close Redis
await swr.drain()
await redis.close() // ioredis: redis.quit()
```

## Failure strategies

`failureStrategy` decides what a call does when a Redis command fails and the
cache has no unexpired stale value to serve. A refused connection, a command
timeout, and a lost reply all count as Redis failures. Slow fetches and fetch
errors do not. If a fresh memory copy exists, the cache serves it and emits an
`error` event instead.

- **`'availability'`**, the default, fetches from your source without caching
  the result. Concurrent `get` calls for the same key on one cache share that
  fetch, which stops when every caller has stopped waiting. Each `refresh` call
  makes its own fetch. Failed `set` and `invalidate` calls resolve.
- **`'protect-source'`** rejects with
  [`SwrRedisError`](/swr-redis/observability/#errors), including when `set` or
  `invalidate` fails.

Under both strategies:

- **Failures are always observable.** Every Redis failure emits an `error` event
  to `onEvent`, so you can alert on Redis issues even when calls still succeed.
- **Slow fetches do not trigger fallback.** A caller waiting on a slow fetch in
  another process gets its unexpired stale value if it has one, or a
  `SwrTimeoutError` once `fetchTimeout` runs out. It never falls back to a
  direct fetch.
- **A failed write still returns the fetched value.** If the cache cannot
  write a fetched value to Redis, the caller still gets the value, and
  `onEvent` reports the failure. A successful call does not mean the value was
  cached.
