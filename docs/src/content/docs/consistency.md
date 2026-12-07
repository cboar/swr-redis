---
title: Stampede protection and failure handling
description: How Redis locks prevent cache stampedes, and how to configure stale handling, timeouts, serverless lifecycles, and Redis failure strategies.
---

A Redis lock coordinates fetches for each key across processes to prevent cache
stampedes. On a miss, one caller fetches while others wait. When an entry is stale (past `ttl`, before `ttl + stale`),
`staleWait` and `runtime` control whether callers wait for fresh data or return
stale immediately.

## Stale handling

| Settings | Lock winner | Other callers | Best for |
| --- | --- | --- | --- |
| Defaults (`staleWait: 0`, `runtime: 'server'`) | Returns stale immediately and refreshes in the background. | Return stale immediately. | Lowest latency on long-lived servers. |
| `staleWait: 0.5` | Waits up to `0.5s`, then returns stale while the refresh continues. | Wait up to `0.5s`, then return stale. | Stricter freshness with a bounded wait. |
| `runtime: 'serverless'` (no `waitUntil`) | Refreshes inline (up to `fetchTimeout`, ignores `staleWait`). | Return stale (or wait up to `staleWait`). | Serverless runtimes without a keep-alive hook. |
| `runtime: 'serverless'` + `waitUntil` | Waits up to `staleWait`, and the hook keeps the refresh alive. | Wait up to `staleWait`. | Serverless with a keep-alive hook. |

If a waiting refresh fails or times out while the stale entry is unexpired, the
caller receives the stale value (unless
[`isFatal`](/swr-redis/observability/#mark-fatal-fetch-errors) matches the fetch
error).

## Timeouts, cancellation, and cooldowns

- **Source limit (`fetchTimeout`).** Every fetch (including background
  refreshes) is bounded by `fetchTimeout` (default `30s`), which aborts
  `meta.signal` and discards late results. Without usable stale data, callers
  receive `SwrTimeoutError` (`phase: 'fetch'` or `'wait'`).
- **Caller deadlines (`signal`).** Pass `signal: AbortSignal.timeout(ms)` to
  bound how long a request waits, since a cold caller can exceed one
  `fetchTimeout` if another process's fetch fails. The signal cancels the
  caller between steps (rejecting with `signal.reason`, never serving stale,
  without aborting the shared fetch), while
  [Redis command timeouts](/swr-redis/configuration/#set-redis-command-timeouts)
  bound an in-flight command.
- **Failure cooldown (`failureCooldown`).** After a shared fetch fails or times
  out, the key rests for `failureCooldown` (default `1s`, `0` disables) so a
  failing source sees roughly one attempt per cooldown per key across all
  processes. `set()` and `invalidate()` clear any active cooldown.

## Background refresh lifecycle

When a refresh can outlive the request, pass `waitUntil` in serverless runtimes
or call `drain()` before closing Redis on shutdown:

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

Set `failureStrategy` to control behavior when a Redis command fails (such as a
refused connection, command timeout, or lost reply) and no unexpired stale value
can be served. Slow source fetches and fetch errors are not Redis failures.

- **`'availability'`** (default) fetches directly from the source without
  caching, sharing one in-flight fetch per key within each cache instance
  (aborted if every attached caller leaves). Failed explicit writes and
  invalidations resolve.
- **`'protect-source'`** rejects with `SwrRedisError`, including on failed
  explicit writes and invalidations (see
  [typed errors](/swr-redis/observability/#errors)).

Under both strategies:

- **Failures are always observable.** Every Redis failure emits an `error` event
  to `onEvent`, so you can alert on Redis issues even when calls still succeed.
- **Slow fetches do not trigger fallback.** A caller waiting on a slow fetch in
  another process gets its unexpired stale value if it has one, or a
  `SwrTimeoutError` once `fetchTimeout` runs out. It never falls back to a
  direct fetch.
- **Fetched values are not discarded on write failure.** If writing a freshly
  fetched value to Redis fails, the caller still receives the value (uncached)
  and `onEvent` reports the failure. So a successful return does not mean the
  value was cached.
