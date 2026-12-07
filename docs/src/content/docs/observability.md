---
title: Observability and errors
description: Instrument cache activity with onEvent, handle typed error classes, and mark fatal fetch errors.
---

Clients report cache activity through `onEvent` and throw typed errors you can
match with `instanceof`. Examples build on `redis` and `swr` from
[getting started](/swr-redis/).

## Subscribe to events

Pass `onEvent` to `createSwrClient` and give each cache a low-cardinality `name`
so metrics can group by `event.cache` instead of by key:

```ts
import { SwrRedisError, SwrTimeoutError } from 'swr-redis'

const swr = createSwrClient({
  redis,
  codec,
  prefix: 'my-app:prod',
  onEvent: (e) => {
    const cache = e.cache ?? 'unnamed'
    if (e.type === 'get') {
      metrics.observe('swr_get_ms', e.durationMs, { cache })
      if (!e.ok) {
        const kind =
          e.err instanceof SwrTimeoutError ? 'timeout' : e.err instanceof SwrRedisError ? 'redis' : 'other'
        return metrics.inc('swr_get_errors', { cache, kind })
      }
      metrics.inc('swr_gets', { cache, source: e.source, stale: String(e.stale) })
    } else if (e.type === 'fetch') {
      metrics.observe('swr_fetch_ms', e.durationMs, { cache, trigger: e.trigger, ok: String(e.ok) })
    } else if (e.type === 'error') {
      metrics.inc('swr_errors', { cache, reason: e.reason })
      logger.warn(e, `swr.${e.reason}`)
    }
    // No exhaustive check: new event types may be added.
  },
})
```

- **Hit rate:** `get` events with `source` `'memory'` or `'redis'` over all
  `get` events. Callers that waited for another caller's fetch count as Redis
  hits, and their `durationMs` shows what the wait cost.
- **Stale rate:** `get` events with `stale: true`.
- **Source load and latency:** `fetch` events by `trigger`, with `direct`
  showing fetches that bypassed Redis.
- **Failed calls:** classify `err` on failed `get` events with `instanceof`.
- **Cache health:** `error` events by `reason`, whether or not the caller
  recovered.

`metrics` and `logger` stand for your application's telemetry clients. Errors
from `onEvent` are ignored.

## Errors

All library errors extend `SwrCacheError` (which extends `Error`):

| Class | Thrown when | Useful fields |
| --- | --- | --- |
| `SwrValidationError` | An option, key, `ttl` or `stale` callback result, `SwrWriteBatch`, or pagination input is invalid. | |
| `SwrRedisError` | Under `'protect-source'`, Redis fails before a fetch with no stale value to serve, or during `set`, `invalidate`, or `invalidateKeys`. | `key`, `keys`, `cause` |
| `SwrTimeoutError` | The waiting limit (`'wait'`) or `fetchTimeout` (`'fetch'`) expires with no usable stale value to serve. | `key`, `elapsedMs`, `phase` |

Note that `get(ctx, { signal: AbortSignal.timeout(ms) })` rejects with the
signal's `TimeoutError`, not `SwrTimeoutError`.

## Mark fatal fetch errors

When a stale refresh fails while its lock winner is still waiting
(`staleWait > 0`, or `runtime: 'serverless'` without `waitUntil`), the caller
receives the stale value by default. Pass `isFatal` to rethrow non-transient
errors to that waiting caller instead of masking them with stale data (such as
an upstream schema mismatch or invalid configuration):

```ts
import { SwrRedisError, SwrTimeoutError } from 'swr-redis'

const strictUsers = swr.cache({
  name: 'strict-users',
  staleWait: Infinity,
  failureStrategy: 'protect-source',
  isFatal: (err) => err instanceof SchemaMismatchError,
  key: (id: string) => `user:${id}`,
  fetch: (id, { signal }) => db.getUser(id, { signal }),
})

try {
  await strictUsers.get('u_123')
} catch (err) {
  if (err instanceof SwrRedisError) {
    console.error(err.keys, err.cause)
  } else if (err instanceof SwrTimeoutError) {
    console.error(err.phase, err.key, err.elapsedMs)
  }
  throw err
}
```

A `SwrValidationError` thrown inside `fetch` is always fatal. Other library
errors from a nested cache, such as `SwrTimeoutError` or `SwrRedisError`, are
ordinary fetch failures unless `isFatal` matches them. `isFatal` only rejects
the lock winner while it is still attached. It does not invalidate the entry or
reject other callers, so don't use it for security boundaries such as revoked
access.

## Events

`SwrEvent` is a discriminated union on `type`. Every event includes the logical
`key`, and the cache `name` as `cache` when set. New event types and union
members may be added, so handlers need a `default` branch.

| `type` | Fields | Emitted when |
| --- | --- | --- |
| `'get'` | `durationMs`, `ok`, then `source` and `stale` when `ok`, or `err` | A `get` or `getWithMeta` call settles, once per call, with the caller's outcome and end-to-end latency. `source` matches [`getWithMeta()`](/swr-redis/#read-cached-values), and `stale` is `true` when the returned value is past its fresh deadline. A failed call carries what it threw: `SwrTimeoutError`, `SwrRedisError`, the source's error, or the signal's reason. |
| `'fetch'` | `durationMs`, `trigger` (`'miss' \| 'stale'`), `direct`, `ok`, plus `err` when not `ok` | A source call settles, once per call, whether or not a caller is still attached. `'stale'` means usable stale data remained when the refresh started. `direct` marks an uncached fallback fetch after a Redis failure. `durationMs` covers the source call and encoding its result, not the Redis write, and encode or validation errors count as failures. |
| `'error'` | `reason`, `err` (absent for `lock_lost`) | A cache-layer failure (see below), whether the cache recovered or the failure reached the caller. A failed call can report the same failure here and on its `get` event. |

### Error event reasons

| `reason` | Meaning |
| --- | --- |
| `redis` | A Redis command failed under either `failureStrategy`: a read, lock attempt, or poll, a commit or `SwrWriteBatch` secondary write, a lock renewal, release, or cooldown swap, or a `set`, `invalidate`, or `invalidateKeys`. One event per key. |
| `unreadable` | An entry could not be read: its format is unknown, so it was treated as a miss (`err` is a `SwrCacheError`), or it failed to decode or decompress. |
| `lock_lost` | The fetch's lock expired or was cleared by `set` or `invalidate` before its write, so the write was skipped. |
