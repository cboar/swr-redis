---
title: Observability and errors
description: Instrument cache activity with onEvent, handle typed error classes, and mark fatal fetch errors.
---

Clients report cache activity through `onEvent` and throw typed errors you can
match with `instanceof`.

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
  `get` events (callers that waited on another fetch count as Redis hits).
- **Stale rate:** `get` events with `stale: true`.
- **Source load and latency:** `fetch` events by `trigger`, with `direct`
  showing fetches that bypassed Redis.
- **Failed calls:** classify `err` on failed `get` events with `instanceof`.
- **Cache health:** `error` events by `reason`, whether or not the caller
  recovered.

## Errors

All library errors extend `SwrCacheError` (which extends `Error`):

| Class | Thrown when | Useful fields |
| --- | --- | --- |
| `SwrValidationError` | An option, key, `ttl` or `stale` callback result, `SwrWriteBatch`, or pagination input is invalid. | |
| `SwrRedisError` | Under `'protect-source'`, Redis fails before a fetch with no stale value to serve, or during `set`, `invalidate`, or `invalidateKeys`. | `key`, `keys`, `cause` |
| `SwrTimeoutError` | The waiting limit (`'wait'`) or `fetchTimeout` (`'fetch'`) expires with no usable stale value to serve. | `key`, `elapsedMs`, `phase` |

`get(ctx, { signal: AbortSignal.timeout(ms) })` rejects with the signal's
`TimeoutError`, not `SwrTimeoutError`.

## Mark fatal fetch errors

When a refresh fails while its caller is still waiting (`staleWait > 0`, or
`runtime: 'serverless'` without `waitUntil`), that caller gets the stale value
by default. Pass `isFatal` to rethrow matching errors to it instead:

```ts
const strictUsers = swr.cache({
  name: 'strict-users',
  staleWait: Infinity,
  isFatal: (err) => err instanceof SchemaMismatchError,
  key: (id: string) => `user:${id}`,
  fetch: (id, { signal }) => db.getUser(id, { signal }),
})
```

`SwrValidationError` thrown in `fetch` is always fatal (other library errors
from nested caches are ordinary failures unless matched). `isFatal` only rejects
the caller running the refresh, while it is still attached. Other callers still
get stale and the entry stays, so it is not a security boundary.

## Events

`SwrEvent` is a discriminated union on `type`. Every event includes `key`, and
`cache` when `name` is set.

| `type` | Fields | Emitted when |
| --- | --- | --- |
| `'get'` | `durationMs`, `ok`, `source` and `stale` (if `ok`), or `err` | A `get` or `getWithMeta` call settles (`source` matches [`getWithMeta()`](/swr-redis/#read-cached-values)). |
| `'fetch'` | `durationMs`, `trigger` (`'miss' \| 'stale'`), `direct`, `ok`, `err` (if not `ok`) | A source call settles, including encoding (`direct` marks an uncached fallback fetch). |
| `'error'` | `reason`, `err` (absent for `lock_lost`) | A cache-layer failure occurs, whether or not the caller recovered. |

### Error event reasons

- **`redis`:** a Redis command failed under either `failureStrategy` (one event
  per key).
- **`unreadable`:** an entry had an unknown format (treated as a miss) or failed
  to decode or decompress.
- **`lock_lost`:** the fetch's lock expired or was cleared by `set` or
  `invalidate` before its write, so the write was skipped.
