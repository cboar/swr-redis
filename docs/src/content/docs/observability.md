---
title: Observability and errors
description: Track cache activity with onEvent and handle errors with instanceof.
---

Clients report cache activity through `onEvent` and throw typed errors you can
match with `instanceof`.

## Subscribe to events

Pass `onEvent` to `createSwrClient`. Give each cache a `name` so your metrics can
group events by `event.cache` instead of by key. Use a small, fixed set of
names.

```ts
import { SwrRedisError, SwrTimeoutError } from 'swr-redis'

const swr = createSwrClient({
  redis,
  codec,
  onEvent: (event) => {
    const cache = event.cache ?? 'unnamed'
    if (event.type === 'get') {
      metrics.observe('swr_get_ms', event.durationMs, { cache })
      if (!event.ok) {
        const kind =
          event.err instanceof SwrTimeoutError
            ? 'timeout'
            : event.err instanceof SwrRedisError
              ? 'redis'
              : 'other'
        return metrics.inc('swr_get_errors', { cache, kind })
      }
      metrics.inc('swr_gets', { cache, source: event.source, stale: String(event.stale) })
    } else if (event.type === 'fetch') {
      const labels = { cache, trigger: event.trigger, ok: String(event.ok) }
      metrics.observe('swr_fetch_ms', event.durationMs, labels)
    } else if (event.type === 'error') {
      metrics.inc('swr_errors', { cache, reason: event.reason })
      logger.warn(event, `swr.${event.reason}`)
    }
    // No exhaustive check: new event types may be added.
  },
})
```

Use these events to track:

- **Hit rate.** Divide the `get` events whose `source` is memory or Redis by all
  `get` events. A caller that waited for another caller's fetch counts as a
  Redis hit.
- **Stale rate.** Count the `get` events with `stale: true`.
- **Source load and latency.** Group `fetch` events by `trigger`. `direct` marks
  fetches that skipped Redis.
- **Failed calls.** Check `err` on failed `get` events with `instanceof`.
- **Cache health.** Group `error` events by `reason`. They are sent even when
  the caller still got a value.

## Events

Use `type` to identify each `SwrEvent`. Every event includes `key`. If you set
`name`, the event also includes it as `cache`.

| `type` | When you receive it | What to check |
| --- | --- | --- |
| `'get'` | A `get` or `getWithMeta` call finishes. | Check `durationMs` and `ok`. If the call succeeds, check [`source`](/swr-redis/cache-methods/#get-read-cached-values) and `stale`. If it fails, check `err`. |
| `'fetch'` | A fetch and its encoding finish. | Check `durationMs`, `trigger`, `direct`, and `ok`. If the fetch fails, check `err`. |
| `'error'` | A cache operation fails, even if the caller still gets a value. | Check `reason` and `err`. The cache omits `err` for `lock_lost`. |

On a `fetch` event, `durationMs` includes encoding, and `trigger` tells you
what caused the fetch: a missing value, a stale value, or a call to `refresh`.
`direct` is true when the cache fetched the value without caching it after a
Redis failure.

### Error event reasons

- **`redis`** means a Redis command failed. You receive one event per key
  under either `failureStrategy`.
- **`unreadable`** means the cache found an unknown format or could not
  decode or decompress the value. The cache treats an unknown format as a
  missing value.
- **`lock_lost`** means the cache skipped the write because the fetch's lock
  expired, or because a call such as `set`, `invalidate`, or `refresh` stopped
  that fetch from caching its result.

## Errors

Every error the library throws extends `SwrCacheError`, which extends `Error`.

| Class | Thrown when | Useful fields |
| --- | --- | --- |
| `SwrValidationError` | An option, key, or other input passed to the library is invalid. | |
| `SwrRedisError` | Under `'protect-source'`, Redis fails during a call. `get` throws it only if Redis fails before the fetch and no cached value is available. `refresh` throws it only if Redis fails before the fetch. | `key`, `keys`, `cause` |
| `SwrTimeoutError` | Waiting for another caller's fetch, or the fetch itself, takes longer than `fetchTimeout` and no stale value is available. `phase` tells you which one timed out. | `key`, `elapsedMs`, `phase` |

When a `signal` you pass to `get` times out, the call rejects with the signal's
`TimeoutError`, not `SwrTimeoutError`.
