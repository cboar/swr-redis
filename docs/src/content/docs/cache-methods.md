---
title: Cache methods
description: Read cached values, refresh them, or update and remove them after a database write.
---

Use `get` for ordinary reads. Use the other methods to read without fetching,
control when the cache calls `fetch`, or update cached data.

| Method | What it does |
| --- | --- |
| [`get`](#get-read-cached-values) | Returns the cached value, and calls `fetch` if it is missing. |
| [`getWithMeta`](#get-read-cached-values) | Returns the value with where it came from and when it expires. |
| [`peek`](#peek-read-without-fetching) | Returns a fresh cached value without calling `fetch`. |
| [`set`](#set-and-invalidate-update-cached-values) | Caches a value you already have. |
| [`invalidate`](#set-and-invalidate-update-cached-values) | Removes a value, so the next `get` waits for `fetch`. |
| [`invalidateKeys`](#set-and-invalidate-update-cached-values) | Removes several keys at once. |
| [`refresh`](#refresh-fetch-a-new-value-now) | Calls `fetch` now while readers keep the old value. |
| [`markStale`](#markstale-refresh-on-the-next-read) | Marks the value stale, so the next `get` refreshes it. |

## `get()`: read cached values

`get` returns the cached value, or calls `fetch` if the value is missing. Pass a
`signal` to limit how long you wait without aborting a shared fetch.

```ts
const user = await userCache.get('u_123', {
  signal: AbortSignal.timeout(2_500),
})
```

`get` and `getWithMeta` accept these per-call
[options](/swr-redis/configuration/#options): `signal`, `staleWait`, `memory`,
and `waitUntil`.

`getWithMeta` returns `{ value, source, timing }`. Use `timing` to see when the
value was cached and when it goes stale.

```ts
const { timing } = await userCache.getWithMeta('u_123')
if (timing) recordCacheAge(Date.now() - timing.cachedAtMs)
```

`source` tells you whether the value came from memory, Redis, this call's own
fetch, or a direct fetch after a Redis failure.

`timing` contains three Unix timestamps in milliseconds. `cachedAtMs` records
when the cache stored the value, `freshUntilMs` marks when it becomes stale,
and `expiresAtMs` marks when it expires. `timing` is missing if the write to
Redis failed or was skipped.

## `peek()`: read without fetching

Use `peek` to read a value only if it is already cached, without calling
`fetch`. It returns the same fields as `getWithMeta` while the value is fresh,
and `undefined` if the value is stale or missing.

```ts
const cached = await userCache.peek('u_123')
if (cached) renderUser(cached.value)
```

`peek` accepts `signal` and `memory`.

## `set()` and `invalidate()`: update cached values

Always update your database before calling `set`, `invalidate`, or
`invalidateKeys`. If `fetch` reads from a replica, make sure the replica has
received the update first. Otherwise, the cache can store the old value again.

Call `set` to cache the new value or `invalidate` to remove it.

```ts
const updatedUser = await db.updateUser('u_123', { name: 'Ada' })
await userCache.set('u_123', updatedUser)

await db.deleteUser('u_456')
await userCache.invalidate('u_456')
```

To remove several values at once, build each key with `key` and pass the keys
to the client's `invalidateKeys` method.

```ts
await swr.invalidateKeys([userCache.key('u_123'), userCache.key('u_456')])
```

A fetch already running for a key you change can still return the old value to
its caller. Once Redis applies your write or invalidation, that fetch cannot
cache its result for the key. A
[secondary write](/swr-redis/fetch-results/#write-related-keys-with-swrwritebatch)
from another fetch can still replace your value or restore a removed value.

If you [cache values in memory](/swr-redis/configuration/#cache-values-in-memory),
each client keeps its own copy. Methods that change a value update Redis and the
memory of the client that calls them. Other clients can keep serving their copy
for up to `maxTtl`. Set a short `maxTtl` on these caches so changes show up
within a few seconds.

## `refresh()`: fetch a new value now

Call `refresh` after a change to fetch the new value right away. Readers keep
getting the old value until the new one is cached, even if the old value is
still fresh.

```ts
await db.updateUser('u_123', { name: 'Ada' })
const result = await userCache.refresh('u_123')
```

`refresh` returns the same fields as `getWithMeta`. It accepts `signal`,
`memory`, and
[`waitUntil`](/swr-redis/stale-and-failures/#background-refresh-lifecycle).

`refresh` always calls `fetch`, even if another caller is already fetching the
key or a recent fetch failed. Once Redis grants `refresh` the lock, a fetch that
was already running still returns its value to its caller but can no longer cache
it. If `fetch` fails, `refresh` rejects and the old value stays cached.

Under the default `failureStrategy`, if Redis fails before the fetch, `refresh`
fetches the value without caching it and returns it with `source: 'direct'`. A
fetch that was already running can then still cache its value. If Redis fails
while storing the new value, `refresh` returns it without `timing`.

**Use `set` for keys that change again before `fetch` finishes.** Each `refresh`
stops the previous one from caching its result, so if you call `refresh` after
every change, the cache may never store a new value. Calling `markStale` after
every change has the same problem.

## `markStale()`: refresh on the next read

Call `markStale` after a change if the new value doesn't need to be fetched
right away. The next `get` fetches it and can serve the old value in the
meantime.

```ts
await db.importUsers(userIds)
for (const userId of userIds) await userCache.markStale(userId)
```

The value becomes stale immediately and expires after its `stale` period, or at
its original expiry time if that comes first. If `stale` is zero, the cache removes the value. A fetch
already running for the key cannot cache its result.
