---
title: Fetch results and batch writes
description: Read fetch metadata, skip caching individual results with SwrNoCache, and write related keys with SwrWriteBatch.
---

The cache stores whatever `fetch` returns. To return a value without caching it,
wrap it in `SwrNoCache`. To cache related keys from the same fetch, return a
`SwrWriteBatch`.

## Fetch metadata

`fetch` receives the cache context and a `meta` object. Pass `meta.signal` to
your database calls so they stop when `fetchTimeout` runs out, or when every
caller has stopped waiting for a
[fetch after a Redis failure](/swr-redis/stale-and-failures/#failure-strategies).

During that kind of fetch, `meta.cacheWrite` is `'skip'` because nothing will be
cached. Check it to skip work that only prepares secondary keys.

## Skip caching with `SwrNoCache`

Wrap a value in `SwrNoCache` to return it to the caller without caching it.
The value already cached for the key stays as it is.

```ts
import { SwrNoCache } from 'swr-redis'

interface Profile {
  id: string
  provisional: boolean
}

const profileCache = swr.cache<Profile | null, string>({
  key: (id) => `profile:${id}`,
  fetch: async (id, { signal }) => {
    const profile = await db.loadProfile(id, { signal })
    if (profile?.provisional) return new SwrNoCache(profile)
    return profile
  },
})
```

## Write related keys with `SwrWriteBatch`

Return a `SwrWriteBatch` to cache the `primary` value under the requested key and
each `secondary` entry under its own key. The caller gets the `primary` value.

```ts
import { SwrWriteBatch } from 'swr-redis'

const accountCache = swr.cache({
  key: (id: string) => `account:${id}`,
  fetch: (id) => db.getAccount(id),
})

const userGraphCache = swr.cache({
  key: (id: string) => `user-graph:${id}`,
  fetch: async (id, { cacheWrite, signal }) => {
    const { graph, account } = await db.loadUserGraph(id, { signal })
    if (cacheWrite === 'skip') return graph

    return new SwrWriteBatch({
      primary: graph,
      ttl: 60,
      stale: 300,
      secondary: [
        { key: accountCache.key(account.id), value: account },
        { key: `audit:last-seen:${id}`, value: Date.now(), ttl: 30, stale: 60 },
      ],
    })
  },
})
```

- **Set lifetimes on the batch or on each entry.** The batch's `ttl` and
  `stale` override the cache's values for `primary`. Each secondary entry uses
  the same `ttl` and `stale` as `primary` unless it sets its own. It can set
  either one separately.
- **Pass the target cache's codec when it differs.** Secondary entries use the
  `codec` of the cache that runs the fetch. TypeScript does not check that a
  `value` matches its `codec`.
- **Secondary writes can overwrite newer values.** The cache writes `primary`
  first and skips the secondary entries if that write fails. Each secondary
  entry then replaces whatever is cached under its key, even a newer value.
- **One invalid entry cancels the whole batch.** If any entry fails validation
  or encoding, the cache writes nothing. If Redis rejects a secondary write,
  the caller still gets `primary`, and a `redis` error event names the failed
  key.
