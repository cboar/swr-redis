---
title: Fetch results and batch writes
description: Read fetch metadata, skip caching individual results with SwrNoCache, and write related keys with SwrWriteBatch.
---

A cache's `fetch(context, meta)` returns a value to cache,
`new SwrNoCache(value)` to skip caching, or
`new SwrWriteBatch({ primary, ttl?, stale?, secondary? })` to write related keys
in the same fetch.

## Fetch metadata

Pass `meta.signal` to your loader so it aborts on `fetchTimeout` or when every
caller leaves a fallback fetch. Check `meta.cacheWrite === 'skip'` during a
[fallback fetch](/swr-redis/stale-and-failures/#failure-strategies) to skip work that
only warms secondary keys.

## Skip caching with `SwrNoCache`

```ts
import { SwrNoCache } from 'swr-redis'

interface Profile {
  id: string
  provisional: boolean
}

const profileCache = swr.cache<Profile | null, string>({
  name: 'profiles',
  key: (id) => `profile:${id}`,
  fetch: async (id, { signal }) => {
    const profile = await db.loadProfile(id, { signal })
    if (profile?.provisional) return new SwrNoCache(profile)
    return profile
  },
})
```

Nothing is cached and existing entries stay untouched.

## Write related keys with `SwrWriteBatch`

```ts
import { SwrWriteBatch } from 'swr-redis'

const accountCache = swr.cache({
  name: 'accounts',
  key: (id: string) => `account:${id}`,
  fetch: (id) => db.getAccount(id),
})

const userGraphCache = swr.cache({
  name: 'user-graphs',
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

- **Lifetimes.** `batch.ttl` and `batch.stale` override the cache defaults for
  `primary`, and secondary entries inherit `primary`'s resolved `ttl` and
  `stale` unless they specify their own (each field separately).
- **Codecs.** Secondary writes default to the producing cache's `codec`, so pass
  the target cache's `codec` when it differs (TypeScript does not check that
  `value` matches `codec`).
- **Not atomic.** `primary` commits first under its lock, and secondary entries
  are not written if `primary` fails to commit or loses its lock. A secondary
  write can overwrite a newer value already cached under that key.
- **Partial write failures.** If any entry fails validation or encoding,
  nothing is written. If Redis rejects a secondary write, the caller still gets
  `primary` and a `redis` error event names the failed key.
