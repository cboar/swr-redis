# Design decisions

This document records what a reader cannot get from the code, especially
deliberate choices that could look like a bug or oversight to "fix":

- Why a choice was made, and rejected alternatives.
- Non-obvious consequences and trade-offs.
- Guarantees to preserve, and rules for future changes.

Omit:

- Mechanics readable from the source.
- User-facing behavior already in the docs.
- Self-evident or platform-forced choices.

Keep entries brief (the choice, why, and what it costs), with only the minimal
context a non-obvious point needs.

These decisions can evolve. When a change departs from a recorded decision, call
out the departure explicitly and explain why.

## Timing is best-effort

Timers bound waiting, not CPU work. Because they fire only when the event loop is
free, a fetch, codec, or callback that blocks the loop can overrun `fetchTimeout`,
`staleWait`, or the waiting limit and still have its result accepted. Don't add
elapsed-time re-checks or millisecond-precision guards for slow synchronous
work, since only the caller can fix it. Schedules must still never land exactly
on an expiry (for example, lock renewal runs every 40% of `lockTtl`).

## Redis locks guard commits

Generating the lock token before the first Redis call lets a retry restore the
lock after a lost reply and lets cleanup release it even when acquisition was
never acknowledged. Releases are never awaited: a late one is harmless and a lost
one only delays other callers by up to `lockTtl`, like a crashed fetcher.
Renewals extend by the full `lockTtl` without capping at `fetchTimeout`, so the
lock is still held when a timed-out fetch swaps it for the cooldown marker.

Swapping the lock to a cooldown marker after a failed or timed-out shared fetch
limits a failing source to roughly one attempt per key per `failureCooldown`
across all processes. The swap checks ownership, so a racing `set` or
`invalidate`, which clears the lock, wins without leaving a cooldown behind.

`set` and `invalidate` clear the lock so a fetch already in flight cannot commit
older data over them.

Each command and script touches only one logical key's data and lock, which
share a hash tag, so all of them run on Redis Cluster. This departs from
committing a whole batch in one script, which Cluster rejects for keys in
different slots. Batch secondaries are plain `SET`s written only after the
primary commits, so a writer that lost the lock writes none of them. The caller
waits for them so a follow-up `get` of a prefetched page hits.

Multi-page paginated reads lock one anchor page rather than every missing or
stale page in the window, so one read triggers at most one `fetch` call. If a
narrower read already holds that lock, the read starts no parallel refresh. If
the lock is released within `staleWait`, the same read serves the window and
starts a background refresh for the next stale page. Otherwise later stale pages
are left for a subsequent read.

## Lock winners skip a second read

Waiters read the entry header and the lock together in one script to get a
consistent snapshot, and only that reply decides anything about the lock. An
acceptable header is followed by a plain `GET` for the value. If that returns
nothing usable, the waiter polls again. Reading the value inside the script
would copy a large value several times. After acquiring the lock, the winner
goes straight to the source to save a Redis round trip on each refresh. A write
between the read and acquisition can therefore trigger a redundant fetch and be
overwritten. The same gap lets a caller repopulate a key after invalidation. A
lagging source can make that repopulated value out of date for its entire fresh
and stale lifetime.

## Callers attach to a shared refresh

A caller's `signal` or `staleWait` only detaches it from a shared refresh and
never aborts the fetch: aborting would livelock a key whose callers all give up
before the source responds. `fetchTimeout` is the fetch's only bound, and late
results are discarded.

Each source call reports one `fetch` event when it settles, so telemetry does
not depend on whether a caller is still attached. Encoding and validating the
result run inside that fetch, so a post-fetch bug reports as a failed fetch even
when stale data hides it from callers. Hitting the waiting limit
(`fetchTimeout`) never triggers a direct fetch. `failureStrategy` applies to
Redis failures only.

## Cancellation is checked between steps

There is no caller deadline option. Callers pass `AbortSignal.timeout`. The
signal is checked between Redis commands rather than raced against them, so no
reply arrives after the caller has left and no late lock grant needs cleanup.
An abort may wait for the current reply. The client's command or socket timeout
bounds a stalled Redis.

## The writer sets freshness and expiry

Envelopes carry a small header with their deadlines so readers can reject
unusable entries before decoding the payload and honor the writer's deadlines
even when processes are configured with different TTLs. Deadlines use wall-clock
time, so clock skew between writers and readers affects how long entries appear
fresh or usable. Redis expiry uses a relative `PX`, not `PEXPIREAT`, so a
lagging writer clock can't cut the stale window short. Readers still check the
header.

## Fallbacks avoid uncoordinated source load and writes

An expired stale snapshot is never served: if a snapshot expires before a call
returns it, the call falls back to the cold-miss or error path. Without a usable
snapshot, decode and decompression errors for known envelope formats throw
instead of refetching so a codec mismatch or corrupt entry cannot trigger a
fetch storm.

Multi-page paginated reads depart from this for non-anchor pages. Each page's
expiry is checked when read, and only the anchor page is re-checked while
waiting on its refresh. Other pages in the window can expire during that wait
and still be served, avoiding a re-read loop for pages that were usable when the
read started.

Direct fallback fetches under `availability` skip all cache writes because they
hold no lock. Because nothing is cached, the last attached caller to leave
aborts the shared direct fetch, since nobody else can use its result.

## Memory cache consistency

The optional per-client LRU serves fresh entries only, leaving stale handling
to Redis coordination. Once a local write settles, a memory hit on that client
never returns a value older than that write in Redis execution order. Other
clients can still serve their own fresh copies until `maxTtl` or expiry.

To preserve that guarantee, concurrent or uncertain local writes evict the
memory entry so the next read goes to Redis: client replies alone cannot
establish which value Redis kept. Even a commit that reports a lost lock is
uncertain, because a lost reply followed by a resend can apply the write on the
first attempt before the retry finds the lock gone.

`maxTtl` counts from when the confirming Redis command was sent, not from its
reply, so a slow reply or a frozen process can't stretch the bound. It uses
`Date.now()` because monotonic clocks stop during a serverless freeze. Every
fresh Redis read renews it, even with an unchanged `cachedAtMs`, since two writes
can share a millisecond. A hit past the bound waits for Redis rather than
re-reading in the background, which would let lag grow with the gap between
requests.

Entries past `maxTtl` stay in memory while fresh, so a failed re-read can serve
them instead of turning an outage into source load. A successful read without a
fresh entry evicts before decoding, so an outage can't revive data Redis no
longer holds.

## Codecs

`codec` is required: a default couldn't be tree-shaken, and the right format
depends on who reads the entries. Breaking a built-in codec's output needs a new
key prefix (currently `SWR2`).

`valueMode` is client-only because all caches on a client share one memory LRU.
Making it per-cache would let an `'original'` write expose un-decoded values to
a cache expecting `'decoded'`.

## Redis keys

The type letter goes after the hash tag (`SWR2:{<ns>|<key>}:D`) so data and lock
hash the same text for any key. The namespace percent-escapes `%`, `|` and `}`
in `prefix`, so the first `|` always ends it and it can't close the tag. A `:`
separator would have needed escaping in the common `app:env` prefix. Keys escape
`%` and `}` so nested JSON keys still spread across slots. Braces in keys never
act as hash tags, since the library can't tell a deliberate tag from data. The
escaping kept the `SWR2` prefix: only keys containing `}` or `%` moved, and an
old and new key collide only during a rolling deploy of an app that uses both
forms.

## Redis clients

The ioredis adapter runs scripts through `defineCommand` instead of sending
`EVALSHA` itself. `callBuffer` breaks under `enableAutoPipelining`,
`evalshaBuffer` is missing from the ioredis typings, and ioredis 5.3 Cluster
autopipelining groups commands by their first argument, which for `EVALSHA` is
the SHA rather than a key.

The node-redis adapter prepends the client `keyPrefix` itself because raw
`sendCommand` skips it, matching what ioredis does for its own `keyPrefix`. It
reads the internal `_keyPrefix` getter, so an integration test pins the physical
key against a rename or upstream prefixing of raw commands.
