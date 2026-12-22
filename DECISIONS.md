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

Timers bound waiting, not CPU work, so a fetch, codec, or callback that blocks
the event loop can overrun `fetchTimeout`, `staleWait`, or the waiting limit and
still have its result accepted. Don't add elapsed-time re-checks or
millisecond-precision guards for slow synchronous work, since only the caller can
fix it. Retries must still never tie on an expiry: lock renewal leaves room for a
failed renewal to retry before the lock expires.

## Redis locks guard commits

The lock token is generated before acquisition is sent, so a retry can restore
the lock after a lost reply and cleanup can release a grant that was never
acknowledged. Releases run in the background: a late one is harmless and a lost
one only delays other callers by up to `lockTtl`, like a crashed fetcher.
Renewals extend by the full `lockTtl` without capping at `fetchTimeout`, so the
lock is still held when a timed-out fetch swaps it for the cooldown marker.
Renewal starts with the refresh rather than at acquisition, so a lock that is
granted but never used expires after `lockTtl`, like a crashed fetcher's.

`set` and `invalidate` clear the lock, and commits and cooldown swaps check
ownership, so a fetch already in flight can't commit older data or leave a
cooldown behind. Batch secondaries are plain `SET`s and can overwrite a
concurrent explicit write to their key, since only the primary is guarded.

`refresh` takes the lock over with a plain `SET` and ignores the cooldown on
purpose, so its result always comes from a fetch that started after the call.
Refreshing a key more often than a fetch takes can therefore keep any result
from being stored.

Each command and script touches only one logical key's data and lock, so
everything runs on Redis Cluster. That rules out committing a batch in one
script. The caller waits for secondary writes so a follow-up `get` of a
prefetched page hits.

Multi-page paginated reads lock one anchor page rather than every missing or
stale page in the window, so one read triggers at most one `fetch` call. If
another read holds that lock and fills the anchor within `staleWait`, the read
looks at the window again without waiting a second time. Otherwise later stale
pages are left for a subsequent read.

## Lock winners skip a second read

Waiters read the header and the lock in one script and fetch the value with a
separate `GET`, because returning a large value from Lua would copy it several
times. After acquiring the lock, the winner goes straight to the source to save
a Redis round trip on each refresh. A write between the initial read and
acquisition can therefore trigger a redundant fetch and be overwritten.

## Callers attach to a shared refresh

A caller's `signal` or `staleWait` only detaches it from a shared refresh and
never aborts the fetch: aborting would livelock a key whose callers all give up
before the source responds. Encoding and validating the result run inside the
fetch, so a post-fetch bug reports as a failed fetch even when stale data hides
it from callers.

## Cancellation is checked between steps

There is no caller deadline option, since `AbortSignal.timeout` covers it. The
signal is checked between Redis commands rather than raced against them, so a
lock granted while the caller was leaving is still seen and released.

## The writer sets freshness and expiry

Envelopes store the writer's deadlines instead of letting readers derive them
from `cachedAtMs`, so readers honor the writer's TTLs even when processes are
configured differently. The deadlines use wall-clock time, so clock skew between
writers and readers shifts how long entries look fresh or usable. Redis expiry
uses a relative `PX`, not `PEXPIREAT`, so a lagging writer clock can't cut a
key's lifetime short.

## Fallbacks avoid uncoordinated source load and writes

A stale snapshot is re-checked after every wait, and one that has expired is not
served. Without a usable snapshot, decode and decompression errors for known
envelope formats throw instead of refetching, so a codec mismatch or corrupt
entry can't trigger a fetch storm.

Multi-page paginated reads re-check only the anchor page while waiting. Other
pages in the window can expire during that wait and still be served, which
avoids a re-read loop.

Direct fallback fetches skip cache writes because they hold no lock. Since
nothing is cached, the last caller to leave aborts a direct fetch instead of
letting it finish in the background.

## Memory cache consistency

Once a local write settles, a memory hit on that client never returns a value
older than that write in Redis execution order. To keep that guarantee,
concurrent or uncertain local writes evict the memory entry, because client
replies alone can't establish which value Redis kept.

`maxTtl` uses `Date.now()` because monotonic clocks can stop during a serverless
freeze. A re-read replaces the memory entry even when `cachedAtMs` is unchanged,
since two writes can share a millisecond. A hit past `maxTtl` waits for Redis
rather than re-reading in the background, which would let lag grow with the gap
between requests.

## Codecs

`codec` is required: a default couldn't be tree-shaken, and the right format
depends on who reads the entries. Breaking a built-in codec's output needs a new
key prefix (currently `SWR2`).

`valueMode` is client-only because all caches on a client share one memory LRU.
Making it per-cache would let an `'original'` write expose undecoded values to a
cache expecting `'decoded'`.

## Redis keys

The namespace ends at `|` rather than `:`, which would have needed escaping in
the common `app:env` prefix. Braces in keys never act as hash tags, since the
library can't tell a deliberate tag from data.

## Redis clients

The ioredis adapter runs scripts through `defineCommand` instead of sending
`EVALSHA` itself. `callBuffer` breaks under `enableAutoPipelining`,
`evalshaBuffer` is missing from the ioredis typings, and ioredis 5.3 Cluster
autopipelining groups commands by their first argument, which for `EVALSHA` is
the SHA rather than a key.

The node-redis adapter reads the private `_keyPrefix` getter, so an integration
test pins the physical key against a rename or upstream prefixing of raw
commands.
