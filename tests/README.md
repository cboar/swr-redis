# Tests

Build a client with `setup()` from `tests/helpers/setup.ts`. It also injects Redis faults, writes Redis as another process would, provides a controllable source and records events.

Put a new test in the file that owns its mechanism, and update this table when a test file is added or renamed.

[QUALITY-2026-12-06.md](QUALITY-2026-12-06.md) records mutation testing results and every surviving mutant as of that date.

`memory-model.test.ts` holds the memory race guarantee, and `memory.test.ts` holds readable examples of it. Add race variants to the model, not to `memory.test.ts`.

| File                        | Owns                                                                                                         |
| --------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `read.test.ts`              | cold miss, hit sources, `getWithMeta`, writer-owned deadlines, ttl callback inputs, `SwrNoCache` basics      |
| `stale.test.ts`             | `staleWait`, runtime, `waitUntil`, stale failure handling                                                    |
| `waiting.test.ts`           | cold and stale waiters, poll cadence, takeover, waiting limit, poll gap, `pollDelayMs`                       |
| `cooldown.test.ts`          | fetch failure, marker lifetime, `fetchTimeout`, `isFatal`, writes clearing the marker                        |
| `redis-outage.test.ts`      | `failureStrategy`, direct fallback, commit, release and write failures, expired snapshots under Redis errors |
| `cancellation.test.ts`      | abort paths, detached callers                                                                                |
| `lock-renewal.test.ts`      | renewal cadence, overlapping renewal, `lock_lost`, heartbeat errors                                          |
| `memory.test.ts`            | client LRU wiring, memory lifetime and opt-out, write-path decode rules, local write races                   |
| `codecs.test.ts`            | built-in codecs, `valueMode`, encode errors, unreadable entries                                              |
| `batch.test.ts`             | multi-key reads and writes with `SwrWriteBatch`                                                              |
| `operations.test.ts`        | `peek`, `refresh` and `markStale`                                                                            |
| `pagination.test.ts`        | `createSwrPaginatedCache`: page scans, anchors, fetch ranges, end of the list, prefetch, lifetime callbacks  |
| `options.test.ts`           | option validation and inheritance                                                                            |
| `events.test.ts`            | the event emitter: cache-name stamping, observer isolation                                                   |
| `protocol-envelope.test.ts` | header bytes, compression, `minBytes` boundary                                                               |
| `protocol-keys.test.ts`     | key layout, hash tag, prefix escaping, lone surrogates                                                       |
| `locking.test.ts`           | the shared lock contract against the fake                                                                    |
| `redis-adapters.test.ts`    | ioredis and node-redis adapters                                                                              |
| `lru-memory.test.ts`        | the `LruMemory` store                                                                                        |
| `memory-model.test.ts`      | random operation sequences against a model of the memory guarantee                                           |

`npm run check:tests` checks test names, fault injection and timers. `tests/integration/` runs against real Redis with `npm run test:integration`, building clients with `createTestClient` from `tests/helpers/client.ts`.
