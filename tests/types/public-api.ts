// Compile-time API regression tests. This file is checked by tsc, not executed.
import {
  createSwrClient,
  SwrNoCache,
  SwrWriteBatch,
  type SwrRedisError,
  type SwrCache,
  type SwrCacheWrite,
  type SwrEntryTiming,
  type SwrErrorReason,
  type SwrFetchMeta,
  type SwrGetResult,
  type SwrRuntime,
  type SwrSharedOptions,
  type SwrStaleInput,
  type SwrStaleOption,
  type SwrTimeoutPhase,
  type SwrTtlInput,
  type SwrTtlOption,
  type SwrGenericCodec,
  type SwrValueMode,
  type SwrCodec,
  type SwrEvent,
  type SwrFetchResult,
} from '../../src/index.ts'
import {
  createSwrPaginatedCache,
  type SwrPageKeyInput,
  type SwrPaginatedCacheOptions,
  type SwrPaginatedPage,
  type SwrPaginationRange,
} from '../../src/pagination/index.ts'
import { bsonCodec } from '../../src/codecs/bson.ts'
import { jsonCodec } from '../../src/codecs/json.ts'
import { msgpackrCodec } from '../../src/codecs/msgpackr.ts'
import { v8Codec } from '../../src/codecs/v8.ts'
import { BSON } from 'bson'
import type { Cluster, Redis } from 'ioredis'
import { createClient, createCluster, createSentinel, RESP_TYPES } from 'redis'

declare const redis: Redis
declare const cluster: Cluster
declare function expectType<T>(value: T): void
const codec = v8Codec()

const swr = createSwrClient({ redis, codec, prefix: 'app' })
createSwrClient({ redis: cluster, codec })

// node-redis standalone, Sentinel, and Cluster clients are accepted as-is, in either protocol and with any type mapping.
createSwrClient({ redis: createClient(), codec })
createSwrClient({ redis: createClient({ RESP: 3 }), codec })
createSwrClient({ redis: createClient().withTypeMapping({ [RESP_TYPES.MAP]: Map }), codec })
createSwrClient({
  redis: createClient({ RESP: 3 }).withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer }),
  codec,
})
const sentinel = createSentinel({ name: 'primary', sentinelRootNodes: [] })
createSwrClient({ redis: sentinel, codec })
// @ts-expect-error Sentinel client leases are not supported; pass the Sentinel itself.
createSwrClient({ redis: await sentinel.acquire(), codec })
createSwrClient({ redis: createCluster({ rootNodes: [] }), codec })

// Static string key -> void context with 0-arg get/invalidate/key.
const settingsCache = swr.cache({
  key: 'settings:v1',
  fetch: async () => ({ theme: 'dark' as const }),
})
expectType<SwrCache<{ theme: 'dark' }, void>>(settingsCache)
expectType<Promise<{ theme: 'dark' }>>(settingsCache.get())
expectType<Promise<SwrGetResult<{ theme: 'dark' }>>>(settingsCache.getWithMeta())
expectType<Promise<{ theme: 'dark' }>>(settingsCache.get(undefined, { memory: false }))
expectType<Promise<void>>(settingsCache.set(undefined, { theme: 'dark' }))
expectType<Promise<void>>(settingsCache.invalidate())
expectType<string>(settingsCache.key())
declare const getResult: SwrGetResult<{ theme: 'dark' }>
expectType<'memory' | 'redis' | 'fetch' | 'direct'>(getResult.source)
// Every member declares timing, so it is readable on the whole union.
expectType<SwrEntryTiming | undefined>(getResult.timing)
if (getResult.source === 'memory' || getResult.source === 'redis')
  expectType<SwrEntryTiming>(getResult.timing)
if (getResult.source === 'direct') expectType<undefined>(getResult.timing)

// Function key -> Context is inferred from key and flows into fetch.
const userCache = swr.cache({
  key: (userId: string) => `user:${userId}`,
  fetch: async (userId, { signal }) => ({ id: userId, aborted: signal.aborted }),
})
expectType<Promise<{ id: string; aborted: boolean }>>(userCache.get('u_1'))
// @ts-expect-error Missing required string context argument.
userCache.get()
// @ts-expect-error Context argument type must be preserved.
userCache.get(123)
// @ts-expect-error Return type must not widen to any or unknown.
expectType<Promise<number>>(userCache.get('u_1'))

// Context inferred from an annotated fetch rather than the key.
const fetchDeclared = swr.cache({
  key: (params) => `p:${params.page}`,
  fetch: async (params: { page: number }) => params.page,
})
expectType<SwrCache<number, { page: number }>>(fetchDeclared)

// Extracted fetch helper typed with SwrFetchMeta and SwrFetchResult.
async function fetchProfile(
  userId: string,
  meta: SwrFetchMeta<string>,
): Promise<SwrFetchResult<{ id: string }>> {
  if (meta.cacheWrite === 'skip') return new SwrNoCache({ id: userId })
  return { id: meta.key(userId) }
}
expectType<Promise<{ id: string }>>(
  swr.cache({ key: (id: string) => `profile:${id}`, fetch: fetchProfile }).get('u'),
)

// Codecs: client-level codecs are universal; cache codecs must match the value type (encode is contravariant).
const mapCodec: SwrCodec<Map<string, number>> = {
  encode: (value) => Buffer.from(JSON.stringify([...value])),
  decode: (bytes) => new Map(JSON.parse(Buffer.from(bytes).toString())),
}
const stringCodec: SwrCodec<string> = {
  encode: (value) => Buffer.from(value),
  decode: (bytes) => Buffer.from(bytes).toString(),
}
const universalCodec: SwrCodec<unknown> = {
  encode: (value) => Buffer.from(JSON.stringify(value ?? null)),
  decode: (bytes) => JSON.parse(Buffer.from(bytes).toString()),
}
createSwrClient({ redis, codec: universalCodec, compression: { level: 3, minBytes: 128 } })
// @ts-expect-error Narrow value codec cannot be passed as client-wide universal codec.
createSwrClient({ redis, codec: mapCodec })
expectType<Promise<Map<string, number>>>(
  swr.cache({ key: 'map', codec: mapCodec, fetch: async () => new Map([['a', 1]]) }).get(),
)
// @ts-expect-error Codec and result types must match.
swr.cache({ key: 'wrong-codec', codec: mapCodec, fetch: async () => 'value' })
// @ts-expect-error Contravariant encode rejects a narrow string codec for a string | number cache.
swr.cache<string | number>({ key: 'narrow-codec', codec: stringCodec, fetch: async () => 42 })
// Built-in codecs fit the client and any cache, keeping the fetched type.
expectType<SwrGenericCodec>(codec)
expectType<SwrCache<number, void>>(swr.cache({ key: 'any-codec', codec, fetch: async () => 1 }))
declare const bytes: Uint8Array
// @ts-expect-error A direct decode returns unknown, not any.
codec.decode(bytes).length
// @ts-expect-error codec is required.
createSwrClient({ redis })
for (const builtIn of [
  msgpackrCodec(),
  v8Codec(),
  bsonCodec({ BSON }),
  bsonCodec({
    BSON,
    from: { bsonOptions: { promoteLongs: false } },
    deserialize: { promoteBuffers: true },
  }),
  jsonCodec({ replacer: (_key, value) => value, reviver: (_key, value) => value }),
]) {
  const client = createSwrClient({ redis, codec: builtIn })
  expectType<SwrCache<Date, void>>(
    client.cache({ key: 'built-in', codec: builtIn, fetch: async () => new Date() }),
  )
}

// valueMode is client-only because caches on a client share memory.
const valueMode: SwrValueMode = 'original'
createSwrClient({ redis, codec, valueMode })
// @ts-expect-error valueMode is not a cache option.
swr.cache({ key: 'k', valueMode, fetch: async () => 'ok' })
// @ts-expect-error valueMode is not a per-call option.
settingsCache.get(undefined, { valueMode })

// Client-only options: onEvent and memory config; caches and requests may only opt out.
createSwrClient({
  redis,
  codec,
  memory: { maxEntries: 500, maxTtl: 30 },
  onEvent: (e) => expectType<SwrEvent>(e),
})
// @ts-expect-error onEvent is client-only, not a cache option.
swr.cache({ key: 'k', onEvent: () => {}, fetch: async () => 'ok' })
// @ts-expect-error Cache-level memory: true is not allowed.
swr.cache({ key: 'k', memory: true, fetch: async () => 'ok' })
// @ts-expect-error Request-level memory: true is not allowed.
userCache.get('u_1', { memory: true })
// waitUntil is a client or per-request hook, not a cache option.
createSwrClient({ redis, codec, waitUntil: () => {} })
userCache.get('u_1', { waitUntil: () => {} })
// @ts-expect-error waitUntil is not a cache option.
swr.cache({ key: 'k', waitUntil: () => {}, fetch: async () => 'ok' })

// Dynamic TTL callbacks infer context/key/value regardless of option order and must be synchronous numbers.
const ttlCache = swr.cache({
  key: (id: number) => `item:${id}`,
  ttl: ({ context, key, value }) => {
    expectType<number>(context)
    expectType<string>(key)
    expectType<string | null>(value)
    return value === null ? 5 : 60
  },
  fetch: async (id: number): Promise<string | null> => (id > 0 ? 'ok' : null),
})
expectType<Promise<string | null>>(ttlCache.get(1))
// @ts-expect-error Client-level ttl must remain numeric.
createSwrClient({ redis, codec, ttl: () => 15 })
// @ts-expect-error Dynamic ttl callback cannot return a Promise.
swr.cache({ key: 'k', ttl: async () => 10, fetch: async () => 'a' })
// @ts-expect-error NoInfer prevents the ttl callback from overriding the fetched value type.
swr.cache({ key: 'k', ttl: ({ value }: { value: number }) => value, fetch: async () => 'a' })

// stale is a number or a synchronous callback that also receives the resolved ttl.
createSwrClient({ redis, codec, stale: 0 })
createSwrClient({
  redis,
  codec,
  stale: ({ ttl, value }) => {
    expectType<unknown>(value)
    return ttl * 4
  },
})
const staleCache = swr.cache({
  key: (id: number) => `stale:${id}`,
  stale: ({ context, key, value, ttl }) => {
    expectType<number>(context)
    expectType<string>(key)
    expectType<string | null>(value)
    expectType<number>(ttl)
    return value === null ? 0 : ttl * 4
  },
  fetch: async (id: number): Promise<string | null> => (id > 0 ? 'ok' : null),
})
expectType<Promise<string | null>>(staleCache.get(1))
const staleOption: SwrStaleOption<string, number> = (input: SwrStaleInput<string, number>) =>
  input.ttl + input.context
void staleOption
// @ts-expect-error Dynamic stale callback cannot return a Promise.
swr.cache({ key: 'k', stale: async () => 10, fetch: async () => 'a' })
// @ts-expect-error staleMultiplier was replaced by stale.
createSwrClient({ redis, codec, staleMultiplier: 5 })

// invalidateKeys takes an array, and drain waits for in-flight refreshes.
const keyList: readonly string[] = ['a', 'b']
expectType<Promise<void>>(swr.invalidateKeys(keyList))
expectType<Promise<void>>(swr.invalidateKeys([]))
// @ts-expect-error invalidateKeys no longer takes a rest parameter.
swr.invalidateKeys('a', 'b')
expectType<Promise<void>>(swr.drain())
// @ts-expect-error flush was renamed to drain.
void swr.flush

// staleWait can be set per call. fetchTimeout and failureCooldown protect the source, and runtime
// describes the deployment, so none of them can.
createSwrClient({
  redis,
  codec,
  runtime: 'serverless',
  fetchTimeout: 7,
  staleWait: 0.15,
  failureCooldown: 0,
})
swr.cache({
  key: 'k',
  fetchTimeout: 5,
  staleWait: Infinity,
  failureCooldown: 30,
  fetch: async () => 'ok',
})
userCache.get('u_1', { staleWait: 0, signal: AbortSignal.timeout(800) })
// @ts-expect-error runtime is a client option.
swr.cache({ key: 'k', runtime: 'serverless', fetch: async () => 'ok' })
// @ts-expect-error fetchTimeout is not a per-call option.
userCache.get('u_1', { fetchTimeout: 1 })
// @ts-expect-error failureCooldown is not a per-call option.
userCache.get('u_1', { failureCooldown: 0 })
// @ts-expect-error mode was replaced by staleWait and runtime.
createSwrClient({ redis, codec, mode: 'swr' })
// @ts-expect-error waitTimeout was removed.
createSwrClient({ redis, codec, waitTimeout: 10 })
// @ts-expect-error maxLockTtl was replaced by fetchTimeout.
createSwrClient({ redis, codec, maxLockTtl: 30 })
expectType<SwrRuntime>('server')
// @ts-expect-error Unknown runtime.
expectType<SwrRuntime>('edge')
// @ts-expect-error The library always provides meta.signal.
const metaWithoutSignal: SwrFetchMeta = { key: () => 'k', cacheWrite: 'attempt' }
void metaWithoutSignal

// Exported shared option and TTL types describe the options.
const shared: SwrSharedOptions = {
  ttl: 60,
  staleWait: 10,
  failureStrategy: 'protect-source',
}
createSwrClient({ redis, codec, ...shared })
const ttlOption: SwrTtlOption<string, number> = (input: SwrTtlInput<string, number>) =>
  input.context + input.value.length
void ttlOption
// @ts-expect-error The clock is not an option; tests mock Date.now instead.
createSwrClient({ redis, codec, now: () => 0 })

// Event unions narrow by type, and error events narrow by reason.
declare const evt: SwrEvent
if (evt.type === 'hit') expectType<'memory' | 'redis'>(evt.source)
// Every member declares key, so it is readable on the whole union.
expectType<string | undefined>(evt.key)
if (evt.type !== 'error') expectType<string>(evt.key)
if (evt.type === 'wait') {
  expectType<'resolved' | 'lock_takeover' | 'timeout' | 'stale_fallback' | 'cancelled' | 'error'>(
    evt.outcome,
  )
  // @ts-expect-error lock_stolen was renamed to lock_takeover.
  if (evt.outcome === 'lock_stolen') void evt
}
if (evt.type === 'refresh')
  expectType<'cold_miss' | 'stale_revalidation' | 'lock_takeover'>(evt.trigger)
// @ts-expect-error The poll event was renamed to wait.
if (evt.type === 'poll') void evt
if (evt.type === 'error') {
  // @ts-expect-error Client-wide errors have no key.
  expectType<string>(evt.key)
  expectType<'warn' | 'error'>(evt.severity)
  expectType<SwrErrorReason>(evt.reason)
  if (evt.reason === 'redis_error' || evt.reason === 'redis_error_fallback')
    expectType<readonly string[]>(evt.keys)
  if (evt.reason === 'stale_fallback') {
    expectType<'warn'>(evt.severity)
    expectType<'redis' | 'read' | 'refresh'>(evt.stage)
    // @ts-expect-error Narrow the thrown value before reading error properties.
    void evt.err.message
  }
  if (evt.reason === 'timeout') {
    expectType<number>(evt.err.elapsedMs + evt.durationMs)
    expectType<'warn' | 'error'>(evt.severity)
    expectType<SwrTimeoutPhase>(evt.err.phase)
  }
  if (evt.reason === 'lock_lost') {
    expectType<number>(evt.durationMs)
    // @ts-expect-error A lost lock carries no error.
    void evt.err
  }
  if (evt.reason === 'unreadable_entry') {
    expectType<'warn'>(evt.severity)
    // @ts-expect-error An unreadable entry carries no error.
    void evt.err
  }
  // @ts-expect-error Only redis_error* events carry keys.
  if (evt.reason === 'fatal') void evt.keys
  // @ts-expect-error The operation field was removed.
  void evt.operation
}

declare const redisError: SwrRedisError
expectType<string | undefined>(redisError.key)
expectType<readonly string[]>(redisError.keys)
// @ts-expect-error Client-wide errors have no key.
expectType<string>(redisError.key)
// @ts-expect-error SwrNonEmptyKeys is internal.
type NonEmptyKeys = import('../../src/index.ts').SwrNonEmptyKeys

// Wrappers unwrap in inference, and plain look-alike objects stay ordinary values.
const unionCache = swr.cache({
  key: (id: string) => `union:${id}`,
  fetch: async (id) => {
    if (id === 'skip') return new SwrNoCache({ id, ok: false })
    if (id === 'batch') {
      return new SwrWriteBatch({
        primary: { id, ok: true },
        stale: 30,
        secondary: [
          { key: 'counter', value: 123, ttl: 15, stale: 0 },
          { key: 'label', value: 'heading', codec: stringCodec },
        ],
      })
    }
    return { id, ok: true }
  },
  ttl: ({ value }) => {
    expectType<{ id: string; ok: boolean }>(value)
    return 60
  },
})
expectType<Promise<{ id: string; ok: boolean }>>(unionCache.get('batch'))
expectType<Promise<{ value: number }>>(
  swr.cache({ key: 'plain', fetch: async () => ({ value: 42 }) }).get(),
)
// @ts-expect-error Plain { value } cannot satisfy SwrNoCache<number>.
swr.cache<number>({ key: 'k', fetch: async () => ({ value: 42 }) })
// @ts-expect-error SwrNoCache<number> cannot satisfy a string cache.
swr.cache<string>({ key: 'k', fetch: async () => new SwrNoCache(123) })
swr.cache<string>({
  key: 'k',
  // @ts-expect-error SwrWriteBatch<number> cannot satisfy a string cache.
  fetch: async () => new SwrWriteBatch({ primary: 123 }),
})
// Secondary writes accept any value codec; the pairing with `value` is not type-checked.
// Client-level codecs still reject narrow codecs (see above).
const writes: SwrCacheWrite[] = [
  { key: 'map', value: new Map([['a', 1]]), codec: mapCodec },
  { key: 'label', value: 'heading', codec: stringCodec },
  { key: 'plain', value: 1, ttl: 30 },
]
void writes

// Pagination subpath infers item and context types from pageIndex and fetch.
interface ArticleQuery {
  topic: string
  pageIndex: number
}
const articles = createSwrPaginatedCache(swr, {
  pageSize: 10,
  prefetchPages: 2,
  pageIndex: (ctx: ArticleQuery) => ctx.pageIndex,
  key: (input) => {
    expectType<SwrPageKeyInput<ArticleQuery>>(input)
    return `articles:${input.context.topic}:${input.pageIndex}:${input.pageSize}`
  },
  fetch: async (ctx, range, meta) => {
    expectType<number>(range.limit)
    expectType<'attempt' | 'skip'>(meta.cacheWrite)
    if (ctx.pageIndex === 0) return new SwrNoCache({ docs: [{ id: '1' }], totalDocs: 1 })
    return { docs: [{ id: '2' }], totalDocs: 2 }
  },
})
expectType<SwrCache<SwrPaginatedPage<{ id: string }>, ArticleQuery>>(articles)
const arrayPages = createSwrPaginatedCache(swr, {
  pageSize: 5,
  pageIndex: (ctx: { page: number }) => ctx.page,
  key: ({ pageIndex: p, pageSize: s }) => `arr:${p}:${s}`,
  ttl: ({ context, value }) => {
    expectType<{ page: number }>(context)
    return value.docs.length === 0 ? 5 : 60
  },
  fetch: async () => [{ id: 1 }],
})
expectType<Promise<SwrPaginatedPage<{ id: number }>>>(arrayPages.get({ page: 0 }))
createSwrPaginatedCache(swr, {
  pageSize: 10,
  pageIndex: (ctx: { page: number }) => ctx.page,
  key: ({ pageIndex: p, pageSize: s }) => `invalid:${p}:${s}`,
  // @ts-expect-error Primitive fetch result does not satisfy SwrPaginationData | SwrNoCache.
  fetch: async () => 42,
})

createSwrPaginatedCache(swr, {
  pageSize: 10,
  pageIndex: (ctx: { page: number }) => ctx.page,
  // @ts-expect-error key takes one input object, not positional arguments.
  key: (_ctx: { page: number }, p: number, s: number) => `positional:${p}:${s}`,
  fetch: async () => [1],
})

// Pagination options default to a void context.
const voidPages: SwrPaginatedCacheOptions<string> = {
  pageSize: 10,
  pageIndex: () => 0,
  key: ({ pageIndex: p }) => `void:${p}`,
  fetch: async (_context, range: SwrPaginationRange) => [String(range.skip)],
}
expectType<Promise<SwrPaginatedPage<string>>>(createSwrPaginatedCache(swr, voidPages).get())
expectType<Promise<SwrPaginatedPage<string>>>(
  createSwrPaginatedCache(swr, {
    pageSize: 10,
    pageIndex: () => 0,
    key: ({ pageIndex: p }) => `inferred-void:${p}`,
    fetch: async () => ['a'],
  }).get(),
)
expectType<Promise<SwrPaginatedPage<string>>>(createSwrPaginatedCache<string>(swr, voidPages).get())
