import { createSwrClient } from 'swr-redis'
import { v8Codec } from 'swr-redis/codecs/v8'
import { createClient, createCluster, createSentinel, RESP_TYPES } from 'redis'

const codec = v8Codec()
const swr = createSwrClient({ redis: createClient(), codec })
createSwrClient({ redis: createClient({ RESP: 3 }), codec })
createSwrClient({ redis: createClient().withTypeMapping({ [RESP_TYPES.MAP]: Map }), codec })
// @ts-expect-error Published declarations reject node-redis cluster clients.
createSwrClient({ redis: createCluster({ rootNodes: [] }), codec })
// @ts-expect-error Published declarations reject node-redis Sentinel clients.
createSwrClient({ redis: createSentinel({ name: 'primary', sentinelRootNodes: [] }), codec })

const res: Promise<{ ok: boolean }> = swr
  .cache({ key: 'k', fetch: async () => ({ ok: true }) })
  .get()
void res
