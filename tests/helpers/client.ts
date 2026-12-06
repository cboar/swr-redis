import { createSwrClient, type SwrClientOptions } from '../../src/index.ts'
import { testCodec } from './envelope.ts'

export function createTestClient(
  options: Omit<SwrClientOptions, 'codec'> & Partial<Pick<SwrClientOptions, 'codec'>>,
) {
  return createSwrClient({ codec: testCodec, ...options })
}
