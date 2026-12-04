import type { SwrEvent } from '../../src/index.ts'

// Compact labels such as `get:redis:stale`, `fetch:miss:ok`, or `error:redis`, so assertions
// don't depend on durations or on fields added later.
export function eventLabel(event: SwrEvent): string {
  switch (event.type) {
    case 'get':
      return event.ok ? `get:${event.source}${event.stale ? ':stale' : ''}` : 'get:failed'
    case 'fetch':
      return `fetch:${event.trigger}${event.direct ? ':direct' : ''}:${event.ok ? 'ok' : 'failed'}`
    case 'error':
      return `error:${event.reason}`
  }
}

export function recordEvents() {
  const events: SwrEvent[] = []
  return {
    events,
    labels: () => events.map(eventLabel),
    onEvent: (event: SwrEvent) => void events.push(event),
  }
}
