// Protocol defaults — must match server config and other SDKs.
// See README for canonical values.
export const DEFAULT_HOST = '127.0.0.1';
export const DEFAULT_PORT = 7654;

// Connection contract used by NexoConnection.
export interface NexoConnectionConfig {
  host: string;
  port: number;
  requestTimeoutMs: number;
  reconnectDelayMs: number;
  backoff: {
    short: number;
    long: number;
  };
}

// Only tells a stuck callback from a slow one: no working callback should reach it.
const CALLBACK_TIMEOUT_MS = 30 * 60 * 1000;

// SDK runtime tuning — client-side behavior only.
export const DEFAULT_CONFIG = {
  connection: {
    requestTimeoutMs: 15000,
    reconnectDelayMs: 1500,
    backoff: {
      short: 1000,
      long: 2000,
    },
  },
  queue: {
    waitMs: 20000,
    concurrency: 16,
    stopTimeoutMs: 5000,
    callbackTimeoutMs: CALLBACK_TIMEOUT_MS,
    peek: {
      limit: 10,
      offset: 0,
    },
  },
  stream: {
    minBatchSize: 100,
    keyBatchSize: 32,
    waitMs: 20000,
    concurrency: 16,
    stopTimeoutMs: 30000,
    callbackTimeoutMs: CALLBACK_TIMEOUT_MS,
    maxBufferedBytes: 20 * 1024 * 1024,
  },
  pubsub: {
    // More than one network read can carry, so only a slow callback fills it.
    listenerQueueCapacity: 4096,
  },
  logger: {
    level: 'ERROR',
  },
} as const;
