import { Redis } from 'ioredis';

export const JOBS_QUEUE = 'jobs';
export const DLQ_QUEUE = 'jobs-dlq';

/** Keys for the idempotency set and the "real work performed" counter. */
export const PROCESSED_SET = 'jobs:processed';
export const WORK_COUNTER = 'jobs:work-count';

/**
 * A fresh ioredis connection for OUR OWN commands (idempotency set, counters).
 * Blocking commands mean a Worker must NOT share its connection with a Queue —
 * so every consumer here gets its own.
 */
export function makeRedis(): Redis {
  return new Redis(process.env.REDIS_URL ?? 'redis://localhost:6381', {
    maxRetriesPerRequest: null,
  });
}

/**
 * Connection *options* for BullMQ (Queue/Worker). We hand BullMQ a plain options
 * object rather than an ioredis instance so it constructs its own client with
 * the settings it needs — and so we don't trip over the fact that BullMQ bundles
 * its own copy of ioredis (passing our instance is a type mismatch between the
 * two ioredis copies).
 */
export function bullConnection(): { host: string; port: number } {
  const url = new URL(process.env.REDIS_URL ?? 'redis://localhost:6381');
  return { host: url.hostname, port: Number(url.port || 6379) };
}
