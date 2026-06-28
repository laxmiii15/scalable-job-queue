import { Body, Controller, Delete, Get, HttpCode, Post } from '@nestjs/common';
import { Queue } from 'bullmq';
import { Redis } from 'ioredis';
import { Inject } from '@nestjs/common';
import {
  DLQ_QUEUE_TOKEN,
  JOBS_QUEUE_TOKEN,
  REDIS_TOKEN,
} from '../queue/queue.module';
import { PROCESSED_SET, WORK_COUNTER } from '../queue/redis';
import { JobData } from './job-data';

interface EnqueueBody {
  id: string;
  payload?: unknown;
  failTimes?: number;
}

interface BulkBody {
  count: number;
  prefix?: string;
  failTimes?: number;
}

@Controller('jobs')
export class JobsController {
  constructor(
    @Inject(JOBS_QUEUE_TOKEN) private readonly jobs: Queue<JobData>,
    @Inject(DLQ_QUEUE_TOKEN) private readonly dlq: Queue,
    @Inject(REDIS_TOKEN) private readonly redis: Redis,
  ) {}

  /** Enqueue one job. `jobId: id` makes duplicate enqueues a no-op. */
  @Post()
  @HttpCode(202)
  async enqueue(@Body() body: EnqueueBody): Promise<{ enqueued: string }> {
    await this.jobs.add('process', body, { jobId: body.id });
    return { enqueued: body.id };
  }

  /** Enqueue many at once — addBulk is far faster than N round-trips. */
  @Post('bulk')
  @HttpCode(202)
  async enqueueBulk(@Body() body: BulkBody): Promise<{ enqueued: number }> {
    const prefix = body.prefix ?? 'job';
    const items = Array.from({ length: body.count }, (_, i) => ({
      name: 'process',
      data: { id: `${prefix}-${i}`, failTimes: body.failTimes },
      opts: { jobId: `${prefix}-${i}` },
    }));
    await this.jobs.addBulk(items);
    return { enqueued: body.count };
  }

  @Get('stats')
  async stats(): Promise<Record<string, number>> {
    const counts = await this.jobs.getJobCounts(
      'waiting',
      'active',
      'completed',
      'failed',
      'delayed',
    );
    const dlq = await this.dlq.getJobCounts('waiting');
    const processed = await this.redis.scard(PROCESSED_SET);
    const work = Number((await this.redis.get(WORK_COUNTER)) ?? 0);
    return { ...counts, deadLettered: dlq.waiting, processed, workPerformed: work };
  }

  /** Reset everything — queues, DLQ, and idempotency state. */
  @Delete()
  @HttpCode(200)
  async reset(): Promise<{ ok: true }> {
    await this.jobs.obliterate({ force: true });
    await this.dlq.obliterate({ force: true });
    await this.redis.del(PROCESSED_SET, WORK_COUNTER);
    return { ok: true };
  }
}
