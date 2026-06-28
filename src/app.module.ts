import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { HealthController } from './health.controller';
import { JobsModule } from './jobs/jobs.module';
import { QueueModule } from './queue/queue.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), QueueModule, JobsModule],
  controllers: [HealthController],
})
export class AppModule {}
