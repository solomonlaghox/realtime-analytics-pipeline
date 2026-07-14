import { Module } from '@nestjs/common';
import { EventsController } from './events.controller';
import { KafkaModule } from '../kafka/kafka.module';

@Module({
  imports: [KafkaModule],
  controllers: [EventsController],
})
export class EventsModule {}
