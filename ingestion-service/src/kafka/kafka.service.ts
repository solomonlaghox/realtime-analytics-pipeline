import { Injectable, OnModuleInit, OnModuleDestroy, Logger } from '@nestjs/common';
import { Kafka, Producer, RecordMetadata } from 'kafkajs';
import * as dotenv from 'dotenv';

dotenv.config();

@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);
  private kafka: Kafka;
  private producer: Producer;

  constructor() {
    const brokers = (process.env.KAFKA_BROKERS || 'localhost:9094').split(',');
    const clientId = process.env.KAFKA_CLIENT_ID || 'ingestion-service';

    this.kafka = new Kafka({
      clientId,
      brokers,
      // High-performance socket and retry tuning
      retry: {
        initialRetryTime: 100,
        retries: 8,
      },
    });

    this.producer = this.kafka.producer({
      // Idempotent producer prevents duplicate messages and maintains strict ordering
      idempotent: true,
      // High-volume optimization: allow buffering before flushing to network
      maxInFlightRequests: 5,
    });
  }

  async onModuleInit() {
    this.logger.log('Connecting to Kafka broker...');
    try {
      await this.producer.connect();
      this.logger.log('Successfully connected to Kafka Broker.');
    } catch (error) {
      this.logger.error('Failed to connect to Kafka Broker:', error);
      // In production, we might want to fail startup if critical, 
      // or implement an asynchronous retry loop to allow NestJS to start.
    }
  }

  /**
   * Publishes an event to Kafka asynchronously without blocking the event loop.
   * Leverages KafkaJS internal socket buffering.
   */
  async produce(topic: string, key: string, payload: any): Promise<RecordMetadata[]> {
    try {
      const result = await this.producer.send({
        topic,
        messages: [
          {
            key,
            value: JSON.stringify(payload),
          },
        ],
      });
      return result;
    } catch (error) {
      this.logger.error(`Failed to publish message to topic ${topic}:`, error);
      throw error;
    }
  }

  async onModuleDestroy() {
    this.logger.log('Disconnecting Kafka producer...');
    await this.producer.disconnect();
    this.logger.log('Kafka producer disconnected.');
  }
}
