import { NestFactory } from '@nestjs/core';
import { FastifyAdapter, NestFastifyApplication } from '@nestjs/platform-fastify';
import { AppModule } from './app.module';
import { Logger } from '@nestjs/common';
import * as dotenv from 'dotenv';

dotenv.config();

async function bootstrap() {
  const logger = new Logger('Bootstrap');
  const port = process.env.PORT || 3000;

  // Use Fastify instead of Express for high throughput
  const app = await NestFactory.create<NestFastifyApplication>(
    AppModule,
    new FastifyAdapter({
      trustProxy: true, // Needed for reading accurate client IPs from Hetzner behind proxies
      bodyLimit: 1048576, // 1MB payload limit matching Kafka message configuration
    }),
  );

  // Enable graceful shutdown hooks (for SIGTERM/SIGINT handling in containers)
  app.enableShutdownHooks();

  await app.listen(port, '0.0.0.0');
  logger.log(`Ingestion Service running on: http://localhost:${port}`);
}

bootstrap();
