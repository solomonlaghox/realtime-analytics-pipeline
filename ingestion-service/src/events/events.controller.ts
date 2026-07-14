import { Controller, Post, Req, Body, BadRequestException, HttpCode, HttpStatus, Logger } from '@nestjs/common';
import { FastifyRequest } from 'fastify';
import { KafkaService } from '../kafka/kafka.service';
import { TelemetryEventDto } from './dto/telemetry.dto';
import * as Ajv from 'ajv';
import * as addFormats from 'ajv-formats';
import * as fs from 'fs';
import * as path from 'path';
import * as dotenv from 'dotenv';

dotenv.config();

@Controller('events')
export class EventsController {
  private readonly logger = new Logger(EventsController.name);
  private ajvValidator: Ajv.ValidateFunction;
  private readonly topic: string;

  constructor(private readonly kafkaService: KafkaService) {
    this.topic = process.env.KAFKA_TOPIC || 'telemetry-events';

    // Setup AJV for high-performance JIT compiled schema validation
    const ajv = new Ajv.default({
      allErrors: false, // Stop on first validation error to optimize CPU cycles
      useDefaults: true, // Auto-fill schema defaults
      coerceTypes: true, // Coerce basic types (e.g. string to number) if specified
    });
    
    addFormats.default(ajv);

    // Resolve path to the shared JSON schema
    const schemaPath = path.join(__dirname, '../../../../data-contracts/telemetry-event.schema.json');
    try {
      this.logger.log(`Loading JSON Schema from: ${schemaPath}`);
      const schemaContent = fs.readFileSync(schemaPath, 'utf8');
      const schema = JSON.parse(schemaContent);
      this.ajvValidator = ajv.compile(schema);
      this.logger.log('Successfully compiled telemetry JSON Schema.');
    } catch (error) {
      this.logger.error(`Critical: Failed to load schema from ${schemaPath}. Shutting down.`, error);
      process.exit(1);
    }
  }

  @Post()
  @HttpCode(HttpStatus.ACCEPTED) // 202 Accepted: Ingestion client doesn't wait for disk flush
  async ingestEvent(
    @Req() req: FastifyRequest,
    @Body() body: any,
  ): Promise<{ status: string; eventId: string }> {
    // 1. Inject server-side metadata before schema validation
    const clientIp = req.ip || '127.0.0.1';
    
    if (!body.metadata) {
      body.metadata = {};
    }
    
    // Inject client IP if missing or override for trust boundaries
    body.metadata.clientIp = clientIp;
    
    // Fallback default sdkVersion if client omitted it
    if (!body.metadata.sdkVersion) {
      body.metadata.sdkVersion = req.headers['x-sdk-version'] || 'unknown-sdk';
    }

    // 2. Validate payload using JIT compiled AJV validator (O(1) runtime)
    const isValid = this.ajvValidator(body);
    if (!isValid) {
      const errorMsg = this.ajvValidator.errors
        ? this.ajvValidator.errors.map(err => `${err.instancePath} ${err.message}`).join(', ')
        : 'Unknown validation error';
      throw new BadRequestException({
        statusCode: HttpStatus.BAD_REQUEST,
        message: 'Data contract validation failed',
        errors: errorMsg,
      });
    }

    const event = body as TelemetryEventDto;

    // 3. Asynchronously push to Kafka buffer.
    // We execute the promise but do NOT await its network completion to protect the event loop.
    // Instead, we handle errors in the background or use local buffers.
    this.kafkaService.produce(this.topic, event.userId, event)
      .catch((err) => {
        // Log critical pipeline write errors
        this.logger.error(`Pipeline write failure for eventId ${event.eventId}: ${err.message}`, err.stack);
      });

    // 4. Immediately respond to client with 202 Accepted and event ID for tracing
    return {
      status: 'accepted',
      eventId: event.eventId,
    };
  }
}
