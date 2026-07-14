package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
)

// TelemetryEvent matches the JSON schema data contract
type TelemetryEvent struct {
	EventID   string                 `json:"eventId"`
	UserID    string                 `json:"userId"`
	EventType string                 `json:"eventType"`
	Timestamp int64                  `json:"timestamp"`
	Payload   map[string]interface{} `json:"payload"`
	Metadata  struct {
		ClientIP   string `json:"clientIp"`
		SDKVersion string `json:"sdkVersion"`
		UserAgent  string `json:"userAgent,omitempty"`
	} `json:"metadata"`
}

type BatchProcessor struct {
	reader       *kafka.Reader
	batchSize    int
	flushTimeout time.Duration
	jobsCh       chan kafka.Message
}

func main() {
	log.Println("Starting Go Consumer Service...")

	// Load environment configurations
	if err := godotenv.Load(); err != nil {
		log.Println("Warning: No .env file found. Falling back to system environment variables.")
	}

	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9094"
	}
	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "telemetry-events"
	}
	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		groupID = "telemetry-consumer-group"
	}

	batchSize, err := strconv.Atoi(os.Getenv("BATCH_SIZE"))
	if err != nil || batchSize <= 0 {
		batchSize = 500
	}

	flushTimeoutMs, err := strconv.Atoi(os.Getenv("BATCH_TIMEOUT_MS"))
	if err != nil || flushTimeoutMs <= 0 {
		flushTimeoutMs = 2000
	}
	flushTimeout := time.Duration(flushTimeoutMs) * time.Millisecond

	// Set up OS signal interception for graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Initialize Kafka Reader Config
	readerConfig := kafka.ReaderConfig{
		Brokers:  []string{brokers},
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 10e3, // 10KB minimum chunk fetch size
		MaxBytes: 10e6, // 10MB maximum fetch size
		// Disable auto-commit. We will manually commit offsets after db writes are verified.
		CommitInterval: 0,
		StartOffset:    kafka.FirstOffset,
	}

	reader := kafka.NewReader(readerConfig)
	defer func() {
		log.Println("Closing Kafka Reader...")
		if err := reader.Close(); err != nil {
			log.Printf("Error closing Kafka reader: %v", err)
		}
	}()

	jobsCh := make(chan kafka.Message, 10000)

	processor := &BatchProcessor{
		reader:       reader,
		batchSize:    batchSize,
		flushTimeout: flushTimeout,
		jobsCh:       jobsCh,
	}

	// 1. Spin up the Batch Coordinator routine
	coordinatorDone := make(chan struct{})
	go func() {
		defer close(coordinatorDone)
		processor.StartCoordinator(ctx)
	}()

	// 2. Start the Kafka Message ingestion loop
	log.Printf("Consumer started. Subscribed to topic '%s' in group '%s'", topic, groupID)
	log.Printf("Batch size: %d | Time-window threshold: %s", batchSize, flushTimeout)

	for {
		// FetchMessage blocks until a message is available. It does not commit the offset.
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				// Context cancelled, exit consumer loop
				break
			}
			log.Printf("Error fetching message from Kafka: %v", err)
			time.Sleep(1 * time.Second) // Avoid spamming error loop on broker reconnect
			continue
		}

		select {
		case jobsCh <- msg:
			// Message queued in the buffer channel
		case <-ctx.Done():
			break
		}
	}

	log.Println("Shutting down consumer loop. Waiting for batch coordinator to flush and exit...")
	close(jobsCh) // Notify batch coordinator to flush remaining queue and terminate
	<-coordinatorDone
	log.Println("Graceful shutdown completed. Exiting Go Consumer.")
}

// StartCoordinator coordinates buffering messages and flushing batches
func (bp *BatchProcessor) StartCoordinator(ctx context.Context) {
	var batch []kafka.Message
	ticker := time.NewTicker(bp.flushTimeout)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-bp.jobsCh:
			if !ok {
				// Channel was closed (shutdown initiated).
				// Flush any remaining items in the buffer before exit.
				if len(batch) > 0 {
					bp.flush(context.Background(), batch)
				}
				return
			}
			batch = append(batch, msg)
			if len(batch) >= bp.batchSize {
				bp.flush(ctx, batch)
				batch = nil
				ticker.Reset(bp.flushTimeout) // Reset time window after a full size-driven flush
			}
		case <-ticker.C:
			if len(batch) > 0 {
				bp.flush(ctx, batch)
				batch = nil
			}
		case <-ctx.Done():
			// Force flush of whatever is in buffer using a clean context since outer ctx is done
			if len(batch) > 0 {
				bp.flush(context.Background(), batch)
			}
			return
		}
	}
}

// flush simulates a high-performance batch insert (e.g. pgx COPY or DynamoDB BatchWriteItem)
func (bp *BatchProcessor) flush(ctx context.Context, batch []kafka.Message) {
	start := time.Now()
	eventCount := len(batch)
	if eventCount == 0 {
		return
	}

	// Summarize batch types for analytics metrics logging
	typeCounts := make(map[string]int)
	var latestOffset int64
	var latestPartition int

	for _, msg := range batch {
		var event TelemetryEvent
		if err := json.Unmarshal(msg.Value, &event); err == nil {
			typeCounts[event.EventType]++
		} else {
			typeCounts["malformed_json"]++
		}
		latestOffset = msg.Offset
		latestPartition = msg.Partition
	}

	// --- SIMULATED DATABASE BATCH WRITE BOUNDARY ---
	// In production, this block executes:
	// A) TimescaleDB: tx.CopyFrom(ctx, pgx.Identifier{"telemetry_events"}, columns, rowSource)
	// B) DynamoDB: client.BatchWriteItem(ctx, batchWriteInput)
	// We simulate a 20ms database roundtrip delay
	time.Sleep(20 * time.Millisecond)
	// -----------------------------------------------

	duration := time.Since(start)

	log.Printf("[DB_FLUSH] Successfully persisted batch of %d records in %v | Latest partition: %d, Offset: %d",
		eventCount, duration, latestPartition, latestOffset)
	
	// Print aggregated event types in batch for dashboard visibility
	log.Printf("           Events Breakdown: %v", typeCounts)

	// Commit Kafka offsets AFTER the batch has been successfully written to the database.
	// This guarantees At-Least-Once processing.
	if err := bp.reader.CommitMessages(ctx, batch...); err != nil {
		log.Printf("Error committing offsets to Kafka: %v", err)
		// In production, you would handle this by retrying, dead-letter queuing, or halting ingestion to avoid data loss
	}
}
