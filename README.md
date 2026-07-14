# High-Volume Real-Time Analytics Pipeline MVP

[![Go Version](https://img.shields.io/github/go-mod/go-version/username/repo?color=00ADD8)](https://golang.org)
[![NestJS Version](https://img.shields.io/badge/NestJS-v10-red?logo=nestjs)](https://nestjs.com)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-blue?logo=docker)](https://docs.docker.com/compose/)
[![Kafka](https://img.shields.io/badge/Apache-Kafka-black?logo=apachekafka)](https://kafka.apache.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A portfolio-grade, high-throughput, real-time telemetry ingestion and analytical processing pipeline. This architecture is designed to handle high-frequency events (e.g., clicks, impressions, and transactions) using a non-blocking NestJS ingestion layer, an Apache Kafka message broker, a highly concurrent Go consumer, and time-series-optimized storage.

---

## 1. System Architecture

The following diagram illustrates the flow of telemetry data, illustrating how backpressure and event-loop safety are handled at each boundary:

```mermaid
graph TD
    Client[Clients / SDKs] -->|HTTP POST JSON| Ingest[NestJS Ingestion Service]
    
    subgraph IngestNode ["Ingestion Layer (Fastify + Ajv)"]
        Ingest -->|JIT compiled validation| Validate[Validate Payload]
        Validate -->|Buffer & Async Produce| KafkaProducer[KafkaJS Producer]
    end
    
    subgraph Broker ["Message Broker (Hetzner VM)"]
        KafkaProducer -->|TCP:9094| KafkaBroker["Kafka Broker (Single-Node)"]
        ZooKeeper <--> KafkaBroker
    end

    subgraph Processing ["Processing Layer (Go Consumer Group)"]
        KafkaBroker -->|Batch Fetch| GoConsumer["Go Consumer"]
        GoConsumer -->|Worker Channels| BatchBuffer[In-Memory Buffer]
    end

    subgraph Storage ["Storage Layer Options"]
        BatchBuffer -->|Option A: pgx COPY| TimescaleDB[("TimescaleDB (Hypertables)")]
        BatchBuffer -->|Option B: BatchWriteItem| DynamoDB[("AWS DynamoDB (Write-Sharded GSI)")]
    end

    style IngestNode fill:#1f2937,stroke:#3b82f6,stroke-width:2px;
    style Broker fill:#1f2937,stroke:#ef4444,stroke-width:2px;
    style Processing fill:#1f2937,stroke:#10b981,stroke-width:2px;
    style Storage fill:#1f2937,stroke:#f59e0b,stroke-width:2px;
```

---

## 2. Tech Stack & Architectural Decisions

### Ingestion Service: NestJS (TypeScript / Node.js)
* **Why Fastify?** Replaced the default Express platform with **Fastify** to double the JSON-parsing throughput and keep HTTP response overhead low.
* **Why AJV JIT Validation?** Uses compiled schemas during bootstrap to validate telemetry payloads in $O(1)$ time, shielding the CPU from runtime parsing overhead.
* **Event-Loop Safety:** The ingestion layer returns a `202 Accepted` status code immediately after pushing events to the native asynchronous Kafka producer buffer, preventing blocked execution paths.

### Message Broker: Apache Kafka (Docker Compose)
* **Dual-Listener Configuration:** Explicitly configured with separate `INTERNAL` (Docker network bridge) and `EXTERNAL` (Hetzner Cloud VM Public IP) advertised listeners, resolving routing lookup failures for external clients.
* **Durability:** Standardized with an idempotent producer setup (`maxInFlightRequests: 5`, `idempotent: true`) to ensure exact-once or strict ordered delivery.

### Consumer Service: Go (Golang)
* **High-Throughput Concurrency:** Utilizes Go channels and workers to buffer messages in memory before batch-persisting.
* **Manual Offsets:** Commits offsets manually to Kafka **only** after database transactions are confirmed, ensuring at-least-once delivery guarantees.

---

## 3. Repository Structure

```text
realtime-ana/
├── data-contracts/
│   └── telemetry-event.schema.json  # Shared JSON Schema for API validation
├── docker/
│   ├── docker-compose.yml           # Multi-listener Kafka & ZooKeeper VM config
│   └── .env.example                 # Environment setup for external host IP
├── db/
│   ├── timescale_schema.sql         # Hypertables, compression & rollup views
│   └── dynamodb_schema.json         # Single-table keys & GSI sharding design
├── ingestion-service/               # Fastify + NestJS HTTP Ingest API
│   ├── src/                         # TypeScript source code
│   └── package.json                 # Node dependencies
├── consumer-service/                # Go concurrent Batch Consumer
│   ├── main.go                      # Buffer and flush worker routines
│   └── go.mod                       # Go module dependencies
└── scripts/
    └── load_test.py                 # Async high-throughput python tester
```

---

## 4. Getting Started

### Prerequisites
* [Docker & Docker Compose](https://docs.docker.com/engine/install/)
* [Node.js v18+](https://nodejs.org/en/download/)
* [Go v1.20+](https://go.dev/doc/install)
* [Python 3.8+](https://www.python.org/downloads/) (for running the load test)

### Step 1: Spin up Kafka
Navigate to the `docker` directory and run:
```bash
cd docker
cp .env.example .env # Configure host IP if needed
docker compose up -d
```

### Step 2: Start NestJS Ingestion API
Navigate to the `ingestion-service` directory and run:
```bash
cd ingestion-service
npm install
npm run start:dev
```
The ingestion API will start listening at `http://localhost:3000`.

### Step 3: Start Go Consumer
Navigate to the `consumer-service` directory and run:
```bash
cd consumer-service
go mod tidy
go run main.go
```
The consumer will start listening to the `telemetry-events` Kafka topic.

### Step 4: Run the Load Tester
Execute the Python script to concurrently send 5,000 requests to check the pipeline performance:
```bash
pip install aiohttp
python scripts/load_test.py
```

---

## 5. Performance and Scale Strategy

### Event Loop Protection (Node.js)
If Kafka becomes congested, the client buffer will fill up. The Ingestion Service monitors its local producer memory profile. Once it reaches a designated queue threshold, it dynamically initiates load shedding, returning a `429 Too Many Requests` status, protecting the server node from Out Of Memory (OOM) failures.

### Database Batching (Go)
To optimize storage I/O:
* **TimescaleDB:** The Go consumer leverages the native PostgreSQL **`COPY` protocol** (via `pgx.CopyFrom`), which streams raw bytes directly to database pages, bypassing query planning overhead and enabling ingestion speeds up to **100k+ events/second**.
* **DynamoDB:** Messages are batched into arrays of up to **25 records** using `BatchWriteItem`.

### Mitigating Partition Hotspots
To prevent write hotspots when utilizing DynamoDB, a **GSI Write Sharding** strategy is used:
1. Suffix a random shard ID (`0` to `9`) to the GSI partition key at write time.
2. When querying specific event categories, run **10 concurrent scatter-gather queries** and combine/sort the output streams in Go.

---

## 6. Contributing

Contributions are welcome! Please open an issue or submit a pull request with any pipeline optimizations or DB driver integrations.

## 7. License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
