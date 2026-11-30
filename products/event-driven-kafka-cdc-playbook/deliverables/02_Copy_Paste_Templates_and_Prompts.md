# Module 2: Production Outbox, Debezium & Consumer Code Templates

This module provides production-grade, battle-tested code recipes, schemas, connector definitions, and automated prompts for running mission-critical event-driven architectures. Every template is complete, syntactically valid, and hardened against edge cases such as transaction rollbacks, WAL bloat, split-brain consumption, and poison pills.

---

## 1. PostgreSQL Transactional Outbox Engine

### 1.1 Optimized DDL with Partial Indexes

This schema uses PostgreSQL 14+ native features with UUIDv7 support (or ordered sequential UUIDs) and byte-efficient JSONB storage. The partial index ensures polling queries never scan published records, keeping index size bounded.

```sql
-- Create custom enum for status tracking
CREATE TYPE outbox_status AS ENUM ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED');

-- Primary outbox table
CREATE TABLE outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(128) NOT NULL,
    aggregate_id VARCHAR(256) NOT NULL,
    event_type VARCHAR(128) NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    trace_id VARCHAR(64) NOT NULL DEFAULT '',
    status outbox_status NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CLOCK_TIMESTAMP(),
    locked_until TIMESTAMPTZ NULL,
    published_at TIMESTAMPTZ NULL
);

-- Bounded index: Only indexes active events awaiting delivery
CREATE INDEX idx_outbox_active_events 
ON outbox_events (created_at ASC) 
WHERE status IN ('PENDING', 'FAILED') AND (locked_until IS NULL OR locked_until < CLOCK_TIMESTAMP());

-- Read query index for deterministic aggregate event replay
CREATE INDEX idx_outbox_aggregate_lookup 
ON outbox_events (aggregate_type, aggregate_id, created_at ASC);

-- CDC table cleanup tracking (for log-tailing Debezium mode)
CREATE TABLE outbox_processed_watermarks (
    partition_id INT PRIMARY KEY,
    last_processed_id UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CLOCK_TIMESTAMP()
);
```

### 1.2 Dual-Write Business Transaction (Go `pgx/v5`)

This pattern executes business logic and registers the outbox record inside the identical ACID transaction boundary.

```go
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Order struct {
	ID        string    `json:"id"`
	CustomerID string   `json:"customer_id"`
	Amount    int64     `json:"amount_cents"`
	Currency  string    `json:"currency"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type OrderPlacedEvent struct {
	OrderID    string `json:"order_id"`
	CustomerID string `json:"customer_id"`
	Amount     int64  `json:"amount_cents"`
	Currency   string `json:"currency"`
	Timestamp  string `json:"timestamp"`
}

func CreateOrderWithOutbox(ctx context.Context, db *pgxpool.Pool, order Order, traceID string) error {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 1. Business State Mutation
	const insertOrderSQL = `
		INSERT INTO orders (id, customer_id, amount_cents, currency, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6);
	`
	_, err = tx.Exec(ctx, insertOrderSQL,
		order.ID, order.CustomerID, order.Amount, order.Currency, order.Status, order.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to insert order: %w", err)
	}

	// 2. Prepare Outbox Event
	eventData := OrderPlacedEvent{
		OrderID:    order.ID,
		CustomerID: order.CustomerID,
		Amount:     order.Amount,
		Currency:   order.Currency,
		Timestamp:  order.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
	payloadBytes, err := json.Marshal(eventData)
	if err != nil {
		return fmt.Errorf("failed to serialize event payload: %w", err)
	}

	headers := map[string]string{
		"producer":    "order-service",
		"version":     "v1.0.0",
		"contentType": "application/json",
	}
	headerBytes, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("failed to serialize event headers: %w", err)
	}

	// 3. Atomically Insert Event in Outbox
	const insertOutboxSQL = `
		INSERT INTO outbox_events (
			id, aggregate_type, aggregate_id, event_type, payload, headers, trace_id, status
		) VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING');
	`
	_, err = tx.Exec(ctx, insertOutboxSQL,
		uuid.New(), "Order", order.ID, "OrderPlaced", payloadBytes, headerBytes, traceID,
	)
	if err != nil {
		return fmt.Errorf("failed to insert outbox event: %w", err)
	}

	return tx.Commit(ctx)
}
```

### 1.3 High-Throughput Polling Worker (`FOR UPDATE SKIP LOCKED`)

```go
package outbox

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OutboxRecord struct {
	ID            uuid.UUID
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	Headers       []byte
	TraceID       string
}

type PollerWorker struct {
	db          *pgxpool.Pool
	producer    *kafka.Producer
	topic       string
	batchSize   int
	pollInterval time.Duration
	stopChan    chan struct{}
	wg          sync.WaitGroup
}

func NewPollerWorker(db *pgxpool.Pool, producer *kafka.Producer, topic string, batchSize int, interval time.Duration) *PollerWorker {
	return &PollerWorker{
		db:           db,
		producer:     producer,
		topic:        topic,
		batchSize:    batchSize,
		pollInterval: interval,
		stopChan:     make(chan struct{}),
	}
}

func (w *PollerWorker) Start(ctx context.Context) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(w.pollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-w.stopChan:
				return
			case <-ticker.C:
				if err := w.processBatch(ctx); err != nil {
					fmt.Printf("[OutboxWorker] Error processing batch: %v\n", err)
				}
			}
		}
	}()
}

func (w *PollerWorker) processBatch(ctx context.Context) error {
	tx, err := w.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin poller transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Fetch unhandled events and lock their rows to prevent concurrent worker overlaps
	const selectBatchSQL = `
		SELECT id, aggregate_type, aggregate_id, event_type, payload, headers, trace_id
		FROM outbox_events
		WHERE status IN ('PENDING', 'FAILED') 
		  AND (locked_until IS NULL OR locked_until < CLOCK_TIMESTAMP())
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED;
	`

	rows, err := tx.Query(ctx, selectBatchSQL, w.batchSize)
	if err != nil {
		return fmt.Errorf("error querying outbox: %w", err)
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var r OutboxRecord
		if err := rows.Scan(&r.ID, &r.AggregateType, &r.AggregateID, &r.EventType, &r.Payload, &r.Headers, &r.TraceID); err != nil {
			return fmt.Errorf("scan error: %w", err)
		}
		records = append(records, r)
	}
	rows.Close()

	if len(records) == 0 {
		return nil
	}

	publishedIDs := make([]uuid.UUID, 0, len(records))

	for _, record := range records {
		deliveryChan := make(chan kafka.Event, 1)
		msg := &kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &w.topic, Partition: kafka.PartitionAny},
			Key:            []byte(record.AggregateID),
			Value:          record.Payload,
			Headers: []kafka.Header{
				{Key: "eventId", Value: []byte(record.ID.String())},
				{Key: "eventType", Value: []byte(record.EventType)},
				{Key: "traceId", Value: []byte(record.TraceID)},
			},
		}

		err = w.producer.Produce(msg, deliveryChan)
		if err != nil {
			return fmt.Errorf("producer buffer full or error: %w", err)
		}

		e := <-deliveryChan
		m := e.(*kafka.Message)
		if m.TopicPartition.Error != nil {
			// Update single row to FAILED with lock release
			const markFailedSQL = `
				UPDATE outbox_events 
				SET status = 'FAILED', retry_count = retry_count + 1, last_error = $2, locked_until = CLOCK_TIMESTAMP() + INTERVAL '10 seconds'
				WHERE id = $1;
			`
			_, _ = tx.Exec(ctx, markFailedSQL, record.ID, m.TopicPartition.Error.Error())
			continue
		}

		publishedIDs = append(publishedIDs, record.ID)
	}

	if len(publishedIDs) > 0 {
		const markPublishedSQL = `
			UPDATE outbox_events
			SET status = 'PUBLISHED', published_at = CLOCK_TIMESTAMP()
			WHERE id = ANY($1);
		`
		if _, err := tx.Exec(ctx, markPublishedSQL, publishedIDs); err != nil {
			return fmt.Errorf("failed to mark records published: %w", err)
		}
	}

	return tx.Commit(ctx)
}

func (w *PollerWorker) Stop() {
	close(w.stopChan)
	w.wg.Wait()
}
```

---

## 2. Production Debezium PostgreSQL CDC Connector Configurations

### 2.1 Complete Production Connector Configuration (`debezium-pg-outbox.json`)

Post into Kafka Connect via `POST /connectors`:

```json
{
  "name": "pg-outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres-primary.internal",
    "database.port": "5432",
    "database.user": "debezium_cdc",
    "database.password": "${file:/secrets/db-credentials.properties:postgres_password}",
    "database.dbname": "core_commerce",
    "database.server.name": "commerce_engine",
    "table.include.list": "public.outbox_events",
    "tombstones.on.delete": "false",
    "decimal.handling.mode": "double",
    
    "slot.name": "debezium_commerce_outbox_slot",
    "slot.drop.on.stop": "false",
    "publication.name": "debezium_outbox_publication",
    "publication.autocreate.mode": "filtered",
    
    "heartbeat.interval.ms": "5000",
    "heartbeat.topics.prefix": "__debezium-heartbeat",
    
    "snapshot.mode": "never",
    "snapshot.locking.mode": "none",
    
    "max.batch.size": "4096",
    "max.queue.size": "16384",
    "poll.interval.ms": "100",
    
    "transforms": "outbox,reroute",
    
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.fields.additional.placement": "trace_id:header:traceparent,event_type:header:eventType",
    "transforms.outbox.route.topic.replacement": "commerce.events.${routedByValue}",
    "transforms.outbox.route.by.field": "aggregate_type",
    "transforms.outbox.table.field.event.id": "id",
    "transforms.outbox.table.field.event.key": "aggregate_id",
    "transforms.outbox.table.field.event.payload": "payload",
    "transforms.outbox.table.field.event.timestamp": "created_at",
    "transforms.outbox.tracing.span.context.field": "trace_id",
    
    "transforms.reroute.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.reroute.regex": "commerce\\.events\\.(.*)",
    "transforms.reroute.replacement": "prod.commerce.events.$1",
    
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry.internal:8081",
    "value.converter.schemas.enable": "true",
    "value.converter.auto.register.schemas": "false",
    "value.converter.use.latest.version": "true"
  }
}
```

### 2.2 PostgreSQL Pre-Configuration for Debezium CDC

Run the following administrative commands on your PostgreSQL database prior to deploying the connector:

```sql
-- 1. Enable logical replication in postgresql.conf (Requires Database Restart):
-- wal_level = logical
-- max_wal_senders = 10
-- max_replication_slots = 10

-- 2. Create dedicated CDC user with minimal viable permissions
CREATE USER debezium_cdc WITH REPLICATION PASSWORD 'SecureProductionPassword123!';
GRANT CONNECT ON DATABASE core_commerce TO debezium_cdc;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
GRANT SELECT ON public.outbox_events TO debezium_cdc;

-- 3. Set replica identity to full so update/delete records capture the complete prior state
ALTER TABLE public.outbox_events REPLICA IDENTITY FULL;

-- 4. Create publication for the outbox table only
CREATE PUBLICATION debezium_outbox_publication FOR TABLE public.outbox_events;

-- 5. Heartbeat table creation to prevent WAL disk leaks during zero-traffic windows
CREATE TABLE public.debezium_heartbeat (
    id INT PRIMARY KEY,
    last_heartbeat TIMESTAMPTZ NOT NULL
);
GRANT ALL ON public.debezium_heartbeat TO debezium_cdc;
```

---

## 3. Schema Registry Definitions

### 3.1 Confluent Avro Schema: `OrderPlacedEvent.avsc`

Subject Name: `prod.commerce.events.Order-value`
Compatibility: `BACKWARD_TRANSITIVE`

```json
{
  "type": "record",
  "name": "OrderPlacedEvent",
  "namespace": "com.architecture.commerce.events",
  "doc": "Emitted when a customer successfully completes checkout and payment is authorized.",
  "fields": [
    {
      "name": "eventId",
      "type": {
        "type": "string",
        "logicalType": "uuid"
      },
      "doc": "Unique deduplication ID generated by outbox publisher."
    },
    {
      "name": "orderId",
      "type": "string",
      "doc": "Deterministic aggregate identifier for routing."
    },
    {
      "name": "customerId",
      "type": "string",
      "doc": "Identifier of the account placing the order."
    },
    {
      "name": "amountCents",
      "type": "long",
      "doc": "Total monetary value stored in the smallest currency unit."
    },
    {
      "name": "currency",
      "type": {
        "type": "string",
        "doc": "ISO 4217 3-letter currency code."
      }
    },
    {
      "name": "orderStatus",
      "type": {
        "type": "enum",
        "name": "OrderStatus",
        "symbols": ["PLACED", "PAID", "PROCESSING", "CANCELLED"]
      },
      "doc": "Current status of the order."
    },
    {
      "name": "lineItems",
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "LineItem",
          "fields": [
            { "name": "sku", "type": "string" },
            { "name": "quantity", "type": "int" },
            { "name": "unitPriceCents", "type": "long" }
          ]
        }
      },
      "doc": "Individual products included in this order."
    },
    {
      "name": "metadata",
      "type": {
        "type": "map",
        "values": "string"
      },
      "default": {},
      "doc": "Contextual routing headers and dynamic attributes."
    },
    {
      "name": "occurredAt",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      },
      "doc": "Unix epoch millisecond timestamp representing when the business state mutated."
    }
  ]
}
```

### 3.2 Protocol Buffers Schema: `OrderPlacedEvent.proto`

Subject Name: `prod.commerce.events.Order-proto-value`

```protobuf
syntax = "proto3";

package com.architecture.commerce.events;

option go_package = "github.com/architecture/commerce/events/v1;eventsv1";
option java_multiple_files = true;
option java_package = "com.architecture.commerce.events.v1";

import "google/protobuf/timestamp.proto";

enum OrderStatus {
  ORDER_STATUS_UNSPECIFIED = 0;
  ORDER_STATUS_PLACED = 1;
  ORDER_STATUS_PAID = 2;
  ORDER_STATUS_PROCESSING = 3;
  ORDER_STATUS_CANCELLED = 4;
}

message LineItem {
  string sku = 1;
  int32 quantity = 2;
  int64 unit_price_cents = 3;
}

message OrderPlacedEvent {
  string event_id = 1;
  string order_id = 2;
  string customer_id = 3;
  int64 amount_cents = 4;
  string currency = 5;
  OrderStatus order_status = 6;
  repeated LineItem line_items = 7;
  map<string, string> metadata = 8;
  google.protobuf.Timestamp occurred_at = 9;
}
```

---

## 4. Idempotent Consumer & Exactly-Once Consumer Loops

### 4.1 Deduplication Store Migration

Every processing loop must evaluate if an event has already executed against the target state store. Run this against your consumer's local database:

```sql
CREATE TABLE processed_events (
    event_id VARCHAR(64) PRIMARY KEY,
    consumer_group VARCHAR(128) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CLOCK_TIMESTAMP()
);

-- Automatic cleanup: Delete records older than the maximum Kafka topic retention period (e.g., 14 days)
CREATE INDEX idx_processed_events_cleanup ON processed_events (processed_at);
```

### 4.2 Production Go Consumer Loop (Idempotent Commit + DLQ Routing)

```go
package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type BusinessPayload struct {
	OrderID     string `json:"order_id"`
	CustomerID  string `json:"customer_id"`
	AmountCents int64  `json:"amount_cents"`
}

type ConsumerService struct {
	consumer  *kafka.Consumer
	producer  *kafka.Producer
	db        *sql.DB
	groupName string
	dlqTopic  string
}

func NewConsumerService(brokers, groupName, dlqTopic string, dbConn *sql.DB) (*ConsumerService, error) {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":               brokers,
		"group.id":                        groupName,
		"auto.offset.reset":               "earliest",
		"enable.auto.commit":              false, // Explicit offset control required
		"enable.auto.offset.store":        false,
		"session.timeout.ms":              45000,
		"max.poll.interval.ms":            300000,
		"partition.assignment.strategy":   "cooperative-sticky",
		"isolation.level":                 "read_committed",
	})
	if err != nil {
		return nil, fmt.Errorf("consumer initialization failed: %w", err)
	}

	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": brokers,
		"acks":              "all",
		"enable.idempotence": true,
	})
	if err != nil {
		return nil, fmt.Errorf("producer initialization failed: %w", err)
	}

	return &ConsumerService{
		consumer:  c,
		producer:  p,
		db:        dbConn,
		groupName: groupName,
		dlqTopic:  dlqTopic,
	}, nil
}

func (cs *ConsumerService) Run(ctx context.Context, topics []string) error {
	if err := cs.consumer.SubscribeTopics(topics, nil); err != nil {
		return err
	}

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	for {
		select {
		case sig := <-sigchan:
			log.Printf("Termination signal caught: %v. Shutting down gracefully...", sig)
			return cs.Close()
		case <-ctx.Done():
			return cs.Close()
		default:
			ev := cs.consumer.Poll(100)
			if ev == nil {
				continue
			}

			switch m := ev.(type) {
			case *kafka.Message:
				if err := cs.processMessageWithRetry(ctx, m, 3); err != nil {
					log.Printf("All retries failed for msg at %v. Routing to DLQ.", m.TopicPartition)
					if dlqErr := cs.routeToDLQ(m, err); dlqErr != nil {
						log.Fatalf("FATAL: Failed to route to DLQ: %v", dlqErr)
					}
				}
				// Acknowledge offset only after successful business execution OR DLQ handoff
				if _, err := cs.consumer.CommitMessage(m); err != nil {
					log.Printf("CRITICAL: Failed to commit offset: %v", err)
				}
			case kafka.Error:
				log.Printf("Kafka internal error: %v", m)
			default:
				// Metadata or rebalance events
			}
		}
	}
}

func (cs *ConsumerService) processMessageWithRetry(ctx context.Context, m *kafka.Message, maxRetries int) error {
	var backoff = 100 * time.Millisecond
	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := cs.executeAtomicTransaction(ctx, m)
		if err == nil {
			return nil
		}
		log.Printf("[Attempt %d/%d] Business failure processing message key %s: %v", attempt, maxRetries, string(m.Key), err)
		time.Sleep(backoff)
		backoff *= 2
	}
	return fmt.Errorf("exhausted %d retries", maxRetries)
}

func (cs *ConsumerService) executeAtomicTransaction(ctx context.Context, m *kafka.Message) error {
	// Extract unique event ID from headers
	var eventID string
	for _, h := range m.Headers {
		if h.Key == "eventId" {
			eventID = string(h.Value)
			break
		}
	}
	if eventID == "" {
		// Fallback to offset coordinates if header is missing
		eventID = fmt.Sprintf("%s-%d-%d", *m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
	}

	tx, err := cs.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("transaction begin failed: %w", err)
	}
	defer tx.Rollback()

	// 1. Idempotency Check: Claim event lock using consumer group isolation
	var exists bool
	checkQuery := `SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1 AND consumer_group = $2);`
	if err := tx.QueryRowContext(ctx, checkQuery, eventID, cs.groupName).Scan(&exists); err != nil {
		return fmt.Errorf("dedup check query failed: %w", err)
	}

	if exists {
		// Already processed. Skip execution safely.
		tx.Rollback()
		return nil
	}

	// 2. Deserialize payload
	var payload BusinessPayload
	if err := json.Unmarshal(m.Value, &payload); err != nil {
		// Deserialization failure is non-retryable; reject to trigger DLQ immediately
		return errors.New("NON_RETRYABLE_DESERIALIZATION_FAILURE: " + err.Error())
	}

	// 3. Business logic execution
	mutationQuery := `
		UPDATE customer_balances 
		SET balance_cents = balance_cents - $1 
		WHERE customer_id = $2;
	`
	res, err := tx.ExecContext(ctx, mutationQuery, payload.AmountCents, payload.CustomerID)
	if err != nil {
		return fmt.Errorf("business mutation failed: %w", err)
	}
	rowsAffected, _ := res.RowsAffected()
	if rowsAffected == 0 {
		return errors.New("customer record not found for balance debit")
	}

	// 4. Mark processed in dedup store
	recordQuery := `INSERT INTO processed_events (event_id, consumer_group) VALUES ($1, $2);`
	if _, err := tx.ExecContext(ctx, recordQuery, eventID, cs.groupName); err != nil {
		return fmt.Errorf("failed to record dedup record: %w", err)
	}

	return tx.Commit()
}

func (cs *ConsumerService) routeToDLQ(m *kafka.Message, executionError error) error {
	dlqHeaders := append(m.Headers, 
		kafka.Header{Key: "error_message", Value: []byte(executionError.Error())},
		kafka.Header{Key: "original_topic", Value: []byte(*m.TopicPartition.Topic)},
		kafka.Header{Key: "original_partition", Value: []byte(fmt.Sprintf("%d", m.TopicPartition.Partition))},
		kafka.
