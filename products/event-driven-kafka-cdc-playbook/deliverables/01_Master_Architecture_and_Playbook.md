# Module 1: Event-Driven Topology & Core Architectural Patterns

This guide provides the foundational blueprints, deterministic partitioning strategies, and state-machine mechanics required to engineer resilient distributed systems on Apache Kafka.

---

## 1. Choreography vs. Orchestration: Distributed State Traversal

Selecting between Choreography and Orchestration dictates how distributed transactions (Sagas) transition through states, isolate side effects, and execute compensating actions.

```
CHOREOGRAPHY (Decentralized Reactive Chain)
[Order Service] --(OrderCreated)--> [Payment Service] --(PaymentCaptured)--> [Inventory Service]
       ^                                    | (PaymentFailed)                      |
       |                                    v                                      |
       +-----------------------------(CancelOrder)---------------------------------+

ORCHESTRATION (Centralized Command-Driven State Machine)
                          [Order Saga Orchestrator]
                            /         |          \
   (1. ProcessPayment)     /          |           \ (3. ReserveStock)
                          v           |            v
                 [Payment Service]    |    [Inventory Service]
                          ^           |            ^
   (2. PaymentCaptured)    \          |           / (4. StockReserved)
                            \         |          /
                             +--------+---------+
```

### 1.1 Architectural Comparison Matrix

| Architectural Vector | Event Choreography | Orchestration Engine |
| :--- | :--- | :--- |
| **Coupling Type** | Afferent/Efferent loose coupling via domain events. | High logical coupling to coordinator; low service-to-service coupling. |
| **Visibility & Traceability** | Low; requires distributed tracing (OpenTelemetry context injection) across all hops. | High; centralized state machine maintains execution history and active steps. |
| **Failure Compensation** | Complex; backward compensations require chained compensating events across multiple topics. | Deterministic; orchestrator issues explicit undo commands in reverse order. |
| **Deadlock / Cyclic Risk** | High in workflows spanning $>4$ services without strict state validation. | None; state transitions are modeled as a Directed Acyclic Graph (DAG). |
| **Throughput Ceiling** | Very High; non-blocking reactive pipelines utilizing native Kafka streaming. | Moderate to High; bounded by orchestrator persistence throughput and lock contention. |
| **Recommended Scope** | Simple linear flows (2–3 domains), streaming analytics, notification pipelines. | High-value, multi-step business transactions (checkout, fund transfer, provisioning). |

### 1.2 Orchestrator State Machine Implementation

Below is a complete, production-grade Go implementation of a Saga Orchestrator executing an order lifecycle with compensating transactions, state persistence, and idempotent retries.

```go
package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type SagaStatus string

const (
	StatusPending     SagaStatus = "PENDING"
	StatusExecuting   SagaStatus = "EXECUTING"
	StatusCompensating SagaStatus = "COMPENSATING"
	StatusFailed      SagaStatus = "FAILED"
	StatusCompleted   SagaStatus = "COMPLETED"
)

type StepState string

const (
	StepPending   StepState = "PENDING"
	StepSucceeded StepState = "SUCCEEDED"
	StepFailed    StepState = "FAILED"
	StepReverted  StepState = "REVERTED"
)

type Step interface {
	Name() string
	Execute(ctx context.Context, sagaID string, payload []byte) error
	Compensate(ctx context.Context, sagaID string, payload []byte) error
}

type StepRecord struct {
	Name      string    `json:"name"`
	State     StepState `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
	Error     string    `json:"error,omitempty"`
}

type SagaInstance struct {
	ID           string       `json:"id"`
	CurrentStep  int          `json:"current_step"`
	Status       SagaStatus   `json:"status"`
	Payload      []byte       `json:"payload"`
	StepRecords  []StepRecord `json:"step_records"`
	UpdatedEpoch int64        `json:"updated_epoch"`
}

type StateStore interface {
	Load(ctx context.Context, sagaID string) (*SagaInstance, error)
	Save(ctx context.Context, instance *SagaInstance) error
}

type Coordinator struct {
	steps []Step
	store StateStore
}

func NewCoordinator(steps []Step, store StateStore) *Coordinator {
	return &Coordinator{
		steps: steps,
		store: store,
	}
}

func (c *Coordinator) Execute(ctx context.Context, sagaID string, payload []byte) error {
	instance, err := c.store.Load(ctx, sagaID)
	if err != nil {
		instance = &SagaInstance{
			ID:           sagaID,
			CurrentStep:  0,
			Status:       StatusExecuting,
			Payload:      payload,
			StepRecords:  make([]StepRecord, len(c.steps)),
			UpdatedEpoch: time.Now().UnixNano(),
		}
		for i, step := range c.steps {
			instance.StepRecords[i] = StepRecord{
				Name:      step.Name(),
				State:     StepPending,
				UpdatedAt: time.Now().UTC(),
			}
		}
		if saveErr := c.store.Save(ctx, instance); saveErr != nil {
			return fmt.Errorf("failed to initialize saga state: %w", saveErr)
		}
	}

	for i := instance.CurrentStep; i < len(c.steps); i++ {
		step := c.steps[i]
		instance.CurrentStep = i
		instance.Status = StatusExecuting
		
		err := step.Execute(ctx, sagaID, instance.Payload)
		if err != nil {
			instance.StepRecords[i].State = StepFailed
			instance.StepRecords[i].Error = err.Error()
			instance.StepRecords[i].UpdatedAt = time.Now().UTC()
			instance.Status = StatusCompensating
			_ = c.store.Save(ctx, instance)
			
			return c.compensate(ctx, instance, i)
		}

		instance.StepRecords[i].State = StepSucceeded
		instance.StepRecords[i].UpdatedAt = time.Now().UTC()
		instance.UpdatedEpoch = time.Now().UnixNano()
		if saveErr := c.store.Save(ctx, instance); saveErr != nil {
			return fmt.Errorf("state persistence failure at step %s: %w", step.Name(), saveErr)
		}
	}

	instance.Status = StatusCompleted
	instance.UpdatedEpoch = time.Now().UnixNano()
	return c.store.Save(ctx, instance)
}

func (c *Coordinator) compensate(ctx context.Context, instance *SagaInstance, failedIndex int) error {
	var compErrors []error
	for i := failedIndex; i >= 0; i-- {
		// Only compensate steps that succeeded or failed mid-execution
		if instance.StepRecords[i].State == StepPending || instance.StepRecords[i].State == StepReverted {
			continue
		}
		
		step := c.steps[i]
		if err := step.Compensate(ctx, instance.ID, instance.Payload); err != nil {
			compErrors = append(compErrors, fmt.Errorf("compensation failed at %s: %w", step.Name(), err))
			// Unrecoverable compensation errors must route to dead-letter storage
			continue
		}
		instance.StepRecords[i].State = StepReverted
		instance.StepRecords[i].UpdatedAt = time.Now().UTC()
		_ = c.store.Save(ctx, instance)
	}

	instance.Status = StatusFailed
	instance.UpdatedEpoch = time.Now().UnixNano()
	_ = c.store.Save(ctx, instance)

	if len(compErrors) > 0 {
		return errors.Join(compErrors...)
	}
	return errors.New("saga failed and fully compensated")
}
```

---

## 2. Event Sourcing vs. Event Notification vs. Event-Carried State Transfer

Choosing the correct event structure ensures consumers have the required context without overburdening Kafka message brokers or query APIs.

```
EVENT NOTIFICATION
{ "event": "OrderPlaced", "order_id": "ORD-123" }
--> Consumer must query Order Service API (High afferent coupling, N+1 query problem)

EVENT-CARRIED STATE TRANSFER (ECST)
{ "event": "OrderPlaced", "order_id": "ORD-123", "customer": {...}, "items": [...], "snapshot_version": 4 }
--> Consumer independently updates local datastore (Zero query amplification, higher payload size)

EVENT SOURCING
Topic: "order-events-ORD-123"
Events: [OrderInitialized, ItemAdded, DiscountApplied, PaymentMethodAttached, OrderSubmitted]
--> State is the fold/projection over the immutable append-only event stream
```

### 2.1 Pattern Trade-Off Matrix

| Structural Pattern | Network Overhead | Storage Overhead | Upstream API Dependency | Schema Volatility |
| :--- | :--- | :--- | :--- | :--- |
| **Event Notification** | Minimal payload ($<1\text{ KB}$). | Negligible topic disk utilization. | High; creates an HTTP/gRPC fanout hammer on producers. | Low; contains only primary identifiers and timestamp. |
| **Event-Carried State Transfer** | Moderate ($5\text{ KB} - 200\text{ KB}$). | High; requires tuned log retention/compaction. | None; consumers maintain autonomous, isolated read projections. | High; breaking changes impact all downstream consumer decoders. |
| **Event Sourcing** | High aggregated write I/O. | Highest; append-only immutable history, never mutated. | None; consumer can reconstruct state at any historical sequence point. | Critical; requires forward/backward compatible schema evolutions or event upcasters. |

### 2.2 Production Event Schema Specifications

#### Event Notification Schema (JSON Schema Draft-07)
```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "OrderCreatedNotification",
  "type": "object",
  "properties": {
    "specversion": { "type": "string", "enum": ["1.0"] },
    "type": { "type": "string", "enum": ["com.retail.orders.notification.v1"] },
    "source": { "type": "string", "format": "uri-reference" },
    "id": { "type": "string", "format": "uuid" },
    "time": { "type": "string", "format": "date-time" },
    "datacontenttype": { "type": "string", "enum": ["application/json"] },
    "data": {
      "type": "object",
      "properties": {
        "order_id": { "type": "string", "pattern": "^ORD-[0-9]{8}$" },
        "resource_uri": { "type": "string", "format": "uri-reference" }
      },
      "required": ["order_id", "resource_uri"],
      "additionalProperties": false
    }
  },
  "required": ["specversion", "type", "source", "id", "time", "datacontenttype", "data"],
  "additionalProperties": false
}
```

#### Event-Carried State Transfer (Apache Avro IDL)
```protobuf
@namespace("com.retail.orders.ecst.v1")
protocol OrderStateProtocol {

    enum OrderStatus {
        CREATED,
        PAYMENT_PROCESSED,
        FULFILLED,
        CANCELLED
    }

    record LineItem {
        string sku;
        int quantity;
        long unit_price_cents;
    }

    record OrderStateEvent {
        string event_id;
        string trace_id;
        long timestamp_millis;
        string order_id;
        string customer_id;
        OrderStatus status;
        array<LineItem> items;
        long total_tax_cents;
        long gross_amount_cents;
        long schema_version = 1;
        union { null, string } cancellation_reason = null;
    }
}
```

---

## 3. CQRS Boundary Hardening & Projection Mechanics

Command Query Responsibility Segregation (CQRS) mandates physical or logical separation between the command interface (write path) and query projections (read path).

```
                      +-------------------+
                      |   Client Write    |
                      +---------+---------+
                                |
                                v
                   +-------------------------+
                   |  Order Command Handler  |
                   |   (Writes to Postgres)  |
                   +------------+------------+
                                |
                          (Outbox Table)
                                |
                                v
                   +-------------------------+
                   |   Debezium CDC Engine   |
                   +------------+------------+
                                |
                                v
                     (Kafka: order-events)
                                |
                                v
                   +-------------------------+
                   |   Read Model Projector  |
                   +------------+------------+
                                |
                                v
                   +-------------------------+
                   |     Elasticsearch /     |
                   |      Read Replica       |
                   +------------+------------+
                                ^
                                |
                      +---------+---------+
                      |   Client Query    |
                      +-------------------+
```

### 3.1 Resolving Eventual Consistency Windows (Read-Your-Own-Writes)

When a client issues a command, the read store updates asynchronously. If the client queries the read store immediately, stale data may be returned. Resolve this via deterministic version matching or monotonic sequencing tokens.

```
Client             Command API             Database             Projector            Read Store
  |                     |                     |                     |                    |
  |-- 1. POST Order --->|                     |                     |                    |
  |                     |-- 2. Insert Tx ---->|                     |                    |
  |                     |   (Version = 42)    |                     |                    |
  |<-- 3. Ack ----------|                     |                     |                    |
  |   (X-Sequence: 42)  |                     |-- 3. CDC Stream --->|                    |
  |                                                                 |-- 4. Update Idx -->|
  |                                                                 |   (Version = 42)   |
  |-- 5. GET /orders/123 ---------------------------------------------------------------->|
  |      (If-Match-Sequence: 42)                                                          |
  |                                                                                       |-- Polling Loop
  |                                                                                       |   Until Version >= 42
  |<-- 6. Return Payload -----------------------------------------------------------------|
```

### 3.2 Idempotent Projection Engine (TypeScript / Node.js)

The following service ingests outbox-published domain events, enforces deterministic monotonic ordering via an in-database watermarking tracking table, and updates an Elasticsearch or PostgreSQL read projection idempotently.

```typescript
import { Client as PGClient } from 'pg';
import { Kafka, EachMessagePayload } from 'kafkajs';

interface DomainEvent<T> {
  eventId: string;
  aggregateId: string;
  aggregateType: string;
  sequenceNumber: number;
  eventType: string;
  occurredAt: string;
  payload: T;
}

interface OrderPayload {
  orderId: string;
  customerId: string;
  totalCents: number;
  status: string;
}

export class OrderProjectionEngine {
  private pgClient: PGClient;
  private kafkaConsumer: any;

  constructor(pgClient: PGClient, kafkaBrokers: string[]) {
    this.pgClient = pgClient;
    const kafka = new Kafka({
      clientId: 'order-projector-daemon',
      brokers: kafkaBrokers,
    });
    this.kafkaConsumer = kafka.consumer({ groupId: 'order-read-projection-group' });
  }

  public async start(): Promise<void> {
    await this.pgClient.connect();
    await this.kafkaConsumer.connect();
    await this.kafkaConsumer.subscribe({ topic: 'retail.order.events', fromBeginning: true });

    await this.kafkaConsumer.run({
      autoCommit: false,
      eachMessage: async (payload: EachMessagePayload) => {
        await this.processEvent(payload);
      },
    });
  }

  private async processEvent(messagePayload: EachMessagePayload): Promise<void> {
    const rawValue = messagePayload.message.value?.toString();
    if (!rawValue) return;

    const event: DomainEvent<OrderPayload> = JSON.parse(rawValue);

    // Explicit database transaction ensuring atomic read-model and offset tracking
    const client = this.pgClient;
    try {
      await client.query('BEGIN');

      // 1. Fetch current sequence watermark for the aggregate instance
      const watermarkResult = await client.query(
        `SELECT last_processed_sequence 
         FROM projection_watermarks 
         WHERE aggregate_id = $1 
         FOR UPDATE`,
        [event.aggregateId]
      );

      const currentWatermark = watermarkResult.rows[0]?.last_processed_sequence ?? -1;

      // 2. Strict Deterministic Monotonicity & Idempotency Check
      if (event.sequenceNumber <= currentWatermark) {
        // Stale or duplicate delivery: acknowledge and bypass
        await client.query('COMMIT');
        await this.kafkaConsumer.commitOffsets([
          {
            topic: messagePayload.topic,
            partition: messagePayload.partition,
            offset: (BigInt(messagePayload.message.offset) + 1n).toString(),
          },
        ]);
        return;
      }

      if (event.sequenceNumber !== currentWatermark + 1) {
        // Gap detected: out-of-order execution, must break processing and throw to trigger retry
        throw new Error(
          `Sequence invariant broken for aggregate ${event.aggregateId}. Expected: ${currentWatermark + 1}, Got: ${event.sequenceNumber}`
        );
      }

      // 3. Apply state mutation to Read Projection Model
      await this.applyProjection(client, event);

      // 4. Update the aggregate watermark
      await client.query(
        `INSERT INTO projection_watermarks (aggregate_id, aggregate_type, last_processed_sequence, updated_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (aggregate_id)
         DO UPDATE SET 
            last_processed_sequence = EXCLUDED.last_processed_sequence,
            updated_at = EXCLUDED.updated_at`,
        [event.aggregateId, event.aggregateType, event.sequenceNumber]
      );

      await client.query('COMMIT');

      // 5. Commit Kafka offset only after deterministic DB commit
      await this.kafkaConsumer.commitOffsets([
        {
          topic: messagePayload.topic,
          partition: messagePayload.partition,
          offset: (BigInt(messagePayload.message.offset) + 1n).toString(),
        },
      ]);
    } catch (error) {
      await client.query('ROLLBACK');
      throw error; // Kafka consumer re-reads from last committed offset or triggers DLT mechanism
    }
  }

  private async applyProjection(client: PGClient, event: DomainEvent<OrderPayload>): Promise<void> {
    switch (event.eventType) {
      case 'OrderCreated':
        await client.query(
          `INSERT INTO view_orders (order_id, customer_id, total_amount, status, last_event_id, version)
           VALUES ($1, $2, $3, $4, $5, $6)`,
          [
            event.payload.orderId,
            event.payload.customerId,
            event.payload.totalCents / 100,
            event.payload.status,
            event.eventId,
            event.sequenceNumber,
          ]
        );
        break;

      case 'OrderStatusUpdated':
        await client.query(
          `UPDATE view_orders 
           SET status = $1, last_event_id = $2, version = $3 
           WHERE order_id = $4`,
          [event.payload.status, event.eventId, event.sequenceNumber, event.payload.orderId]
        );
        break;

      default:
        // Gracefully ignore unmapped read-model projection events
        break;
    }
  }
}
```

---

## 4. Partition Key Architecture for Deterministic Ordering

Kafka guarantees message ordering **only within a single partition**. Designing partition keys dictates whether a system experiences parallel scalability or serialization bottlenecks.

```
PARTITION ALLOCATION STRATEGY

Unsalted Entity Key:
Key: [customer_id: CUST-8831] ---> Murmur2 Hash ---> Always Partition 4
(Risk: Hot Partition if CUST-8831 is a high-volume enterprise customer)

Salted Entity Key (Bounded Shuffling):
Base Key: CUST-8831
Salt: (transaction_id.hash % 3)
Computed Key: CUST-8831_0, CUST-8831_1, CUST-8831_2
---> Distributes across partitions 1, 3, and 7 (Mitigates hot-spots, ordering guaranteed per salt-group)
```

### 4.1 Partition Hashing Evaluation Matrix

| Strategy | Ordering Scope | Hot Partition Risk | Rebalancing Blast Radius | Complexity |
| :--- | :--- | :--- | :--- | :--- |
| **Strict Single Partition** | Global FIFO (all entities) | Extreme (throughput bottlenecked at 1 CPU core) | None | Lowest |
| **Natural Primary Key (e.g., `order_id`)** | Per-Entity FIFO | Moderate (tied to customer behavior distribution) | Low | Standard |
| **Hierarchical Composite (e.g., `tenant_id#account_id`)** | Per-Sub-Account FIFO | Low | Medium | Standard |
| **Bounded Hash Salting (e.g., `account_id + [0-N]`)** | Salt-Bucket FIFO | Negligible (load-leveled) | High (requires consumer reconstruction) | High |

### 4.2 Murmur2 Partition Calculation Engine

Default Kafka Java/Go producers use the `Murmur2` hash function over message key bytes:

$$\text{Partition} = (\text{toPositive}(\text{MurmurHash2}(\text{keyBytes})) \pmod{\text{numPartitions}})$$

```go
package partitioning

import (
	"fmt"
	"math"
)

// Murmur2 matches Apache Kafka's org.apache.kafka.common.utils.Utils.toPositive(Utils.murmur2(data))
func Murmur2(data []byte) int32 {
	length := int32(len(data))
	const (
		seed int32 = -1757795777 // 0x9747b28c
		m    int32 = 0x5bd1e995
		r    int32 = 24
	)

	h := seed ^ length
	length4 := length >> 2

	for i := int32(0); i < length4; i++ {
		i4 := i << 2
		k := int32(data[i4+0])&0xff |
			(int32(data[i4+1])&0xff)<<8 |
			(int32(data[i4+2])&0xff)<<16 |
			(int32(data[i4+3])&0xff)<<24

		k *= m
		k ^= int32(uint32(k) >> r)
		k *= m

		h *= m
		h ^= k
	}

	extra := length & 3
	if extra == 3 {
		h ^= (int32(data[(length & ^3)+2]) & 0xff) << 16
	}
	if extra >= 2 {
		h ^= (int32(data[(length & ^3)+1]) & 0xff) << 8
	}
	if extra >= 1 {
		h ^= int32(data[length & ^3]) & 0xff
		h *= m
	}

	h ^= int32(uint32(h) >> 13)
	h *= m
	h ^= int32(uint32(h) >> 15)

	// Utils.toPositive(h) implementation
	return h & 0x7fffffff
}

type DeterministicPartitioner struct {
	numPartitions int32
}

func NewDeterministicPartitioner(numPartitions int32) (*DeterministicPartitioner, error) {
	if numPartitions <= 0 {
		return nil, fmt.Errorf("numPartitions must be > 0, provided: %d", numPartitions)
	}
	return &DeterministicPartitioner{numPartitions: numPartitions}, nil
}

// ComputePartition calculates identical destination partitions matching Kafka Java client
func (p *DeterministicPartitioner) ComputePartition(key []byte) int32 {
	if key == nil {
		return 0 // Matches typical sticky-partitioner fallback or fixed assignment
	}
	hash := Murmur2(key)
	return hash % p.numPartitions
}

// ComputeSaltedPartition handles high-frequency single entities via bounded sub-keys
func (p *DeterministicPartitioner) ComputeSaltedPartition(entityID string, secondaryDiscriminator string, saltBuckets int32) int32 {
	discriminatorHash := Murmur2([]byte(secondaryDiscriminator))
	assignedSalt := discriminatorHash % saltBuckets
	compositeKey := fmt.Sprintf("%s#%d", entityID, assignedSalt)
	
	return p.ComputePartition([]byte(compositeKey))
}
```

### 4.3 High-Throughput, Zero-Loss Kafka Producer Configuration

```properties
# Network & Infrastructure
bootstrap.servers=kafka-broker-1.production.internal:9092,kafka-broker-2.production.internal:9092,kafka-broker-3.production.internal:9092
client.id=order-transaction-producer-v1

# In-flight Deterministic Order & Zero Data Loss Guarantees
acks=all
enable.idempotence=true
max.in.flight.requests.per.connection=5
retries=2147483647
retry.backoff.ms=100
retry.backoff.max.ms=10000

# Batching Optimization & Throughput Maxima
compression.type=zstd
linger.ms=20
batch.size=65536
buffer.memory=67108864
max.block.ms=60000

# Serializer Declarations
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=org.apache.kafka.common.serialization.ByteArraySerializer

# Partitioning
partitioner.class=org.apache.kafka.clients.producer.internals.DefaultPartitioner
```

---

## 5. Capacity Planning and Topic Sizing Formulations

Calculate topic partition sizing during initial architecture reviews to avoid post-deployment partition increases—which alter Murmur2 partition assignments and break key ordering.

### Mathematical Formulation for Partition Count

$$N_{\text{partitions}} = \max\left( \left\lceil \frac{T_{\text{target}}}{P_{\text{producer\_max}}} \right\rceil, \left\lceil \frac{T_{\text{target}}}{C_{\text{consumer\_max}}} \right\rceil \right)$$

Where:
*   $T_{\text{target}}$: Total required system throughput in $\text{MB/sec}$ or $\text{Records/sec}$.
*   $P_{\text{producer\_max}}$: Single partition producer throughput ceiling (typically $10\text{--}25\text{ MB/sec}$ depending on network, batch size, and CPU).
*   $C_{\text{consumer\_max}}$: Single consumer thread consumption rate against downstream storage engines (typically $2\text{--}10\text{ MB/sec}$ if writing to databases, up to $50\text{ MB/sec}$ for memory-only projections).

#### Storage Footprint Equation per Topic:

$$S_{\text{disk}} = \left( T_{\text{in}} \times R_{\text{duration}} \right) \times \left( N_{\text{replicas}} \right) \times 1.25_{\text{overhead}}$$

*   $T_{\text{in}}$: Sustained ingestion rate (e.g., $15\text{ MB/sec}$).
*   $R_{\text{duration}}$: Retention period in seconds (e.g., $604,800\text{ s}$ for 7 days).
*   $N_{\text{replicas}}$: Replication Factor (typically 3 for production).
*   $1.25$: Added $25\%$ safety buffer for indexing, compactions, and segment file churn.

---

## 6. Architecture Review Checklist

Verify these 12 criteria before signing off on any production event-driven microservice deployment:

```
[ ] 1. PARTITION KEY IMMUTABILITY
    The key selected for routing (e.g., aggregate_id) is deterministic, immutable, and 
    contains no volatile state (e.g., status, mutated timestamps).

[ ] 2. CAPACITY PLANNING LOCK-IN
    Partition counts are calculated based on a 3-year projected scale. Topic partition count
    cannot be increased later without invalidating the deterministic Murmur2 mapping of historical events.

[ ] 3. IDEMPOTENT PROJECTION SAFEGUARDS
    All consumer read models execute inside an atomic transaction that records the 
    message sequence/offset alongside data mutations, preventing duplicated replay side-effects.

[ ] 4. PRODUCER ACKNOWLEDGEMENT PARITY
    All producers emitting transactional state changes configure `acks=all` alongside
    `enable.idempotence=true` and `max.in.flight.requests.per.connection <= 5`.

[ ] 5. SAGA TIME-TO-LIVE (TTL) & COMPENSATING ACTIONS
    Every orchestrator step implements an automated compensation strategy that accounts 
    for unreachable third-party endpoints and indefinite pending states via dead-letter routing.

[ ] 6. SCHEMA GOVERNANCE
    Schemas use strongly typed contracts (Avro/Protobuf) registered in a Schema Registry.
    Breaking changes enforce BACKWARD or FULL compatibility checking rules.

[ ] 7. DISTRIBUTED TRACE INJECTION
    Producers inject W3C TraceContext headers (`traceparent`, `tracestate`) into Kafka 
    message headers, and consumers propagate these headers through all processing spans.

[ ] 8. POISON PILL ISOLATION
    Consumers trap deserialization and schema-mismatch errors using a Dead Letter Topic (DLT)
    handler, preventing unparseable messages from stalling the consumer group.

[ ] 9. CONSUMER REBALANCE MINIMIZATION
    Consumer property `max.poll.interval.ms` provides adequate headroom over processing 
    times (configured to at least 3x the max batch processing latency) to prevent false consumer evictions.

[ ] 10. WRITE-AMPLIFICATION AUDIT
    The architectural choice between Event Notification and ECST is explicitly justified:
    high-volume events do not use Event Notification if it forces consumers to hammer upstream read APIs.

[ ] 11. TIME TRAVERSAL & SNAPSHOTTING
    Event Sourced aggregates exceeding 500 events per lifecycle implement a periodic snapshotting
    strategy to maintain aggregate reconstruction times under 50ms.

[ ] 12. READ-YOUR-OWN-WRITES COMPLIANCE
    APIs serving mutations return monotonic version tokens, allowing query consumers to 
    assert projection freshness using conditional polling or optimistic validation.
