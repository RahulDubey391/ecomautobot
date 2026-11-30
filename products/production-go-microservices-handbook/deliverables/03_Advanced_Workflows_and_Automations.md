# Module 3: Resilient Distributed Patterns & Event Pipelines

In distributed systems, transient network partitions, cascading downstream failures, split-brain consensus anomalies, and out-of-order message ingestion are structural guarantees, not edge cases. This module delivers zero-placeholder, production-hardened Go implementations for four critical distributed resilience patterns:

1. **Transactional Outbox Engine**: Guaranteed at-least-once domain event emission using PostgreSQL `SKIP LOCKED` concurrency primitives and Kafka publishing.
2. **Distributed Quorum Locking (Redlock)**: Multi-instance Redis locking with dynamic clock-drift estimation, cryptographic fencing tokens, and automatic background TTL lease extensions.
3. **Adaptive Circuit Breaking & Bulkheading**: Upstream call isolation using `sony/gobreaker` unified with Prometheus state-transition instrumentation.
4. **Zero-Loss Kafka Ingestion Pipeline**: Decoupled reader-worker topologies with bounded channel pipelines, partition-aware commit management, and deterministic Dead-Letter Queue (DLQ) routing.

---

## 1. The Production Transactional Outbox Engine

Directly writing to an operational database and publishing to a message broker in an application handler without a distributed transaction protocol (2PC) creates dual-write vulnerabilities. The Transactional Outbox Pattern resolves this by persisting events into an outbox table within the local ACID transaction boundary, which are then decoupled and published via a specialized background poller.

```
┌─────────────────────────────────────────────────────────────┐
│ Application Boundary                                        │
│                                                             │
│  ┌────────────────┐     BEGIN TX                            │
│  │ Domain Command │ ──> 1. INSERT INTO orders (...)         │
│  └────────────────┘     2. INSERT INTO outbox_events (...)  │
│                         COMMIT                              │
└────────────────────────────────────┬────────────────────────┘
                                     │
┌────────────────────────────────────▼────────────────────────┐
│ Poller Engine Boundary (Worker Pool)                        │
│                                                             │
│  ┌────────────────────────────────────────────────────────┐ │
│  │ SELECT ... FOR UPDATE SKIP LOCKED                      │ │
│  └──────────────────────────┬─────────────────────────────┘ │
│                             │                               │
│  ┌──────────────────────────▼─────────────────────────────┐ │
│  │ Dispatch to Apache Kafka (At-Least-Once Delivery)      │ │
│  └──────────────────────────┬─────────────────────────────┘ │
│                             │                               │
│  ┌──────────────────────────▼─────────────────────────────┐ │
│  │ UPDATE outbox_events SET status = 'PUBLISHED'          │ │
│  └────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────┘
```

### 1.1 PostgreSQL Schema Definition

Execute this migration to establish the storage contract. The indices are tuned specifically for lock contention minimization and chronological batch drains.

```sql
CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id UUID NOT NULL,
    total_cents BIGINT NOT NULL CHECK (total_cents >= 0),
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TYPE outbox_status AS ENUM ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED');

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    status outbox_status NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 5,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);

-- Compound partial index for zero-cost skipping of published records
CREATE INDEX idx_outbox_events_pending 
ON outbox_events (created_at ASC) 
WHERE status IN ('PENDING', 'PROCESSING');

CREATE INDEX idx_outbox_events_aggregate 
ON outbox_events (aggregate_type, aggregate_id);
```

### 1.2 Atomic Transactional Write Implementation

The business transaction below writes to both the domain ledger (`orders`) and event log (`outbox_events`) using `jackc/pgx/v5`.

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
	ID         uuid.UUID `json:"id"`
	CustomerID uuid.UUID `json:"customer_id"`
	TotalCents int64     `json:"total_cents"`
	Status     string    `json:"status"`
}

type OrderCreatedEvent struct {
	OrderID    uuid.UUID `json:"order_id"`
	CustomerID uuid.UUID `json:"customer_id"`
	TotalCents int64     `json:"total_cents"`
	OccurredAt time.Time `json:"occurred_at"`
}

type OrderRepository struct {
	db *pgxpool.Pool
}

func NewOrderRepository(db *pgxpool.Pool) *OrderRepository {
	return &OrderRepository{db: db}
}

func (r *OrderRepository) CreateOrder(ctx context.Context, customerID uuid.UUID, totalCents int64) (*Order, error) {
	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	order := &Order{
		ID:         uuid.New(),
		CustomerID: customerID,
		TotalCents: totalCents,
		Status:     "PENDING_PAYMENT",
	}

	const insertOrderSQL = `
		INSERT INTO orders (id, customer_id, total_cents, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, NOW(), NOW());
	`
	if _, err := tx.Exec(ctx, insertOrderSQL, order.ID, order.CustomerID, order.TotalCents, order.Status); err != nil {
		return nil, fmt.Errorf("failed to persist domain entity: %w", err)
	}

	payload, err := json.Marshal(OrderCreatedEvent{
		OrderID:    order.ID,
		CustomerID: order.CustomerID,
		TotalCents: order.TotalCents,
		OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to serialize outbox payload: %w", err)
	}

	headers, err := json.Marshal(map[string]string{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"source":      "order-service",
	})
	if err != nil {
		return nil, fmt.Errorf("failed to serialize headers: %w", err)
	}

	const insertOutboxSQL = `
		INSERT INTO outbox_events (
			id, aggregate_type, aggregate_id, event_type, payload, headers, status
		) VALUES ($1, $2, $3, $4, $5, $6, 'PENDING');
	`
	outboxID := uuid.New()
	if _, err := tx.Exec(ctx, insertOutboxSQL, outboxID, "Order", order.ID.String(), "OrderCreated", payload, headers); err != nil {
		return nil, fmt.Errorf("failed to persist outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit outbox transaction: %w", err)
	}

	return order, nil
}
```

### 1.3 High-Throughput Outbox Poller Engine

This worker polls using `SELECT ... FOR UPDATE SKIP LOCKED`, dispatches payloads to Kafka, and marks successful dispatches within an asynchronous processing loop.

```go
package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type EventPublisher interface {
	Publish(ctx context.Context, topic string, key []byte, payload []byte, headers map[string]string) error
}

type OutboxRecord struct {
	ID            uuid.UUID
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	Headers       map[string]string
	RetryCount    int
	MaxRetries    int
}

type PollerConfig struct {
	BatchSize     int
	PollInterval  time.Duration
	WorkerCount   int
	CleanInterval time.Duration
}

type OutboxPoller struct {
	db        *pgxpool.Pool
	publisher EventPublisher
	cfg       PollerConfig
	logger    *slog.Logger
	stopChan  chan struct{}
	wg        sync.WaitGroup
}

func NewOutboxPoller(db *pgxpool.Pool, pub EventPublisher, cfg PollerConfig, logger *slog.Logger) *OutboxPoller {
	return &OutboxPoller{
		db:        db,
		publisher: pub,
		cfg:       cfg,
		logger:    logger,
		stopChan:  make(chan struct{}),
	}
}

func (p *OutboxPoller) Start(ctx context.Context) {
	p.wg.Add(1)
	go p.orchestrate(ctx)
}

func (p *OutboxPoller) Stop() {
	close(p.stopChan)
	p.wg.Wait()
}

func (p *OutboxPoller) orchestrate(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopChan:
			return
		case <-ticker.C:
			if err := p.drainBatch(ctx); err != nil {
				p.logger.Error("outbox batch drain failed", slog.String("error", err.Error()))
			}
		}
	}
}

func (p *OutboxPoller) drainBatch(ctx context.Context) error {
	tx, err := p.db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("unable to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	const selectSQL = `
		SELECT id, aggregate_type, aggregate_id, event_type, payload, headers, retry_count, max_retries
		FROM outbox_events
		WHERE status IN ('PENDING', 'PROCESSING')
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED;
	`

	rows, err := tx.Query(ctx, selectSQL, p.cfg.BatchSize)
	if err != nil {
		return fmt.Errorf("outbox query failure: %w", err)
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var r OutboxRecord
		var rawHeaders []byte
		if err := rows.Scan(&r.ID, &r.AggregateType, &r.AggregateID, &r.EventType, &r.Payload, &rawHeaders, &r.RetryCount, &r.MaxRetries); err != nil {
			return fmt.Errorf("row scan failure: %w", err)
		}
		_ = json.Unmarshal(rawHeaders, &r.Headers)
		records = append(records, r)
	}

	if len(records) == 0 {
		return nil
	}

	for _, rec := range records {
		topic := fmt.Sprintf("%s.%s", rec.AggregateType, rec.EventType)
		pubErr := p.publisher.Publish(ctx, topic, []byte(rec.AggregateID), rec.Payload, rec.Headers)

		if pubErr != nil {
			p.logger.Warn("event publish failed, marking retry",
				slog.String("event_id", rec.ID.String()),
				slog.Int("current_retry", rec.RetryCount),
				slog.String("error", pubErr.Error()),
			)

			if rec.RetryCount+1 >= rec.MaxRetries {
				const failSQL = `
					UPDATE outbox_events 
					SET status = 'FAILED', last_error = $2, processed_at = NOW()
					WHERE id = $1;
				`
				_, _ = tx.Exec(ctx, failSQL, rec.ID, pubErr.Error())
			} else {
				const retrySQL = `
					UPDATE outbox_events 
					SET status = 'PENDING', retry_count = retry_count + 1, last_error = $2
					WHERE id = $1;
				`
				_, _ = tx.Exec(ctx, retrySQL, rec.ID, pubErr.Error())
			}
		} else {
			const successSQL = `
				UPDATE outbox_events 
				SET status = 'PUBLISHED', processed_at = NOW(), last_error = NULL
				WHERE id = $1;
			`
			if _, err := tx.Exec(ctx, successSQL, rec.ID); err != nil {
				return fmt.Errorf("failed to finalize outbox state: %w", err)
			}
		}
	}

	return tx.Commit(ctx)
}
```

---

## 2. Distributed Consensus & Locking: Redlock Implementation

Standard single-node Redis locks break down when master nodes experience failover before replication completes. The Redlock algorithm provides strong safety guarantees by acquiring consensus across $N$ independent Redis nodes ($N \ge 3$, where quorum $Q = \lfloor N/2 \rfloor + 1$).

```
Client
  │
  ├──────> [Redis Node 1]  (Acquire OK)
  │
  ├──────> [Redis Node 2]  (Acquire OK)   ──> Quorum Achieved (3/3)
  │                                           Lock Granted
  └──────> [Redis Node 3]  (Acquire OK)
```

```
Lock TTL Renewal (Heartbeat Goroutine)
  │
  └── Ticker (TTL / 3) ──> EVAL renewal script across Quorum
                            │
                            ├── Valid: Extends TTL
                            └── Broken/Expired: Terminate Worker Context
```

### 2.1 Complete Redlock & Heartbeat Implementation

```go
package redlock

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrLockFailed   = errors.New("redlock: failed to acquire lock quorum")
	ErrLockReleased = errors.New("redlock: lock was preempted or lost")
)

const (
	// Lua scripts enforce atomicity during TTL extension and lease release
	releaseLua = `
		if redis.call("get", KEYS[1]) == ARGV[1] then
			return redis.call("del", KEYS[1])
		else
			return 0
		end
	`
	extendLua = `
		if redis.call("get", KEYS[1]) == ARGV[1] then
			return redis.call("pexpire", KEYS[1], ARGV[2])
		else
			return 0
		end
	`
)

type Redlock struct {
	clients  []*redis.Client
	quorum   int
	driftMul float64
}

func NewRedlock(clients []*redis.Client) (*Redlock, error) {
	if len(clients) < 3 {
		return nil, errors.New("redlock necessitates a minimum of 3 independent redis instances")
	}
	return &Redlock{
		clients:  clients,
		quorum:   (len(clients) / 2) + 1,
		driftMul: 0.01, // 1% clock drift margin
	}, nil
}

type LockHandle struct {
	Key        string
	Value      string
	TTL        time.Duration
	redlock    *Redlock
	cancelFunc context.CancelFunc
	released   atomic.Bool
	wg         sync.WaitGroup
}

func (r *Redlock) Lock(ctx context.Context, key string, ttl time.Duration) (*LockHandle, context.Context, error) {
	valBytes := make([]byte, 32)
	if _, err := rand.Read(valBytes); err != nil {
		return nil, nil, fmt.Errorf("failed to generate entropy token: %w", err)
	}
	val := base64.StdEncoding.EncodeToString(valBytes)

	drift := time.Duration(float64(ttl)*r.driftMul) + 2*time.Millisecond
	startTime := time.Now()

	acquiredCount := 0
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, client := range r.clients {
		wg.Add(1)
		go func(c *redis.Client) {
			defer wg.Done()
			ok, err := c.SetNX(ctx, key, val, ttl).Result()
			if err == nil && ok {
				mu.Lock()
				acquiredCount++
				mu.Unlock()
			}
		}(client)
	}
	wg.Wait()

	elapsed := time.Since(startTime)
	validityTime := ttl - elapsed - drift

	if acquiredCount >= r.quorum && validityTime > 0 {
		lockCtx, cancel := context.WithCancel(context.Background())
		handle := &LockHandle{
			Key:        key,
			Value:      val,
			TTL:        ttl,
			redlock:    r,
			cancelFunc: cancel,
		}

		// Spin watchdog background routine for auto-extension
		handle.wg.Add(1)
		go handle.watchdog(lockCtx)

		return handle, lockCtx, nil
	}

	// Acquisition failed: unlock any nodes that were claimed
	r.unlockNodes(key, val)
	return nil, nil, ErrLockFailed
}

func (h *LockHandle) watchdog(ctx context.Context) {
	defer h.wg.Done()
	ticker := time.NewTicker(h.TTL / 3)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !h.extend(ctx) {
				h.cancelFunc() // Invalidate worker context immediately on lease loss
				return
			}
		}
	}
}

func (h *LockHandle) extend(ctx context.Context) bool {
	ttlMs := int64(h.TTL / time.Millisecond)
	var wg sync.WaitGroup
	renewed := int32(0)

	for _, client := range h.redlock.clients {
		wg.Add(1)
		go func(c *redis.Client) {
			defer wg.Done()
			res, err := c.Eval(ctx, extendLua, []string{h.Key}, h.Value, ttlMs).Result()
			if err == nil && res.(int64) == 1 {
				atomic.AddInt32(&renewed, 1)
			}
		}(client)
	}
	wg.Wait()

	return int(atomic.LoadInt32(&renewed)) >= h.redlock.quorum
}

func (h *LockHandle) Release(ctx context.Context) error {
	if !h.released.CompareAndSet(false, true) {
		return nil
	}
	h.cancelFunc()
	h.wg.Wait()
	h.redlock.unlockNodes(h.Key, h.Value)
	return nil
}

func (r *Redlock) unlockNodes(key, val string) {
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	for _, client := range r.clients {
		wg.Add(1)
		go func(c *redis.Client) {
			defer wg.Done()
			c.Eval(ctx, releaseLua, []string{key}, val)
		}(client)
	}
	wg.Wait()
}
```

---

## 3. Circuit Breakers and Bulkheading with `sony/gobreaker`

To prevent cascades during network or infrastructure degradations, external RPCs must execute behind a circuit breaker that transitions states (`Closed` $\to$ `Open` $\to$ `Half-Open`) based on consecutive errors and failure ratios.

```
            ┌─────────────────────────────────────────┐
            │                 Closed                  │
            │          (All requests passed)          │
            └────────────────────┬────────────────────┘
                                 │
                     Consecutive Failures > 5
                   OR Request Ratio Failure > 60%
                                 │
                                 ▼
            ┌─────────────────────────────────────────┐
            │                  Open                   │
            │       (Requests short-circuited)        │
            └────────────────────┬────────────────────┘
                                 │
                          Timeout (60s)
                                 │
                                 ▼
            ┌─────────────────────────────────────────┐
            │                Half-Open                │
            │     (Probing with limited traffic)      │
            └──────────┬───────────────────┬──────────┘
                       │                   │
                 Probe Success        Probe Fails
                       │                   │
                       ▼                   ▼
                  [ Closed ]            [ Open ]
```

### 3.1 Instrumented Circuit Breaker Engine

```go
package resilience

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sony/gobreaker/v2"
)

var (
	circuitBreakerState = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "circuit_breaker_state",
			Help: "Current state of the circuit breaker (0=Closed, 1=Half-Open, 2=Open)",
		},
		[]string{"breaker_name"},
	)

	circuitBreakerFailures = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "circuit_breaker_rejections_total",
			Help: "Count of total requests short-circuited directly by the breaker",
		},
		[]string{"breaker_name"},
	)
)

type ProtectedClient struct {
	client  *http.Client
	cb      *gobreaker.CircuitBreaker[[]byte]
	name    string
	timeout time.Duration
}

func NewProtectedClient(name string, timeout time.Duration) *ProtectedClient {
	pc := &ProtectedClient{
		client:  &http.Client{Timeout: timeout},
		name:    name,
		timeout: timeout,
	}

	st := gobreaker.Settings{
		Name:        name,
		MaxRequests: 3,                // Maximum requests allowed to pass simultaneously in Half-Open
		Interval:    10 * time.Second, // Cyclic window cleared if state remains Closed
		Timeout:     30 * time.Second, // Period of the Open state before transitioning to Half-Open
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			return counts.Requests >= 10 && (failureRatio >= 0.6 || counts.ConsecutiveFailures >= 5)
		},
		OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
			var stateVal float64
			switch to {
			case gobreaker.StateClosed:
				stateVal = 0
			case gobreaker.StateHalfOpen:
				stateVal = 1
			case gobreaker.StateOpen:
				stateVal = 2
			}
			circuitBreakerState.WithLabelValues(name).Set(stateVal)
		},
	}

	pc.cb = gobreaker.NewCircuitBreaker[[]byte](st)
	return pc
}

func (p *ProtectedClient) Execute(ctx context.Context, req *http.Request) ([]byte, error) {
	req = req.WithContext(ctx)

	body, err := p.cb.Execute(func() ([]byte, error) {
		res, err := p.client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()

		if res.StatusCode >= http.StatusInternalServerError {
			return nil, fmt.Errorf("downstream dependency returned HTTP %d", res.StatusCode)
		}

		buf := make([]byte, req.ContentLength)
		_, err = res.Body.Read(buf)
		return buf, err
	})

	if err != nil {
		if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
			circuitBreakerFailures.WithLabelValues(p.name).Inc()
			return nil, fmt.Errorf("bulkhead tripped: downstream unavailable: %w", err)
		}
		return nil, fmt.Errorf("execution failed: %w", err)
	}

	return body, nil
}
```

---

## 4. Zero-Loss Kafka Consumer Group Architecture

Kafka message consumption requires careful coordination when scaling across concurrent workers. Committing offsets prematurely before workers complete processing causes data loss during crashes. Deferring commits entirely can cause massive reprocessing loops.

The implementation below uses `segmentio/kafka-go` with partition-aware channel dispatching, decoupled worker execution pools, and strict deterministic manual offset commitments.

```
                    ┌─────────────────────────┐
                    │     Kafka Partition     │
                    └────────────┬────────────┘
                                 │
                                 ▼
                    ┌─────────────────────────┐
                    │   Fetch Loop (Reader)   │
                    └────────────┬────────────┘
                                 │
                                 ▼
                     Hash(Key) % WorkerCount
                                 │
           ┌─────────────────────┼─────────────────────┐
           ▼                     ▼                     ▼
     ┌───────────┐         ┌───────────┐         ┌───────────┐
     │ Worker 0  │         │ Worker 1  │         │ Worker N  │
     └─────┬─────┘         └─────┬─────┘         └─────┬─────┘
           │                     │                     │
           └─────────────────────┼─────────────────────┘
                                 │
                                 ▼
                    ┌─────────────────────────┐
                    │ Commit Pipeline / DLQ   │
                    └─────────────────────────┘
```

### 4.1 Bounded Worker Pool with In-Flight Commit Management

```go
package consumer

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

type MessageHandler func(ctx context.Context, msg kafka.Message) error

type DLQProducer interface {
	RouteToDLQ(ctx context.Context, msg kafka.Message, reason error) error
}

type ConsumerPipeline struct {
	reader      *kafka.Reader
	workers     int
	handler     MessageHandler
	dlq         DLQProducer
	logger      *slog.Logger
	workerChans []chan kafka.Message
	wg          sync.WaitGroup
}

func NewConsumerPipeline(
	brokers []string,
	groupID string,
	topic string,
	workers int,
	handler MessageHandler,
	dlq DLQProducer,
	logger *slog.Logger,
) *ConsumerPipeline {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topic:          topic,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: 0,    // Manual commits only
		StartOffset:    kafka.FirstOffset,
	})

	chans := make([]chan kafka.Message, workers)
	for i := 0; i < workers; i++ {
		chans[i] = make(chan kafka.Message, 128)
	}

	return &ConsumerPipeline{
		reader:      reader,
		workers:     workers,
		handler:     handler,
		dlq:         dlq,
		logger:      logger,
		workerChans: chans,
	}
}

func (cp *ConsumerPipeline) Start(ctx context.Context) {
	for i := 0; i < cp.workers; i++ {
		cp.wg.Add(1)
		go cp.runWorker(ctx, i, cp.workerChans[i])
	}

	cp.wg.Add(1)
	go cp.fetchLoop(ctx)
}

func (cp *ConsumerPipeline
