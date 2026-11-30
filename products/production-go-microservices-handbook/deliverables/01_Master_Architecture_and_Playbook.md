# Module 1: Hexagonal Go Architecture & Concurrency Mental Models

Production systems fail in production not because Go lacks speed, but because teams treat Go like Java or Python with types. Without strict architectural boundaries, Go codebases devolve into circular dependency deadlocks, untraceable goroutine leaks, and nondeterministic shutdown panics. 

This module provides the structural blueprint, dependency wiring, context propagation mechanics, and graceful degradation pipelines required to run high-throughput services under sustained operational load.

---

## 1. Enterprise Hexagonal Architecture Layout

This directory layout enforces strict separation between domain logic (ports, entities) and infrastructure logic (adapters). It adheres strictly to modern Go workspace layouts while barring framework coupling within the core domain.

```text
.
├── cmd/
│   └── microservice/
│       └── main.go                 # Process entry point: wires dependencies via Fx & executes root
├── internal/
│   ├── core/
│   │   ├── domain/                 # Pure domain models, value objects, domain errors (ZERO external deps)
│   │   │   ├── order.go
│   │   │   └── errors.go
│   │   ├── ports/                  # Interface contracts defining inbound/outbound boundaries
│   │   │   ├── inbound.go          # Use cases / Application services driving the application
│   │   │   └── outbound.go         # Secondary interfaces (DB, Cache, Broker, External APIs)
│   │   └── services/               # Core business logic implementing inbound ports
│   │       ├── order_service.go
│   │       └── order_service_test.go
│   └── adapters/
│       ├── inbound/                # Driving adapters (HTTP, gRPC, Event Consumers)
│       │   ├── grpc/
│       │   │   ├── handler.go
│       │   │   └── mapper.go
│       │   └── rest/
│       │       ├── handler.go
│       │       └── middleware.go
│       └── outbound/               # Driven adapters (Postgres, Redis, Kafka)
│           ├── postgres/
│           │   ├── order_repository.go
│           │   └── migrations/
│           ├── redis/
│           │   └── cache_client.go
│           └── kafka/
│               └── order_producer.go
├── pkg/                            # Truly shared, generic primitives across services
│   ├── observability/
│   │   ├── logging.go
│   │   └── tracing.go
│   └── shutdown/
│       └── coordinator.go
├── go.mod
├── go.sum
└── Makefile
```

### Architectural Boundaries & Import Control Rules

To prevent architecture erosion, the dependency flow points strictly **inward**. Outer layers depend on inner layers; inner layers never depend on outer layers.

| Layer | Path | Permitted Imports | Strictly Prohibited Imports |
| :--- | :--- | :--- | :--- |
| **Domain** | `internal/core/domain` | Standard library only (`time`, `errors`, `math`) | Any `internal/*`, external third-party libraries |
| **Ports** | `internal/core/ports` | `internal/core/domain`, `context` | Concrete adapters, external frameworks, database drivers |
| **Services** | `internal/core/services`| `internal/core/domain`, `internal/core/ports` | `internal/adapters/*`, SQL drivers, HTTP packages |
| **Adapters** | `internal/adapters/*` | `internal/core/ports`, `internal/core/domain`, Third-party | Other peer adapters directly (e.g., REST cannot call Postgres directly) |
| **Composition** | `cmd/*` | Everything required to instantiate and wire graph | Domain business logic (must remain purely compositional) |

Enforce this mechanically via `import-boss` or custom linting in your CI/CD pipeline using a configuration like `.depguard.yaml`:

```yaml
# .depguard.yaml - Enforces Hexagonal Layering
version: 2
rules:
  core_domain_isolation:
    listMode: denylist
    files:
      - "**/internal/core/domain/**"
    deny:
      - pkg: "!*"
        desc: "Domain layer must only use Go standard library."
  core_ports_isolation:
    listMode: denylist
    files:
      - "**/internal/core/ports/**"
    deny:
      - pkg: "**/internal/adapters/**"
        desc: "Ports cannot reference concrete adapters."
  core_services_isolation:
    listMode: denylist
    files:
      - "**/internal/core/services/**"
    deny:
      - pkg: "**/internal/adapters/**"
        desc: "Core services must depend solely on interfaces defined in ports."
```

---

## 2. Deterministic Dependency Injection with Uber Fx

Global singletons introduce race conditions, state leakages during unit/integration tests, and non-deterministic initialization order. We utilize `go.uber.org/fx` to wire the dependency graph explicitly while ensuring clean lifecycle management.

### Full Dependency Graph Wire Setup

#### `internal/core/ports/outbound.go`
```go
package ports

import (
	"context"
	"time"
)

type Order struct {
	ID        string
	Amount    int64
	Status    string
	CreatedAt time.Time
}

type OrderRepository interface {
	Save(ctx context.Context, order Order) error
	FindByID(ctx context.Context, id string) (Order, error)
}
```

#### `internal/core/ports/inbound.go`
```go
package ports

import "context"

type CreateOrderCommand struct {
	ID     string
	Amount int64
}

type OrderUseCase interface {
	CreateOrder(ctx context.Context, cmd CreateOrderCommand) error
}
```

#### `internal/core/services/order_service.go`
```go
package services

import (
	"context"
	"fmt"
	"time"

	"github.com/example/microservice/internal/core/domain"
	"github.com/example/microservice/internal/core/ports"
)

type OrderService struct {
	repo ports.OrderRepository
}

func NewOrderService(repo ports.OrderRepository) ports.OrderUseCase {
	return &OrderService{repo: repo}
}

func (s *OrderService) CreateOrder(ctx context.Context, cmd ports.CreateOrderCommand) error {
	if cmd.Amount <= 0 {
		return fmt.Errorf("invalid order amount: %w", domain.ErrValidationFailed)
	}

	order := ports.Order{
		ID:        cmd.ID,
		Amount:    cmd.Amount,
		Status:    "PENDING",
		CreatedAt: time.Now().UTC(),
	}

	if err := s.repo.Save(ctx, order); err != nil {
		return fmt.Errorf("failed to persist order: %w", err)
	}
	return nil
}
```

#### `internal/adapters/outbound/postgres/order_repository.go`
```go
package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/example/microservice/internal/core/ports"
)

type PostgresOrderRepository struct {
	db *sql.DB
}

func NewPostgresOrderRepository(db *sql.DB) ports.OrderRepository {
	return &PostgresOrderRepository{db: db}
}

func (r *PostgresOrderRepository) Save(ctx context.Context, o ports.Order) error {
	const query = `INSERT INTO orders (id, amount, status, created_at) VALUES ($1, $2, $3, $4)`
	_, err := r.db.ExecContext(ctx, query, o.ID, o.Amount, o.Status, o.CreatedAt)
	if err != nil {
		return fmt.Errorf("db insert failed: %w", err)
	}
	return nil
}

func (r *PostgresOrderRepository) FindByID(ctx context.Context, id string) (ports.Order, error) {
	const query = `SELECT id, amount, status, created_at FROM orders WHERE id = $1`
	row := r.db.QueryRowContext(ctx, query, id)

	var o ports.Order
	if err := row.Scan(&o.ID, &o.Amount, &o.Status, &o.CreatedAt); err != nil {
		return ports.Order{}, fmt.Errorf("db scan failed: %w", err)
	}
	return o, nil
}
```

#### `cmd/microservice/main.go`
```go
package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/example/microservice/internal/adapters/outbound/postgres"
	"github.com/example/microservice/internal/core/ports"
	"github.com/example/microservice/internal/core/services"
	"github.com/example/microservice/pkg/observability"
	"go.uber.org/fx"
)

func NewDatabase() (*sql.DB, error) {
	// Simulated DB connection pool setup
	db, err := sql.Open("postgres", "postgres://user:pass@localhost:5432/orders?sslmode=disable")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(50)
	db.SetMaxIdleConns(25)
	db.SetConnMaxLifetime(15 * time.Minute)
	return db, nil
}

func RegisterHTTPServer(
	lifecycle fx.Lifecycle,
	logger *slog.Logger,
	useCase ports.OrderUseCase,
) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"UP"}`))
	})

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	lifecycle.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			ln, err := net.Listen("tcp", server.Addr)
			if err != nil {
				return err
			}
			logger.Info("HTTP transport listening", slog.String("addr", server.Addr))
			go func() {
				if err := server.Serve(ln); err != nil && err != http.ErrServerClosed {
					logger.Error("HTTP server failure", slog.String("error", err.Error()))
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			logger.Info("Draining HTTP transport listeners")
			return server.Shutdown(ctx)
		},
	})

	return server
}

func main() {
	app := fx.New(
		fx.Provide(
			observability.NewProductionLogger,
			NewDatabase,
			postgres.NewPostgresOrderRepository,
			services.NewOrderService,
		),
		fx.Invoke(RegisterHTTPServer),
	)

	app.Run()
}
```

---

## 3. High-Performance Context-Aware Structured Logging with `log/slog`

A logging layer in a distributed system must:
1. Extract correlation context (`trace_id`, `span_id`) automatically without pollution.
2. Prevent dynamic allocations on hot logging paths.
3. Support runtime log level adjustments without restarting the binary.

### Context Handler Implementation

```go
package observability

import (
	"context"
	"log/slog"
	"os"
)

type contextKey string

const (
	TraceIDKey contextKey = "trace_id"
	SpanIDKey  contextKey = "span_id"
)

type ContextHandler struct {
	slog.Handler
}

func (h *ContextHandler) Handle(ctx context.Context, record slog.Record) error {
	if traceID, ok := ctx.Value(TraceIDKey).(string); ok {
		record.AddAttrs(slog.String("trace_id", traceID))
	}
	if spanID, ok := ctx.Value(SpanIDKey).(string); ok {
		record.AddAttrs(slog.String("span_id", spanID))
	}
	return h.Handler.Handle(ctx, record)
}

func (h *ContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &ContextHandler{Handler: h.Handler.WithAttrs(attrs)}
}

func (h *ContextHandler) WithGroup(name string) slog.Handler {
	return &ContextHandler{Handler: h.Handler.WithGroup(name)}
}

// LogLevelController allows atomic dynamic level modifications
type LogLevelController struct {
	LevelVar *slog.LevelVar
}

func NewProductionLogger() (*slog.Logger, *LogLevelController) {
	levelVar := &slog.LevelVar{}
	levelVar.Set(slog.LevelInfo) // Default level

	baseHandler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level:       levelVar,
		AddSource:   true,
		ReplaceAttr: sanitizeSensitiveKeys,
	})

	customHandler := &ContextHandler{Handler: baseHandler}
	logger := slog.New(customHandler)
	slog.SetDefault(logger)

	return logger, &LogLevelController{LevelVar: levelVar}
}

func sanitizeSensitiveKeys(groups []string, a slog.Attr) slog.Attr {
	switch a.Key {
	case "password", "token", "authorization", "secret":
		return slog.String(a.Key, "REDACTED")
	default:
		return a
	}
}
```

### Allocation Rules for `slog`

```go
// BAD: Allocates a new interface{} slice on heap, causes string formatting overhead
logger.Info(fmt.Sprintf("Processing order %s for customer %s", orderID, customerID))

// GOOD: Zero-allocation key-value pair binding using concrete attributes
logger.LogAttrs(ctx, slog.LevelInfo, "Order processed successfully",
    slog.String("order_id", orderID),
    slog.Int64("duration_ms", duration),
    slog.Group("metrics",
        slog.Int("retries", retries),
        slog.Float64("backoff_factor", 1.5),
    ),
)
```

---

## 4. Context Propagation & Deep Cancellation Trees

Context carries deadlines, cancellation signals, and request-scoped values across API boundaries and goroutine trees. Mismanagement yields **leaked goroutines** (infinite memory consumption) and **split-brain executions** (a worker continues writing data even after a client disconnected).

```
                      [Root Context] (Client Request)
                             |
         +-------------------+-------------------+
         | (WithTimeout 2s)                      | (WithCancel)
    [DB Query]                            [Worker Pipeline]
         |                                       |
    [SQL Exec]                     +-------------+-------------+
                                   |                           |
                            [Task Processor]            [Task Processor]
                             (Inherits ctx)              (Inherits ctx)
```

### The Iron Rules of Context Handling

1. **Context Flow is Explicit:** `ctx` MUST be the first parameter in every function interacting with I/O or background scheduling (`func DoWork(ctx context.Context, ...)`). Never pack it inside a `struct`.
2. **Context Lifetimes Flow Downward:** Never pass a context to a background process that outlives the caller unless you explicitly detach using `context.WithoutCancel(ctx)`.
3. **Always Consume the Signal:** A goroutine executing I/O or polling on a channel must actively listen to `ctx.Done()`.

### Failure Mode: Forgotten Defer Cancel

```go
// BUG: Leaks memory until timeout expires, even if the work finished in 1ms.
func LeakyCall(parent context.Context) error {
    ctx, cancel := context.WithTimeout(parent, 30*time.Second)
    // missing: defer cancel()
    return executeExternalCall(ctx)
}

// CORRECT: Ensures resources bound to timer/cancel are swept off runtime heap immediately.
func SafeCall(parent context.Context) error {
    ctx, cancel := context.WithTimeout(parent, 30*time.Second)
    defer cancel()
    return executeExternalCall(ctx)
}
```

### Production Propagation & Detachment Pattern

```go
package worker

import (
	"context"
	"fmt"
	"time"
)

// ProcessWithDetachedAudit runs a fast path bound to client cancellation,
// while delegating an async audit operation that must finish reliably.
func ProcessWithDetachedAudit(ctx context.Context, id string) error {
	// 1. Client operation context bounded by 2-second SLA
	opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	if err := performTransactionalWork(opCtx, id); err != nil {
		return fmt.Errorf("transaction failed: %w", err)
	}

	// 2. Detach audit trail from the incoming request lifecycle.
	// Go 1.21+ context.WithoutCancel preserves tracing/baggage keys
	// but strips the deadline and cancellation tree of the parent.
	auditCtx := context.WithoutCancel(ctx)
	
	go func() {
		// Provide an explicit strict timeout for the background asynchronous audit operation
		bgCtx, bgCancel := context.WithTimeout(auditCtx, 5*time.Second)
		defer bgCancel()

		if err := writeAuditLog(bgCtx, id); err != nil {
			// Audits cannot return errors up the stack; handle structurally
			println("Audit logging failed:", err.Error())
		}
	}()

	return nil
}

func performTransactionalWork(ctx context.Context, id string) error {
	select {
	case <-time.After(50 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeAuditLog(ctx context.Context, id string) error {
	select {
	case <-time.After(100 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
```

---

## 5. Deterministic Graceful Shutdown Pipeline

A production microservice cannot simply cut off TCP sockets or call `os.Exit(0)`. In-flight requests must finish, active database transactions must complete, and event streaming offsets must be committed.

### Multi-Stage Graceful Shutdown Flow

```
Signal (SIGINT/SIGTERM)
      │
      ▼
┌──────────────────────────────────────────────┐
│ Phase 1: Stop Traffic Ingress                │
│ -> Readiness probes return 503               │
│ -> Drain load balancer connections (Wait 5s) │
└──────────────────────┬───────────────────────┘
                       ▼
┌──────────────────────────────────────────────┐
│ Phase 2: In-Flight Request Execution         │
│ -> Stop accepting new HTTP/gRPC requests     │
│ -> Drain ongoing HTTP/gRPC handlers          │
└──────────────────────┬───────────────────────┘
                       ▼
┌──────────────────────────────────────────────┐
│ Phase 3: Drain Background Workers & Queues   │
│ -> Close channel consumers                   │
│ -> Wait for worker pool goroutines to exit   │
└──────────────────────┬───────────────────────┘
                       ▼
┌──────────────────────────────────────────────┐
│ Phase 4: Close Stateful Connections          │
│ -> Commit/Flush write buffers                │
│ -> Close Redis, Kafka, and Postgres conns    │
└──────────────────────┬───────────────────────┘
                       ▼
┌──────────────────────────────────────────────┐
│ Phase 5: Hard Timeout Protection             │
│ -> Force kill if shutdown exceeds limits     │
└──────────────────────────────────────────────┘
```

### Complete Shutdown Coordinator

```go
package shutdown

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type Phase string

const (
	PhaseTrafficIngress Phase = "StopTrafficIngress"
	PhaseInFlightDrain  Phase = "DrainInFlight"
	PhaseWorkerDrain    Phase = "DrainWorkers"
	PhaseStatefulClose  Phase = "CloseStatefulConnections"
)

type Task struct {
	Name string
	Fn   func(ctx context.Context) error
}

type Coordinator struct {
	logger  *slog.Logger
	timeout time.Duration
	stages  map[Phase][]Task
	mu      sync.Mutex
}

func NewCoordinator(logger *slog.Logger, globalTimeout time.Duration) *Coordinator {
	return &Coordinator{
		logger:  logger,
		timeout: globalTimeout,
		stages: map[Phase][]Task{
			PhaseTrafficIngress: {},
			PhaseInFlightDrain:  {},
			PhaseWorkerDrain:    {},
			PhaseStatefulClose:  {},
		},
	}
}

func (c *Coordinator) Register(phase Phase, name string, fn func(ctx context.Context) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stages[phase] = append(c.stages[phase], Task{Name: name, Fn: fn})
}

func (c *Coordinator) ListenForSignals() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM, syscall.SIGQUIT)

	sig := <-sigChan
	c.logger.Warn("Termination signal intercepted. Initiating deterministic shutdown.", slog.String("signal", sig.String()))

	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	if err := c.executePipeline(ctx); err != nil {
		c.logger.Error("Graceful shutdown failed; forcing process abort", slog.String("error", err.Error()))
		os.Exit(1)
	}

	c.logger.Info("Graceful termination completed successfully. Clean exit.")
	os.Exit(0)
}

func (c *Coordinator) executePipeline(ctx context.Context) error {
	orderedPhases := []Phase{
		PhaseTrafficIngress,
		PhaseInFlightDrain,
		PhaseWorkerDrain,
		PhaseStatefulClose,
	}

	for _, phase := range orderedPhases {
		c.logger.Info("Entering shutdown stage", slog.String("phase", string(phase)))
		tasks := c.stages[phase]

		var wg sync.WaitGroup
		errChan := make(chan error, len(tasks))

		for _, task := range tasks {
			wg.Add(1)
			go func(t Task) {
				defer wg.Done()
				c.logger.Debug("Executing shutdown task", slog.String("task", t.Name))
				
				// Run each task inside a guarded context inheriting the remaining execution time
				if err := t.Fn(ctx); err != nil {
					c.logger.Error("Task failure during shutdown",
						slog.String("task", t.Name),
						slog.String("error", err.Error()),
					)
					errChan <- fmt.Errorf("[%s] %s failed: %w", phase, t.Name, err)
					return
				}
				c.logger.Debug("Shutdown task completed", slog.String("task", t.Name))
			}(task)
		}

		// Wait for current stage to finish or context to blow out
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			close(errChan)
			var aggregatedErrs error
			for err := range errChan {
				aggregatedErrs = errors.Join(aggregatedErrs, err)
			}
			if aggregatedErrs != nil {
				return aggregatedErrs
			}
		case <-ctx.Done():
			return fmt.Errorf("shutdown timed out during stage [%s]: %w", phase, ctx.Err())
		}
	}

	return nil
}
```

### Wiring the Pipeline into Service Bootstrapping

```go
package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/example/microservice/pkg/shutdown"
)

func WireProductionShutdown(
	coord *shutdown.Coordinator,
	srv *http.Server,
	db *sql.DB,
	isHealthy *atomic.Bool,
) {
	// Stage 1: Flip readiness probe to false and wait for load-balancer deregistration (e.g. 5s)
	coord.Register(shutdown.PhaseTrafficIngress, "deregister-traffic", func(ctx context.Context) error {
		isHealthy.Store(false)
		select {
		case <-time.After(5 * time.Second): // Delay aligned to Kubernetes ingress endpoint propagation
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	// Stage 2: Tell HTTP transport to refuse new connections and drain existing requests
	coord.Register(shutdown.PhaseInFlightDrain, "http-server-drain", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	// Stage 4: Flush connections to storage layer
	coord.Register(shutdown.PhaseStatefulClose, "postgres-pool-close", func(ctx context.Context) error {
		return db.Close()
	})
}
```

---

## 6. Concurrency Safety & Goroutine Leak Verification

A goroutine leak will quietly exhaust memory and starve the Go runtime scheduler. Goroutines left blocked on unbuffered channels, unbounded mutex deadlocks, or abandoned network I/O cannot be garbage-collected.

### The Leak Pattern vs The Defended Pattern

```go
// --- LEAKY: Goroutine leaked if context completes first ---
func WorkerLeak(ctx context.Context) <-chan string {
	ch := make(chan string) // Unbuffered
	go func() {
		// If caller returns early via timeout, this channel send blocks indefinitely!
		ch <- doSlowWork() 
	}()
	return ch
}

// --- DEFENDED: Using buffered channels and select context awareness ---
func WorkerDefended(ctx context.Context) <-chan string {
	ch := make(chan string, 1) // Buffered capacity of 1 avoids goroutine rendezvous leak
	go func() {
		result := doSlowWork()
		select {
		case ch <- result:
		case <-ctx.Done():
			// The caller abandoned us; drop output safely without blocking
		}
	}()
	return ch
}

func doSlowWork() string {
	time.Sleep(100 * time.Millisecond)
	return "done"
}
```

### Automated Leak Detection in Test Suites (`uber-go/goleak`)

Every core and integration package MUST include an automated leak verification pass. Integrate `go.uber.org/goleak` directly in `TestMain`.

```go
package services_test

import (
	"os"
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// goleak options filter out standard library runtime background monitors
	opts := []goleak.Option{
		goleak.IgnoreTopFunction("database/sql.(*DB).connectionOpener"),
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
	}

	goleak.VerifyTestMain(m, opts...)
}

func TestOrderService_NoGoroutineLeak(t *testing.T) {
	// Execute your high-concurrency worker calls here
	// goleak will verify the test suite cleanly swept every active goroutine.
}
```

---

## 7. Operational Runbook: Go Runtime Memory & Scheduler Profiling

When concurrency cascades into high tail latencies in staging or production, run this diagnosis sequence immediately:

```bash
# 1. Fetch active goroutines stack trace
curl -s http://localhost:6060/debug/pprof/goroutine?debug=2 > goroutines.dump

# 2. Identify top blocking calls across goroutines
grep -E '^\S+' goroutines.dump | sort | uniq -c | sort -n -r | head -n 20

# 3. Analyze heap memory allocation profiles directly using Go tool pprof
go tool pprof -top http://localhost:6060/debug/pprof/heap

# 4. Profile mutex contention directly (detect lock bottlenecks)
go tool pprof -top http://localhost:6060/debug/pprof/mutex
```

---

## 8. Implementation Verification Checklist

Use this checklist before merging any microservice structural scaffolding into main branch:

- [ ] **Directory Boundary Validated:** The package `internal/core/domain` contains zero imports referencing `internal/adapters` or third-party persistence/transport frameworks.
- [ ] **No Context in Structs:** Structs maintain zero fields of type `context.Context`. Context is passed purely via the first parameter on function boundaries.
- [ ] **Cancellation Coverage:** Every `context.WithTimeout` or `context.WithCancel` has an immediate associated `defer cancel()` invocation.
- [ ] **Zero Global Loggers:** The standard library `slog` instance is wrapped via dependency injection; zero `log.Println` or non-injected global log calls exist.
- [ ] **Multi-stage Ingress Deregistration:** Services running behind reverse proxies/ingress expose an explicit shutdown phase sleeping for $N$ seconds to allow endpoint sync before calling server shutdown.
- [ ] **All Channels Defended:** Non-pipeline channels that could experience caller abandonment feature either a buffer capacity of 1 or a select block reading `ctx.Done()`.
- [ ] **Goleak Verification Active:** `TestMain` or concurrency tests utilize `goleak.VerifyNone(t)` to assert the clean death of worker loops.
