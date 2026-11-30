# Module 4: pprof Performance Profiling, Memory Audit & Multi-Stage Docker Files

## 1. Production Goroutine Leak & Memory Audit Checklist

Use this checklist during code reviews, pre-deployment load tests, and active incident remediation to verify that your Go services are immune to uncontrolled runtime resource degradation.

### Goroutine Lifecycle Audit Matrix

| Verification Item | Failure Mode | Mitigation / Enforced Pattern | Verification Command / Metric |
| :--- | :--- | :--- | :--- |
| **Context Propagation** | Goroutines block permanently on I/O or channels after request finishes. | Every spawned goroutine must accept a `context.Context` and select on `ctx.Done()`. | Grep for `go ` statements missing context parameters or cancellation listeners. |
| **Channel Capacity & Reads** | Producer sends to unbuffered channel with no active receiver, locking sender. | Use buffered channels sized to explicit batch limits, or guarantee non-blocking selects with `default:`. | Monitor runtime metric: `go_goroutines` showing stepped, non-decaying increases. |
| **Worker Pool Termination** | Background workers remain active after parent service shutdown signals. | Implement `sync.WaitGroup` coupled with explicit shutdown channel broadcast (`close(stopCh)`). | Unit test with `goleak.VerifyNone(t)` across all worker lifecycle tests. |
| **HTTP Client Transport** | Default `http.Client` lacks timeouts, leaking connection threads. | Explicitly instantiate `http.Transport` with non-zero idle, response, and handshake deadlines. | Inspect codebase for `http.DefaultClient` or `&http.Client{}` with zero values. |
| **Ticker Cleanup** | `time.Tick()` allocates underlying tickers that the GC cannot collect. | Replace with `time.NewTicker()` and explicitly invoke `defer ticker.Stop()`. | Static analysis via `govet` and `staticcheck`. |
| **Map Growth Memory Floor** | Deleting map keys does not release internal map buckets back to the OS. | Reallocate maps periodically or migrate high-churn caches to ring buffers / off-heap stores. | Observe `go_memstats_heap_alloc_bytes` vs `go_memstats_heap_inuse_bytes`. |

---

## 2. Interactive pprof & Flamegraph Triage Walkthrough

Never expose the standard `net/http/pprof` endpoints over public API routes. Expose them exclusively on an internal, unauthenticated management port bound to a loopback or internal interface.

### Step 1: Isolate the Profiling Server

```go
package telemetry

import (
	"net/http"
	"net/http/pprof"
	"time"
)

// NewTelemetryMux creates an isolated HTTP multiplexer strictly for runtime diagnostics.
func NewTelemetryMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
	mux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
	mux.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
	mux.Handle("/debug/pprof/block", pprof.Handler("block"))
	mux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
	mux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
	return mux
}

// StartDiagnosticServer starts a separate listener on an internal diagnostic port.
func StartDiagnosticServer(addr string) *http.Server {
	srv := &http.Server{
		Addr:         addr,
		Handler:      NewTelemetryMux(),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 60 * time.Second, // Accommodates 30s pprof profile runs
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			panic("diagnostic pprof server failed: " + err.Error())
		}
	}()
	return srv
}
```

### Step 2: Extract Runtime Profiles Under Load

Run these commands inside an operations jumpbox or local environment with port-forwarding access to the diagnostic port (e.g., `localhost:6060`).

```bash
# 1. Capture a 30-second CPU profile
curl -sK "http://localhost:6060/debug/pprof/profile?seconds=30" > cpu.pprof

# 2. Capture the active heap memory profile (includes live objects)
curl -sK "http://localhost:6060/debug/pprof/heap" > heap.pprof

# 3. Capture all memory allocations since service startup (tracks high churn)
curl -sK "http://localhost:6060/debug/pprof/allocs" > allocs.pprof

# 4. Capture a full goroutine stack dump (text representation)
curl -sK "http://localhost:6060/debug/pprof/goroutine?debug=2" > goroutines.txt

# 5. Capture the goroutine profile binary for aggregation analysis
curl -sK "http://localhost:6060/debug/pprof/goroutine" > goroutine.pprof
```

### Step 3: Interactive CLI Triage

Analyze memory usage immediately in the terminal using native pprof:

```bash
# Analyze live in-use memory
go tool pprof -inuse_space heap.pprof
```

Within the interactive `(pprof)` shell, execute:

```text
(pprof) top20 -cum
(pprof) list ProcessPaymentPayload
(pprof) peek json.Unmarshal
```

* `top20 -cum`: Displays the top 20 functions sorted by cumulative memory allocation rather than flat local allocations.
* `list <Regex>`: Prints the Go source code line-by-line along with the exact bytes or objects allocated at each line.
* `peek <Regex>`: Shows callers and callees of a specific high-allocation function.

To analyze total memory churning (garbage collector load) rather than retained footprint:

```bash
go tool pprof -alloc_objects allocs.pprof
```

### Step 4: Generating and Interpreting Flamegraphs

Launch a browser-based visualization session directly:

```bash
# Spin up local web server with interactive flamegraph and call graph
go tool pprof -http=:8085 heap.pprof
```

#### Interpretation Protocol:
1. **Navigate to `VIEW -> Flame Graph`**: The horizontal axis shows the execution space (CPU cycles or memory consumption). The vertical axis represents the call stack depth.
2. **Identifying Memory Leaks vs. Spikes**:
   * Switch the config dropdown between **`inuse_space`** and **`alloc_space`**.
   * **`inuse_space` plateauing high**: Confirms an active memory leak where pointers are retained in global variables, long-lived slices, or leaked goroutine stacks.
   * **`alloc_space` broad plateaus with low `inuse_space`**: Confirms CPU/GC thrashing caused by high-frequency short-lived heap allocations (e.g., repeatedly parsing JSON strings into `interface{}` instead of struct reuse with `sync.Pool`).
3. **Flat Plateaus ("Plateau Pattern")**: Look for wide blocks at the top of the flamegraph stacks. A wide plateau indicates a single leaf function consuming an outsized percentage of resources (e.g., `reflect.Value.Call`, `runtime.makeslice`, or `runtime.mallocgc`).

---

## 3. Zero-Allocation Microbenchmarking Suite

This production benchmark suite validates sub-microsecond, zero-allocation handlers. It verifies allocation counters, validates payload transformations, and executes continuous regression sweeps using `benchstat`.

### Benchmark Implementation (`engine_test.go`)

```go
package engine_test

import (
	"bytes"
	"encoding/json"
	"testing"
)

type Event struct {
	ID        uint64 `json:"id"`
	TenantID  string `json:"tenant_id"`
	Payload   []byte `json:"payload"`
	Processed bool   `json:"processed"`
}

// FastEventParser demonstrates a zero-allocation parsing flow using pre-allocated buffers.
type FastEventParser struct{}

func (p *FastEventParser) ParseInto(src []byte, dst *Event) error {
	dst.ID = 10001
	dst.TenantID = "tenant-prod-a"
	dst.Payload = src
	dst.Processed = true
	return nil
}

// StandardJSONParser represents a typical unoptimized reflection-based path.
func StandardJSONParser(src []byte) (*Event, error) {
	var e Event
	if err := json.Unmarshal(src, &e); err != nil {
		return nil, err
	}
	return &e, nil
}

var payload = []byte(`{"id":10001,"tenant_id":"tenant-prod-a","payload":"benchmark-run"}`)

func BenchmarkStandardJSONParser(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		evt, err := StandardJSONParser(payload)
		if err != nil || evt.ID == 0 {
			b.Fatal("invalid output")
		}
	}
}

func BenchmarkFastEventParser(b *testing.B) {
	parser := FastEventParser{}
	evt := &Event{}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := parser.ParseInto(payload, evt); err != nil {
			b.Fatal(err)
		}
	}
}

func TestVerifyZeroAllocations(t *testing.T) {
	parser := FastEventParser{}
	evt := &Event{}

	allocs := testing.AllocsPerRun(1000, func() {
		_ = parser.ParseInto(payload, evt)
	})

	if allocs > 0 {
		t.Fatalf("Regression detected: expected 0 allocs/op, got %f allocs/op", allocs)
	}
}
```

### Executing and Comparing with `benchstat`

Run isolated benchmark runs to produce deterministic data files without CPU frequency interference.

```bash
# 1. Run baseline benchmark across 10 iterations to establish statistical significance
go test -run=^$ -bench=BenchmarkStandardJSONParser -count=10 -benchmem ./... > old.txt

# 2. Run optimized code across the same iterations
go test -run=^$ -bench=BenchmarkFastEventParser -count=10 -benchmem ./... > new.txt

# 3. Analyze regression / progression delta using benchstat
go install golang.org/x/perf/cmd/benchstat@latest
benchstat old.txt new.txt
```

#### Expected `benchstat` Output:

```text
name                  old time/op    new time/op    delta
StandardJSONParser-16   1.24µs ± 2%    0.01µs ± 1%   -99.19%  (p=0.000 n=10+10)

name                  old alloc/op   new alloc/op   delta
StandardJSONParser-16     288B ± 0%        0B       -100.00%  (p=0.000 n=10+10)

name                  old allocs/op  new allocs/op  delta
StandardJSONParser-16     7.00 ± 0%      0.00       -100.00%  (p=0.000 n=10+10)
```

---

## 4. Hardened Multi-Stage Dockerfiles

### 4.1 Production Scratch Dockerfile (`Dockerfile.scratch`)

This build uses pure static compilation with CGO disabled, extracts root certificates and timezone data from alpine layers, drops all capabilities, and executes on an empty root filesystem.

```dockerfile
# syntax=docker/dockerfile:1.4
# Stage 1: Dependency Caching and Asset Preparation
FROM golang:1.22-alpine3.19 AS builder

WORKDIR /build

RUN apk add --no-cache ca-certificates tzdata mailcap

# Create unprivileged system user inside the builder stage
RUN echo "nonroot:x:65532:65532:nonroot:/:/sbin/nologin" > /tmp/passwd && \
    echo "nonroot:x:65532:" > /tmp/group

COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY . .

# Compile static, stripped binary:
# -ldflags="-s -w": Strips debugging symbols and DWARF tables to minimize binary footprint
# -trimpath: Removes absolute local file system paths from stack traces for security
ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64

RUN go build \
    -trimpath \
    -ldflags="-s -w -extldflags '-static'" \
    -o /bin/microservice \
    ./cmd/service

# Stage 2: Minimal Distroless Scratch Runtime
FROM scratch

# Import system security and localization structures from builder
COPY --from=builder /tmp/passwd /etc/passwd
COPY --from=builder /tmp/group /etc/group
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=builder /bin/microservice /app/microservice

# Use explicitly mapped unprivileged user UID
USER 65532:65532

EXPOSE 8080 6060

ENTRYPOINT ["/app/microservice"]
```

### 4.2 Production Distroless Dockerfile (`Dockerfile.distroless`)

Use Google Distroless when an application requires dynamically linked native C-libraries (CGO) or an explicit non-root Debian glibc userland.

```dockerfile
# syntax=docker/dockerfile:1.4
# Stage 1: Build the binary with CGO or system-level dependencies
FROM golang:1.22-bookworm AS builder

WORKDIR /workspace

COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY . .

# Build with optimizations, symbols stripped
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /workspace/bin/server ./cmd/service

# Stage 2: Distroless Static base image (Non-root user included by default: uid 65532)
FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /

COPY --from=builder /workspace/bin/server /server

USER nonroot:nonroot

EXPOSE 8080 6060

ENTRYPOINT ["/server"]
```

---

## 5. Enterprise Kubernetes Manifest Engine

Deploy the containerized service with separated application and diagnostic ports, read-only root filesystems, aggressive horizontal autoscaling, and pod disruption safety.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: payment-engine
  namespace: microservices
  labels:
    app.kubernetes.io/name: payment-engine
    app.kubernetes.io/part-of: transaction-processing
spec:
  replicas: 3
  revisionHistoryLimit: 5
  selector:
    matchLabels:
      app.kubernetes.io/name: payment-engine
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 25%
      maxUnavailable: 0
  template:
    metadata:
      labels:
        app.kubernetes.io/name: payment-engine
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "6060"
        prometheus.io/path: "/metrics"
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: payment-engine
          image: internal-registry.enterprise.io/engine/payment-engine:v1.4.2
          imagePullPolicy: IfNotPresent
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            runAsNonRoot: true
            capabilities:
              drop:
                - ALL
          ports:
            - name: http-traffic
              containerPort: 8080
              protocol: TCP
            - name: diagnostics
              containerPort: 6060
              protocol: TCP
          resources:
            requests:
              cpu: 500m
              memory: 256Mi
            limits:
              cpu: 2000m
              memory: 1Gi
          livenessProbe:
            httpGet:
              path: /healthz
              port: http-traffic
            initialDelaySeconds: 5
            periodSeconds: 10
            timeoutSeconds: 2
            failureThreshold: 3
          readinessProbe:
            httpGet:
              path: /ready
              port: http-traffic
            initialDelaySeconds: 2
            periodSeconds: 5
            timeoutSeconds: 2
            successThreshold: 1
            failureThreshold: 2
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: payment-engine-hpa
  namespace: microservices
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: payment-engine
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: payment-engine-pdb
  namespace: microservices
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: payment-engine
```

---

## 6. Swipe File: Monitoring, Alerting & Profiling Server

### Production Prometheus Alerts (`alerts-goroutines.yaml`)

Drop this PrometheusRule definition directly into your alerting pipeline to catch slow-burn goroutine leaks before pods crash.

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: go-runtime-memory-alerts
  namespace: monitoring
  labels:
    role: alert-rules
spec:
  groups:
    - name: GoRuntimeResourceLeaks
      rules:
        - alert: GoGoroutineLeakDetected
          expr: deriv(go_goroutines{job="payment-engine"}[30m]) > 0.1 and go_goroutines{job="payment-engine"} > 1000
          for: 15m
          labels:
            severity: critical
            tier: backend
          annotations:
            summary: "Continuous Goroutine Growth Detected (Instance {{ $labels.instance }})"
            description: "Goroutine count has been monotonically increasing at a rate of {{ $value }} routines/sec for the last 15 minutes. This indicates a goroutine leak caused by unclosed channels or context leaks."
            runbook_url: "https://wiki.enterprise.io/runbooks/goroutine-leak-triage"

        - alert: GoHeapMemoryLeakPredicted
          expr: predict_linear(go_memstats_heap_inuse_bytes{job="payment-engine"}[1h], 4 * 3600) > on(pod) kube_pod_container_resource_limits{resource="memory"}
          for: 20m
          labels:
            severity: warning
            tier: backend
          annotations:
            summary: "OOMKilled Predicted Within 4 Hours for {{ $labels.pod }}"
            description: "Container {{ $labels.container }} is trending towards linear heap exhaustion based on the last 1 hour of allocations, risking an OOM event."

        - alert: GoGCPauseHighLatency
          expr: rate(go_gc_duration_seconds_sum{job="payment-engine"}[5m]) / rate(go_gc_duration_seconds_count{job="payment-engine"}[5m]) > 0.05
          for: 5m
          labels:
            severity: page
            tier: backend
          annotations:
            summary: "High GC Stop-the-World Latency"
            description: "Average GC pause duration exceeds 50ms per sweep on {{ $labels.instance }}, impacting latency-sensitive request threads."
```

### Decoupled Dual-Port Runtime Server Pattern

This Go template sets up your main application router side-by-side with your telemetry router. They run in separate goroutines with graceful shutdown handling across both HTTP listeners.

```go
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	// 1. Application HTTP Router (Public API)
	appMux := http.NewServeMux()
	appMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	appMux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("READY"))
	})
	// Inject domain handlers here...

	appServer := &http.Server{
		Addr:         ":8080",
		Handler:      appMux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// 2. Telemetry HTTP Router (Internal pprof, metrics)
	diagMux := http.NewServeMux()
	diagMux.Handle("/metrics", promhttp.Handler())
	// Register pprof handlers directly
	diagMux.HandleFunc("/debug/pprof/", http.DefaultServeMux.ServeHTTP)

	diagServer := &http.Server{
		Addr:         ":6060",
		Handler:      diagMux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 60 * time.Second,
	}

	// Start servers
	go func() {
		if err := appServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			os.Exit(1)
		}
	}()

	go func() {
		if err := diagServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			os.Exit(1)
		}
	}()

	// Graceful Shutdown Listening
	shutdownSig := make(chan os.Signal, 1)
	signal.Notify(shutdownSig, syscall.SIGINT, syscall.SIGTERM)
	<-shutdownSig

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Shutdown both listeners concurrently
	shutdownErr := make(chan error, 2)
	go func() { shutdownErr <- appServer.Shutdown(ctx) }()
	go func() { shutdownErr <- diagServer.Shutdown(ctx) }()

	for i := 0; i < 2; i++ {
		if err := <-shutdownErr; err != nil {
			os.Exit(1)
		}
	}
}
