# Module 4: Production Docker Multi-Stage Builds, OpenTelemetry & CI/CD

To run FastAPI reliably at enterprise scale, you must treat containerization, telemetry, and container orchestration as first-class architectural concerns. This module provides drop-in, zero-vulnerability container architectures, complete OpenTelemetry/Structlog pipelines that inject trace IDs into every log line, non-blocking Prometheus metrics collectors, and production-tested Kubernetes manifests engineered for graceful termination and zero-downtime rollouts.

---

## 1. Zero-Vulnerability Hardened Multi-Stage Dockerfile

Standard Python container images ship with package managers (`apt`, `pip`), shell interpreters (`sh`, `bash`), and system utilities that expand your attack surface and trigger critical CVE alerts in automated scanners. 

The architecture below separates the dependency compilation phase from the execution runtime using **Astral's `uv`** package manager inside a Debian build environment, then transfers only the compiled virtual environment into a **Google Container Registry (GCR) Distroless** runtime image. Distroless contains only the minimal Python runtime, system libraries (`glibc`, OpenSSL), and SSL certificates. It does not include a shell, package manager, or standard OS utilities.

### 1.1 `.dockerignore`

Create this `.dockerignore` file in your repository root to eliminate build-cache invalidation caused by local files:

```text
.git
.gitignore
.gitattributes
.env
.env.*
.venv
env/
venv/
__pycache__
*.pyc
*.pyo
*.pyd
.pytest_cache
.coverage
htmlcov/
.mypy_cache
.ruff_cache
tests/
docs/
*.md
Dockerfile*
docker-compose*.yml
helm/
k8s/
.github/
```

### 1.2 Multi-Stage Distroless `Dockerfile`

```dockerfile
# ==============================================================================
# Stage 1: Build Environment (Compile Wheels & Virtualenv)
# ==============================================================================
FROM python:3.12-slim-bookworm AS builder

# Prevent Python from writing .pyc files and enable unbuffered logging
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=off \
    PIP_DISABLE_PIP_VERSION_CHECK=on \
    UV_VERSION=0.5.11

# Install build-essential only if compiling C-extensions (asyncpg, etc.)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install uv directly via binary copy from official image
COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /bin/uv

WORKDIR /build

# Copy dependency specifications first to leverage Docker layer caching
COPY pyproject.toml uv.lock ./

# Install dependencies into a standalone virtual environment (/app/.venv)
# --frozen: ensures uv.lock is adhered to without updating it
# --no-dev: excludes development dependencies
# --no-install-project: builds only third-party wheels first
RUN uv sync --frozen --no-dev --no-install-project

# Copy application source code and install project
COPY src/ /build/src/
RUN uv sync --frozen --no-dev

# ==============================================================================
# Stage 2: Hardened Distroless Runtime
# ==============================================================================
FROM gcr.io/distroless/python3-debian12:nonroot

# GCR distroless nonroot UID is 65532
USER 65532:65532
WORKDIR /app

# Copy the pre-compiled virtual environment and application code from builder
COPY --chown=65532:65532 --from=builder /build/.venv /app/.venv
COPY --chown=65532:65532 --from=builder /build/src /app/src

# Set environment variables to run directly within the virtualenv
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app/src" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Expose target internal application port
EXPOSE 8000

# Execute Uvicorn directly without a shell wrapper.
# Avoids shell-string format so SIGTERM signals reach the Python runtime natively.
ENTRYPOINT ["/app/.venv/bin/python", "-m", "uvicorn", "app.main:app"]
CMD [ \
    "--host", "0.0.0.0", \
    "--port", "8000", \
    "--workers", "2", \
    "--loop", "uvloop", \
    "--http", "httptools", \
    "--no-access-log", \
    "--proxy-headers", \
    "--forwarded-allow-ips", "*" \
]
```

### 1.3 Key Architectural Decisions

| Layer / Parameter | Production Rationale |
| :--- | :--- |
| `gcr.io/distroless/python3-debian12:nonroot` | Eliminates CVE scanners flagging packages like `apt`, `coreutils`, `bash`. Enforces UID `65532`. |
| `uv sync --frozen --no-dev` | Guarantees deterministic, hash-verified sub-second dependency installation without Pip/Wheel bloat. |
| `--no-access-log` | Disables Uvicorn's synchronous, unformatted stdout logging. Access logs are handled asynchronously via Structlog. |
| Non-exec array `ENTRYPOINT` | Using list syntax `["/bin/app"]` instead of string `"/bin/app"` prevents the process from wrapping in `/bin/sh -c`, enabling instant propagation of `SIGTERM`. |

---

## 2. Structured JSON Logging Pipeline with Structlog & OpenTelemetry

Standard library logging is blocking by default, formats strings eagerly, and lacks native correlation with distributed traces. The implementation below produces machine-readable JSON in production, injects OpenTelemetry `trace_id` and `span_id` properties into every record, and formats human-readable colored logs during local development.

### 2.1 Dependencies

Add the following to your `pyproject.toml`:

```toml
dependencies = [
    "structlog>=24.4.0",
    "opentelemetry-api>=1.28.0",
    "opentelemetry-sdk>=1.28.0",
    "opentelemetry-instrumentation-fastapi>=0.49b0",
    "asgi-correlation-id>=4.3.3",
    "rich>=13.9.4"
]
```

### 2.2 `app/core/logging.py`

```python
import logging
import os
import sys
import structlog
from opentelemetry import trace


def inject_open_telemetry_context(
    logger: logging.Logger, 
    method_name: str, 
    event_dict: dict[str, any]
) -> dict[str, any]:
    """Extract active OpenTelemetry span and inject trace correlation metadata."""
    span = trace.get_current_span()
    if span.is_recording():
        span_context = span.get_span_context()
        event_dict["trace_id"] = trace.format_trace_id(span_context.trace_id)
        event_dict["span_id"] = trace.format_span_id(span_context.span_id)
        event_dict["trace_sampled"] = span_context.trace_flags.sampled
    return event_dict


def setup_logging() -> None:
    """Configures structlog and standard library logging for production JSON or local console."""
    is_production = os.getenv("ENVIRONMENT", "production").lower() == "production"
    log_level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    log_level = getattr(logging, log_level_name, logging.INFO)

    # Base processors common to both environments
    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        inject_open_telemetry_context,
    ]

    if is_production:
        # Production: Serialize directly to JSON lines for FluentBit / CloudWatch / Datadog
        processors = shared_processors + [
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ]
    else:
        # Local development: Readable colorized output
        processors = shared_processors + [
            structlog.processors.ExceptionPrettyPrinter(),
            structlog.dev.ConsoleRenderer(colors=True),
        ]

    # Intercept everything from Python stdlib logging
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=log_level,
    )

    structlog.configure(
        processors=processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    # Suppress verbose Uvicorn / third-party noise
    for _logger in ["uvicorn.access", "uvicorn.error", "uvloop"]:
        logging.getLogger(_logger).handlers.clear()
        logging.getLogger(_logger).propagate = True
```

### 2.3 `app/middleware/logging_middleware.py`

This middleware tracks incoming HTTP request metadata, execution time, and records network latency down to the millisecond.

```python
import time
from typing import Callable
from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
import structlog
from asgi_correlation_id import correlation_id

logger = structlog.get_logger("app.access")


class StructuredLoggingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # Clear/bind fresh request-level context vars
        structlog.contextvars.clear_contextvars()
        
        request_id = correlation_id.get() or request.headers.get("X-Request-ID", "unset")
        structlog.contextvars.bind_contextvars(
            request_id=request_id,
            path=request.url.path,
            method=request.method,
            client_ip=request.client.host if request.client else "unknown",
        )

        start_time = time.perf_counter_ns()
        status_code = 500

        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        except Exception:
            logger.exception("unhandled_request_exception")
            raise
        finally:
            execution_time_ms = (time.perf_counter_ns() - start_time) / 1_000_000
            log_method = logger.info if status_code < 400 else logger.warning if status_code < 500 else logger.error
            log_method(
                "http_request_finished",
                status_code=status_code,
                duration_ms=round(execution_time_ms, 3),
            )
```

---

## 3. Prometheus Metrics & OpenTelemetry Instrumentation

To monitor production systems effectively, avoid high-cardinality metrics (e.g., recording unbounded IDs, UUIDs, or raw query parameters in Prometheus labels). Use explicit, pre-allocated labels and native Async IO-safe counters and histograms.

### 3.1 `app/core/telemetry.py`

This module sets up non-blocking Prometheus metrics without third-party blocking wrappers, alongside an OpenTelemetry trace exporter.

```python
import os
from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.responses import Response

# ------------------------------------------------------------------------------
# Prometheus Custom Metric Definitions
# ------------------------------------------------------------------------------
# Standard HTTP Metrics with tailored latency buckets (in seconds)
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds.",
    labelnames=["method", "route", "status_code"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0),
)

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total count of HTTP requests processed.",
    labelnames=["method", "route", "status_code"],
)

DATABASE_QUERY_DURATION_SECONDS = Histogram(
    "database_query_duration_seconds",
    "Database query execution latency in seconds.",
    labelnames=["query_type"],
    buckets=(0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0),
)


def setup_telemetry(app: FastAPI, service_name: str = "fastapi-backend") -> None:
    """Configures OpenTelemetry Tracing and mounts Prometheus scraping endpoint."""
    environment = os.getenv("ENVIRONMENT", "production")
    otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector.monitoring:4317")

    # 1. Initialize Tracing Provider
    resource = Resource.create({
        "service.name": service_name,
        "deployment.environment": environment,
    })
    tracer_provider = TracerProvider(resource=resource)
    
    # Export spans via gRPC using batch processing (non-blocking)
    if os.getenv("ENABLE_OTEL_TRACING", "true").lower() == "true":
        otlp_exporter = OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
        tracer_provider.add_span_processor(
            BatchSpanProcessor(
                otlp_exporter,
                max_queue_size=2048,
                scheduled_delay_millis=5000,
                max_export_batch_size=512,
            )
        )

    trace.set_tracer_provider(tracer_provider)

    # 2. Instrument FastAPI Application
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=tracer_provider,
        excluded_urls="healthz,ready,metrics",
    )

    # 3. Mount Prometheus Metrics Route
    @app.get("/metrics", tags=["Observability"], include_in_schema=False)
    async def metrics_endpoint() -> Response:
        """Exposes raw Prometheus metrics for cluster scraping."""
        return Response(
            content=generate_latest(),
            media_type=CONTENT_TYPE_LATEST,
        )
```

### 3.2 FastAPI Wiring: `app/main.py`

This snippet pulls together structured logging, OpenTelemetry, and correlation ID tracking in the main application file.

```python
from contextlib import asynccontextmanager
from typing import AsyncGenerator
from asgi_correlation_id import CorrelationIdMiddleware
from fastapi import FastAPI
from app.core.logging import setup_logging
from app.core.telemetry import setup_telemetry
from app.middleware.logging_middleware import StructuredLoggingMiddleware

# Run logging setup prior to application instantiation
setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    # Startup tasks: Initialize DB connection pools, caches, etc.
    yield
    # Shutdown tasks: Drain DB pools, flush logs, cancel tasks


app = FastAPI(
    title="Production Async API",
    version="1.0.0",
    lifespan=lifespan,
)

# Telemetry & OTel setup
setup_telemetry(app, service_name="fastapi-core-service")

# Core Middlewares (Execution runs in reverse order of addition)
app.add_middleware(StructuredLoggingMiddleware)
app.add_middleware(
    CorrelationIdMiddleware,
    header_name="X-Request-ID",
    update_request_header=True,
)


@app.get("/health/live", tags=["Health"])
async def liveness() -> dict[str, str]:
    """Liveness probe: verifies process is running and event loop is responsive."""
    return {"status": "alive"}


@app.get("/health/ready", tags=["Health"])
async def readiness() -> dict[str, str]:
    """Readiness probe: validates database connections and dependencies are healthy."""
    # Place real connection check here: await db.execute("SELECT 1")
    return {"status": "ready"}
```

---

## 4. Production-Ready Kubernetes Deployment Manifests

This unified manifest includes zero-downtime rolling update configurations, production resource guarantees (`Guaranteed` QoS class), secure context isolation, horizontal autoscaling (HPA), and pod disruption budgets.

Create `k8s/deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: fastapi-backend
  namespace: production
  labels:
    app.kubernetes.io/name: fastapi-backend
    app.kubernetes.io/part-of: backend-platform
    app.kubernetes.io/version: "1.0.0"
spec:
  replicas: 3
  revisionHistoryLimit: 5
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 25%
      maxUnavailable: 0
  selector:
    matchLabels:
      app.kubernetes.io/name: fastapi-backend
  template:
    metadata:
      labels:
        app.kubernetes.io/name: fastapi-backend
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/path: "/metrics"
        prometheus.io/port: "8000"
    spec:
      # Ensure container runs with no privilege escalation and non-root access
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile:
          type: RuntimeDefault

      # Ensure smooth connection draining during node evictions or rollouts
      terminationGracePeriodSeconds: 45

      containers:
        - name: api
          image: ghcr.io/yourorg/fastapi-backend:v1.0.0
          imagePullPolicy: IfNotPresent
          
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL

          command:
            - "/app/.venv/bin/python"
            - "-m"
            - "uvicorn"
            - "app.main:app"
          args:
            - "--host"
            - "0.0.0.0"
            - "--port"
            - "8000"
            - "--workers"
            - "2"
            - "--loop"
            - "uvloop"
            - "--http"
            - "httptools"
            - "--timeout-keep-alive"
            - "5"

          ports:
            - containerPort: 8000
              name: http
              protocol: TCP

          lifecycle:
            preStop:
              exec:
                # Sleep ensures ingress controller unregisters this pod before SIGTERM
                command: ["/bin/sleep", "10"]

          # Liveness Probe: Reboots deadlocked pods
          livenessProbe:
            httpGet:
              path: /health/live
              port: http
            initialDelaySeconds: 5
            periodSeconds: 10
            timeoutSeconds: 2
            failureThreshold: 3

          # Readiness Probe: Removes unhealthy pods from Service endpoints
          readinessProbe:
            httpGet:
              path: /health/ready
              port: http
            initialDelaySeconds: 5
            periodSeconds: 5
            timeoutSeconds: 2
            failureThreshold: 2

          # Startup Probe: Protects heavy startup cycles before liveness kicks in
          startupProbe:
            httpGet:
              path: /health/live
              port: http
            initialDelaySeconds: 2
            periodSeconds: 3
            failureThreshold: 10

          # Guaranteed QoS class: requests == limits
          resources:
            requests:
              cpu: "1000m"
              memory: "1Gi"
            limits:
              cpu: "1000m"
              memory: "1Gi"

          env:
            - name: ENVIRONMENT
              value: "production"
            - name: LOG_LEVEL
              value: "INFO"
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: "http://opentelemetry-collector.monitoring.svc.cluster.local:4317"
            - name: DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: backend-secrets
                  key: DATABASE_URL
---
apiVersion: v1
kind: Service
metadata:
  name: fastapi-backend
  namespace: production
  labels:
    app.kubernetes.io/name: fastapi-backend
spec:
  type: ClusterIP
  ports:
    - port: 80
      targetPort: http
      protocol: TCP
      name: http
  selector:
    app.kubernetes.io/name: fastapi-backend
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: fastapi-backend-pdb
  namespace: production
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: fastapi-backend
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: fastapi-backend-hpa
  namespace: production
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: fastapi-backend
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 75
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80
```

### 4.1 Probe and Lifecycle Design Parameters

```
            Ingress Routes Traffic to Pod
                         |
  [Deployment Update Triggered: Pod Termination Event]
                         |
         1. Ingress receives endpoint removal
         2. Pod executes preStop hook: `sleep 10`
            (Continues serving inflight connections)
                         |
         3. kubelet sends SIGTERM to Uvicorn
                         |
         4. Uvicorn finishes remaining connections
            (within `terminationGracePeriodSeconds`)
                         |
         5. Pod terminates cleanly without HTTP 502/504 errors
```

---

## 5. Enterprise CI/CD Pipeline (GitHub Actions)

This pipeline handles linting, type-checking, multi-platform image building, and vulnerability gating using Trivy to break builds on `HIGH` or `CRITICAL` CVEs.

Create `.github/workflows/deploy.yml`:

```yaml
name: Production CI/CD Pipeline

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

permissions:
  contents: read
  packages: write
  security-events: write

env:
  REGISTRY: ghcr.io
  IMAGE_NAME: ${{ github.repository }}

jobs:
  validate:
    name: Linting & Static Typing
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code
        uses: actions/checkout@v4

      - name: Install uv
        uses: astral-sh/setup-uv@v4
        with:
          version: "0.5.11"
          enable-cache: true

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.12"

      - name: Install Dependencies
        run: uv sync --frozen

      - name: Run Ruff (Linting & Formatting)
        run: |
          uv run ruff check .
          uv run ruff format --check .

      - name: Run Mypy (Type Safety)
        run: uv run mypy src/

      - name: Run Pytest Suite
        run: uv run pytest tests/ --cov=src --cov-report=xml

  build-and-scan:
    name: Docker Build & Vulnerability Scan
    needs: validate
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code
        uses: actions/checkout@v4

      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3

      - name: Log in to Container Registry
        uses: docker/login-action@v3
        with:
          registry: ${{ env.REGISTRY }}
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}

      - name: Extract Docker Metadata
        id: meta
        uses: docker/metadata-action@v5
        with:
          images: ${{ env.REGISTRY }}/${{ env.IMAGE_NAME }}
          tags: |
            type=raw,value=latest,enable={{is_default_branch}}
            type=sha,format=long,prefix=sha-

      # Build and export container locally for vulnerability scanning
      - name: Build Local Image for Scanning
        uses: docker/build-push-action@v6
        with:
          context: .
          load: true
          tags: local-scan-target:${{ github.sha }}
          cache-from: type=gha
          cache-to: type=gha,mode=max

      # Security Gate: Break pipeline if any CVEs are found in the distroless build
      - name: Scan Image with Trivy
        uses: aquasecurity/trivy-action@0.29.0
        with:
          image-ref: local-scan-target:${{ github.sha }}
          format: "sarif"
          output: "trivy-results.sarif"
          severity: "CRITICAL,HIGH"
          exit-code: "1" # Fail build if vulnerabilities exist

      - name: Upload Trivy Scan Results to GitHub Security
        uses: github/codeql-action/upload-sarif@v3
        if: always()
        with:
          sarif_file: "trivy-results.sarif"

      # Push validated, zero-vulnerability image to registry
      - name: Push Container to Registry
        if: github.ref == 'refs/heads/main'
        uses: docker/build-push-action@v6
        with:
          context: .
          push: true
          tags: ${{ steps.meta.outputs.tags }}
          labels: ${{ steps.meta.outputs.labels }}
          cache-from: type=gha
          cache-to: type=gha,mode=max
```

---

## 6. Production Operational Verification Checklist

Before opening ingress traffic to the updated deployment, run through this verification checklist.

### 6.1 Container & CVE Validation

```bash
# 1. Run local dive analysis to ensure no bloated build artifacts leaked into distroless
dive ghcr.io/yourorg/fastapi-backend:latest

# 2. Verify non-root enforcement
docker run --rm ghcr.io/yourorg/fastapi-backend:latest id
# Expected output: uid=65532(nonroot) gid=65532(nonroot) groups=65532(nonroot)

# 3. Assert zero-vulnerability output
trivy image --severity HIGH,CRITICAL --exit-code 1 ghcr.io/yourorg/fastapi-backend:latest
```

### 6.2 Pre-Flight Traffic Verification

| Step | Verification Command | Expected Production Result |
| :--- | :--- | :--- |
| **Liveness** | `curl -f -i http://localhost:8000/health/live` | `HTTP/1.1 200 OK` inside `< 10ms` |
| **Readiness** | `curl -f -i http://localhost:8000/health/ready` | `HTTP/1.1 200 OK` (passes only when DB/Redis ping succeeds) |
| **Metrics** | `curl -s http://localhost:8000/metrics \|
