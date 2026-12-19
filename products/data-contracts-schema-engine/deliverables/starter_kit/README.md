# Production Data Contracts & Schema Enforcement Engine

A runnable framework to eliminate upstream breaking changes, detect schema drift, and quarantine invalid events across Kafka, dbt, and lakehouses.

---

## Architecture Overview

```
[ Producer Service ]
         │
         ▼
┌──────────────────────────────────────────────┐
│ Stream Enforcement Gateway                   │
│ (Validates payload against Contract Schema)  │
└──────┬───────────────────────────────┬───────┘
       │ Valid                         │ Invalid / Drift
       ▼                               ▼
┌─────────────────┐             ┌─────────────────────┐
│ Lakehouse / dbt │             │ Dead-Letter Queue   │
│  (Clean Data)   │             │ (Quarantined + Log) │
└─────────────────┘             └─────────────────────┘
```

1. **Declarative Contracts (`contracts/`)**: Define datasets, ownership, type-constraints, patterns, SLAs, and compatibility rules in YAML.
2. **CI/CD Linter (`src/cli_linter.py`)**: Automatically detects backwards-incompatible changes (dropped fields, added required fields without defaults, type mutations) during pull requests.
3. **Runtime Stream Gatekeeper (`src/stream_enforcer.py`)**: Intercepts streaming payloads in real time, routes conforming rows to the target lakehouse table, and quarantines non-conforming payloads with detailed audit logs into a Dead-Letter Queue (DLQ).

---

## Quickstart

### 1. Prerequisites
- Python 3.10+
- `pip` or virtual environment manager

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Run the Real-Time Stream Enforcer (DLQ Simulation)
Execute the stream validator against incoming payload samples:

```bash
python -m src.stream_enforcer
```

**Observed Behavior**:
- Inspects 3 incoming events.
- Rejects malformed UUIDs, negative payment amounts, and undocumented drift (`card_cvv` injection).
- Routes clean records to lakehouse buffer and prints formatted quarantine report for DLQ.

### 3. Run the CI/CD Contract Linter (Simulate Pull Requests)
Test safe schema evolution:
```bash
# Verify existing baseline contract against itself (Safe)
python -m src.cli_linter --prod contracts/orders_contract.yaml --candidate contracts/orders_contract.yaml
```

Now simulate an upstream breaking pull request. Create a temporary candidate contract with a breaking deletion:
```bash
python -c "
import yaml
with open('contracts/orders_contract.yaml') as f:
    c = yaml.safe_load(f)
c['contractVersion'] = '3.0.0'
# Upstream removed 'total_amount_cents' and changed customer_id to optional
c['schema']['fields'] = [f for f in c['schema']['fields'] if f['name'] != 'total_amount_cents']
with open('/tmp/candidate_contract.yaml', 'w') as f:
    yaml.dump(c, f)
"

# Run the linter against the breaking candidate
python -m src.cli_linter --prod contracts/orders_contract.yaml --candidate /tmp/candidate_contract.yaml
```

**Expected Result**:
The linter exits with exit code `1`, blocking CI/CD and pinpointing the exact field deletion.
