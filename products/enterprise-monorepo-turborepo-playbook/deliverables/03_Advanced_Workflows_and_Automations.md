# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

## 1. Enterprise Turborepo Remote Caching Architecture

Remote caching turns monorepo scaling from an $O(N)$ build penalty into an $O(1)$ instantaneous artifact retrieval. Turborepo calculates a hash signature for every task based on file contents, environmental variables, dependencies, and configured outputs. If that hash matches an artifact in the remote cache, Turborepo skips execution entirely and streams stdout/stderr straight from the cache bucket.

```
+-----------------------------------------------------------------------+
|                           Task Hash Seed                              |
|  [Source Files] + [Env Vars] + [Dependency Hashes] + [Outputs Config] |
+-----------------------------------+-----------------------------------+
                                    |
                                    v
                     +-----------------------------+
                     |    SHA-256 Signature Gen    |
                     +--------------+--------------+
                                    |
                     +--------------v--------------+
                     | Remote Cache Storage Engine |
                     |   (Vercel / S3 / MinIO)     |
                     +-------+-------------+-------+
                             |             |
                 Cache Hit   |             | Cache Miss
                 (Replay)    |             | (Execute & Stream)
                             v             v
                    +--------+----+   +----+--------+
                    | Skip Build  |   | Compile &   |
                    | Unpack Tar  |   | Upload Tar  |
                    +-------------+   +-------------+
```

### 1.1 Vercel Remote Cache Configuration

When using Vercel natively:

```bash
# Link the local root workspace to your Vercel organization and project
pnpm dlx turbo link

# Validate cache connectivity and measure round-trip latency
pnpm dlx turbo run build --dry=json
```

For non-interactive environments (CI/CD workers, container builds), link authentication non-interactively using environment flags:

```bash
export TURBO_TOKEN="vca_7392019482019482019482019482"
export TURBO_TEAM="team_enterprise_core"
pnpm exec turbo run build
```

### 1.2 Enterprise Self-Hosted Remote Cache: S3/Cloudflare R2 API Gateway

Organizations governed by strict data residency rules (SOC 2 Type II, HIPAA, ISO 27001) often forbid streaming build artifacts to third-party endpoints. In these scenarios, use an S3-compatible self-hosted HTTP remote cache proxy conforming to the Turborepo V8 API specification.

#### Production Docker Compose: Turborepo S3-Backed Cache Proxy

```yaml
# infrastructure/docker-compose.turbo-cache.yml
version: '3.8'

services:
  turbo-cache-node:
    image: ghcr.io/ducktors/turborepo-remote-cache:latest
    container_name: turbo_remote_cache
    restart: always
    ports:
      - "3000:3000"
    environment:
      NODE_ENV: production
      PORT: 3000
      STORAGE_PROVIDER: s3
      STORAGE_PATH: enterprise-turbo-artifacts
      AWS_REGION: us-east-1
      AWS_ENDPOINT: https://s3.us-east-1.amazonaws.com
      AWS_ACCESS_KEY_ID: ${AWS_ACCESS_KEY_ID}
      AWS_SECRET_ACCESS_KEY: ${AWS_SECRET_ACCESS_KEY}
      TURBO_TOKEN: ${TURBO_SERVER_AUTH_SECRET}
    healthcheck:
      test: ["CMD", "wget", "--no-verbose", "--tries=1", "--spider", "http://localhost:3000/healthz"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 5s
```

#### Client Configuration for Self-Hosted Remote Cache

To point both local developer environments and CI workers to the self-hosted cache gateway:

```bash
# Point Turborepo directly to the private artifact store
pnpm exec turbo run build \
  --api="https://cache.internal.infra.net" \
  --token="secret_bearer_token_string_here" \
  --team="enterprise-monorepo"
```

Alternatively, inject these parameters globally inside root `.env` or CI secret injectors:

```env
# .env.turbo
TURBO_API="https://cache.internal.infra.net"
TURBO_TOKEN="secret_bearer_token_string_here"
TURBO_TEAM="enterprise-monorepo"
```

---

## 2. GitHub Actions CI Matrix Pipeline with Layered Caching

Building, linting, and testing a 40-package monorepo sequentially exhausts CI minutes. This optimized pipeline features:
1. Turborepo cache layer (local/remote build outputs).
2. pnpm global content-addressable store caching across runs.
3. PR-level dynamic task matrix running strictly on affected projects (`--filter=...[origin/main]`).

```
GitHub Runner Workflow Engine
│
├── Layer 1: Setup pnpm (Package Manager Binary Cache)
│
├── Layer 2: Restore pnpm Store (~/Library/pnpm/store or ~/.local/share/pnpm/store)
│     │
│     ├── Cache Hit  ──> Skip network fetch, instant link
│     └── Cache Miss ──> Fetch missing tarballs from registry
│
├── Layer 3: Turborepo Local Artifact Storage (~/.cache/turbo)
│     │
│     └── Cache Hit  ──> Instant replay of outputs (dist/, .next/)
│
└── Execution Matrix (Parallel Execution)
      ├── [Matrix 1] Lint & Typecheck: Affected packages
      ├── [Matrix 2] Unit & Integration Tests: Affected packages
      └── [Matrix 3] Production Compilation: Affected packages
```

### Complete Production Workflow: `.github/workflows/ci.yml`

```yaml
name: CI Engine

on:
  push:
    branches:
      - main
  pull_request:
    branches:
      - main
    types: [opened, synchronize, reopened]

concurrency:
  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}
  cancel-in-progress: true

env:
  TURBO_TOKEN: ${{ secrets.TURBO_TOKEN }}
  TURBO_TEAM: ${{ vars.TURBO_TEAM }}
  TURBO_API: ${{ vars.TURBO_API }}
  TURBO_TELEMETRY_DISABLED: 1
  NODE_OPTIONS: "--max-old-space-size=6144"

jobs:
  validate:
    name: Lint, Typecheck & Test
    runs-on: ubuntu-latest
    timeout-minutes: 25
    strategy:
      fail-fast: false
      matrix:
        task:
          - lint
          - typecheck
          - test:unit
    steps:
      - name: Check Out Source
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Install Node.js
        uses: actions/setup-node@v4
        with:
          node-version: 20.11.1

      - name: Install pnpm
        uses: pnpm/action-setup@v3
        with:
          version: 8.15.4
          run_install: false

      - name: Get pnpm Store Directory
        id: pnpm-cache-dir
        shell: bash
        run: echo "STORE_PATH=$(pnpm store path --silent)" >> $GITHUB_OUTPUT

      - name: Mount pnpm Store Cache
        uses: actions/cache@v4
        with:
          path: ${{ steps.pnpm-cache-dir.outputs.STORE_PATH }}
          key: ${{ runner.os }}-pnpm-store-${{ hashFiles('**/pnpm-lock.yaml') }}
          restore-keys: |
            ${{ runner.os }}-pnpm-store-

      - name: Mount Turborepo Local Cache Backup
        if: env.TURBO_TOKEN == ''
        uses: actions/cache@v4
        with:
          path: .turbo
          key: ${{ runner.os }}-turbo-${{ github.sha }}
          restore-keys: |
            ${{ runner.os }}-turbo-

      - name: Install Workspace Dependencies
        run: pnpm install --frozen-lockfile --prefer-offline

      - name: Execute Validations
        if: github.event_name == 'pull_request'
        run: >
          pnpm exec turbo run ${{ matrix.task }}
          --filter=...[origin/${{ github.base_ref }}]
          --parallel

      - name: Execute Validations (Main Branch)
        if: github.event_name == 'push'
        run: >
          pnpm exec turbo run ${{ matrix.task }}
          --parallel

  build:
    name: Build Applications & Packages
    runs-on: ubuntu-latest
    timeout-minutes: 30
    needs: [validate]
    steps:
      - name: Check Out Source
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Install Node.js
        uses: actions/setup-node@v4
        with:
          node-version: 20.11.1

      - name: Install pnpm
        uses: pnpm/action-setup@v3
        with:
          version: 8.15.4
          run_install: false

      - name: Get pnpm Store Directory
        id: pnpm-cache-dir
        shell: bash
        run: echo "STORE_PATH=$(pnpm store path --silent)" >> $GITHUB_OUTPUT

      - name: Mount pnpm Store Cache
        uses: actions/cache@v4
        with:
          path: ${{ steps.pnpm-cache-dir.outputs.STORE_PATH }}
          key: ${{ runner.os }}-pnpm-store-${{ hashFiles('**/pnpm-lock.yaml') }}
          restore-keys: |
            ${{ runner.os }}-pnpm-store-

      - name: Install Workspace Dependencies
        run: pnpm install --frozen-lockfile --prefer-offline

      - name: Execute Affected Builds (PR)
        if: github.event_name == 'pull_request'
        run: >
          pnpm exec turbo run build
          --filter=...[origin/${{ github.base_ref }}]

      - name: Execute Full Workspace Build (Main)
        if: github.event_name == 'push'
        run: pnpm exec turbo run build
```

---

## 3. Automated SemVer Versioning and Publishing with Changesets

Managing version bumps, internal package dependency graphs, changelogs, and npm distribution manually leads to dependency deadlocks and version mismatches. `@changesets/cli` automates this entire lifecycle across your monorepo.

### 3.1 Workspace Changeset Configuration: `.changeset/config.json`

```json
{
  "$schema": "https://unpkg.com/@changesets/config@3.0.0/schema.json",
  "changelog": [
    "@changesets/changelog-github",
    { "repo": "enterprise-org/monorepo-core" }
  ],
  "commit": false,
  "fixed": [],
  "linked": [
    ["@enterprise/design-system", "@enterprise/tokens"],
    ["@enterprise/api-client", "@enterprise/auth-sdk"]
  ],
  "access": "restricted",
  "baseBranch": "main",
  "updateInternalDependencies": "patch",
  "ignore": [
    "@enterprise/docs",
    "@enterprise/e2e-tests",
    "@enterprise/web-portal",
    "@enterprise/admin-dashboard"
  ]
}
```

### 3.2 Developer Workspace Flow: Generating Changesets

When developers implement features within `packages/`, they add a changeset file directly to their branch before opening a PR:

```bash
# Non-interactive generation for automated tools / PR templates
pnpm exec changeset add --empty

# Interactive generation
pnpm exec changeset
# 1. Select packages to bump (e.g., @enterprise/ui, @enterprise/core)
# 2. Select version escalation: patch | minor | major
# 3. Enter markdown release notes
```

This creates a distinct declaration file under `.changeset/cyan-lions-dance.md`:

```markdown
---
"@enterprise/ui": minor
"@enterprise/core": patch
---

Added dynamic responsive variants to the `<DataGrid />` organism. Updated base theme tokens to support CSS Grid 2 spec.
```

### 3.3 CI Automated Release Pipeline: `.github/workflows/release.yml`

This workflow checks `main` for changesets. If changesets exist, it automatically opens or updates a persistent "Version Packages" Release PR. Once that PR is merged, it compiles artifacts, bumps versions, generates tags, and publishes packages to the registry.

```yaml
name: Release & Publish Automation

on:
  push:
    branches:
      - main

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: false

jobs:
  release:
    name: Process Releases
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - name: Check Out Source
        uses: actions/checkout@v4
        with:
          fetch-depth: 0
          token: ${{ secrets.BOT_GITHUB_TOKEN }}

      - name: Install Node.js
        uses: actions/setup-node@v4
        with:
          node-version: 20.11.1

      - name: Install pnpm
        uses: pnpm/action-setup@v3
        with:
          version: 8.15.4
          run_install: false

      - name: Get pnpm Store Directory
        id: pnpm-cache-dir
        shell: bash
        run: echo "STORE_PATH=$(pnpm store path --silent)" >> $GITHUB_OUTPUT

      - name: Mount pnpm Store Cache
        uses: actions/cache@v4
        with:
          path: ${{ steps.pnpm-cache-dir.outputs.STORE_PATH }}
          key: ${{ runner.os }}-pnpm-release-store-${{ hashFiles('**/pnpm-lock.yaml') }}
          restore-keys: |
            ${{ runner.os }}-pnpm-release-store-

      - name: Install Workspace Dependencies
        run: pnpm install --frozen-lockfile

      - name: Build All Distributed Packages
        run: pnpm exec turbo run build --filter="./packages/*"
        env:
          TURBO_TOKEN: ${{ secrets.TURBO_TOKEN }}
          TURBO_TEAM: ${{ vars.TURBO_TEAM }}

      - name: Create Version PR or Publish
        id: changesets
        uses: changesets/action@v1
        with:
          version: pnpm exec changeset version
          publish: pnpm exec changeset publish
          title: "chore(release): version packages and sync changelogs"
          commit: "chore(release): version packages [skip ci]"
        env:
          GITHUB_TOKEN: ${{ secrets.BOT_GITHUB_TOKEN }}
          NPM_TOKEN: ${{ secrets.NPM_AUTOMATION_TOKEN }}
          NODE_AUTH_TOKEN: ${{ secrets.NPM_AUTOMATION_TOKEN }}
```

---

## 4. Enterprise Prisma Multi-App Data Layer Architecture

Sharing database schemas across multiple applications (e.g., Next.js Frontend, NestJS GraphQL Gateway, Background Worker) requires centralizing Prisma to prevent drift and out-of-sync database clients.

```
                  packages/database (Central Hub)
                  ├── prisma/schema.prisma
                  ├── src/index.ts (Typed Singleton Exports)
                  └── migrations/
                           │
       +-------------------+-------------------+
       |                   |                   |
       v                   v                   v
apps/web-portal     apps/api-gateway    apps/worker-engine
 (Next.js SSR)       (NestJS/Fastify)     (BullMQ Runner)
```

### 4.1 Schema Package Structure: `packages/database`

```
packages/database/
├── package.json
├── tsconfig.json
├── prisma/
│   ├── schema.prisma
│   └── migrations/
└── src/
    ├── client.ts
    └── index.ts
```

#### `packages/database/package.json`

```json
{
  "name": "@enterprise/database",
  "version": "1.4.0",
  "private": true,
  "main": "./dist/index.js",
  "module": "./dist/index.mjs",
  "types": "./dist/index.d.ts",
  "files": [
    "dist",
    "prisma/schema.prisma"
  ],
  "scripts": {
    "build": "pnpm run generate && tsup src/index.ts --format cjs,esm --dts",
    "dev": "tsup src/index.ts --format cjs,esm --dts --watch",
    "clean": "rm -rf dist .turbo",
    "generate": "prisma generate",
    "migrate:dev": "prisma migrate dev",
    "migrate:deploy": "prisma migrate deploy",
    "db:seed": "tsx prisma/seed.ts"
  },
  "dependencies": {
    "@prisma/client": "^5.10.2"
  },
  "devDependencies": {
    "prisma": "^5.10.2",
    "tsup": "^8.0.2",
    "tsx": "^4.7.1",
    "typescript": "^5.3.3"
  }
}
```

#### Shared Database Client Singleton: `packages/database/src/client.ts`

Prevent connection pool exhaustion in serverless or hot-reloading development environments:

```typescript
import { PrismaClient } from '@prisma/client';

declare global {
  // Prevent multiple instances during Vite/Next.js HMR cycles
  var __globalPrismaClient: PrismaClient | undefined;
}

export const db =
  globalThis.__globalPrismaClient ??
  new PrismaClient({
    log:
      process.env.NODE_ENV === 'development'
        ? ['query', 'error', 'warn']
        : ['error'],
  });

if (process.env.NODE_ENV !== 'production') {
  globalThis.__globalPrismaClient = db;
}

export * from '@prisma/client';
```

#### Barrel Export: `packages/database/src/index.ts`

```typescript
export { db } from './client';
export * from './client';
```

### 4.2 Root `turbo.json` Integration for Database Dependencies

All downstream builds depend on generating the Prisma client first. Use explicit dependency graphs inside `turbo.json`:

```json
{
  "$schema": "https://turbo.build/schema.json",
  "globalDependencies": [
    "**/.env.*local",
    "tsconfig.json"
  ],
  "tasks": {
    "@enterprise/database#generate": {
      "cache": true,
      "inputs": ["prisma/schema.prisma"],
      "outputs": ["../../node_modules/.pnpm/@prisma+client*/**"]
    },
    "build": {
      "dependsOn": [
        "^build",
        "@enterprise/database#generate"
      ],
      "outputs": [
        "dist/**",
        ".next/**",
        "!.next/cache/**"
      ]
    },
    "test:unit": {
      "dependsOn": ["@enterprise/database#generate"],
      "inputs": ["src/**/*.tsx", "src/**/*.ts", "test/**/*.ts"]
    }
  }
}
```

### 4.3 Zero-Downtime Database Migration Pipeline

Never couple schema migrations directly to application startup (`prisma migrate deploy` should not run in app containers). Run migrations as an isolated pre-deployment job in CI/CD:

```yaml
# .github/workflows/deploy-migrations.yml
name: Production Migration Pipeline

on:
  push:
    branches:
      - main
    paths:
      - 'packages/database/prisma/**'

jobs:
  apply-migrations:
    name: Execute Safe Schema Migration
    runs-on: ubuntu-latest
    timeout-minutes: 10
    steps:
      - name: Check Out Source
        uses: actions/checkout@v4

      - name: Install Node.js
        uses: actions/setup-node@v4
        with:
          node-version: 20.11.1

      - name: Install pnpm
        uses: pnpm/action-setup@v3
        with:
          version: 8.15.4

      - name: Install Workspace Dependencies
        run: pnpm install --frozen-lockfile --filter=@enterprise/database...

      - name: Run Prisma Production Migrations
        env:
          DATABASE_URL: ${{ secrets.PROD_DATABASE_URL_DIRECT_CONNECTION }}
        run: pnpm --filter=@enterprise/database migrate:deploy
```

---

## 5. Architectural Case Study: Migrating a Fintech Platform to an Enterprise Monorepo

### 5.1 The Baseline Problem
A fintech engineering organization with 45 engineers maintained four distinct applications across three independent Git repositories:
- `pay-web`: Consumer Next.js dashboard
- `pay-admin`: Internal Next.js operations console
- `pay-api`: Core Node.js/NestJS transactional API
- `pay-shared-ui`: An externally published npm library

#### Key Metrics Prior to Migration:
* Average CI execution time: **22 minutes, 14 seconds** per branch.
* Shared design-system iteration cycle: **57 minutes** (PR -> Build -> NPM Publish -> Downstream PR -> App Deploy).
* Weekly broken release rates: **14.2%** due to internal API contract and TypeScript type drift.
* Monthly GitHub Actions runner spend: **$4,200**.

### 5.2 Target Migration Architecture

```
fintech-monorepo/
├── .github/workflows/
├── apps/
│   ├── consumer-web/          (Next.js App Router)
│   ├── internal-admin/        (Next.js App Router)
│   └── transactional-api/     (NestJS Framework)
├── packages/
│   ├── database/              (Prisma schema + client runtime)
│   ├── ui-system/             (Tailwind + Radix primitives)
│   ├── contracts/             (Zod input/output validation models)
│   ├── tsconfig/              (Base TypeScript configurations)
│   └── eslint-config/         (Linting presets)
├── pnpm-workspace.yaml
├── turbo.json
└── package.json
```

### 5.3 Step-by-Step Implementation Strategy

```
Phase 1: Repository Fusion 
   └── Preserve Git histories using `git subtree` or `git-filter-repo`.
Phase 2: Establish Workspace Tooling
   └── Set pnpm-workspace.yaml, root TypeScript base configurations, ESLint suites.
Phase 3: Centralize Core Contracts
   └── Extract Prisma schema and Zod validation models into `packages/contracts`.
Phase 4: Wire Build Pipeline
   └── Implement `turbo.json` dependency graph with strict remote caching.
Phase 5: Cut Over CI/CD
   └── Replace three independent CI pipelines with a unified matrix runner.
```

#### Step 1: Merging Git Repositories Preserving Full History

```bash
# Prepare fresh target repo
mkdir fintech-monorepo && cd fintech-monorepo
git init -b main
git commit --allow-empty -m "chore: initial monorepo root structure"

# Merge `pay-web` into `apps/consumer-web` preserving commits
git remote add origin-web https://github.com/fintech/pay-web.git
git fetch origin-web main
git merge -s ours --no-commit --allow-unrelated-histories origin-web/main
git read-tree --prefix=apps/consumer-web/ -u origin-web/main
git commit -m "feat(importer): consolidate pay-web into apps/consumer-web"
git remote remove origin-web

# Merge `pay-api` into `apps/transactional-api`
git remote add origin-api https://github.com/fintech/pay-api.git
git fetch origin-api main
git merge -s ours --no-commit --allow-unrelated-histories origin-api/main
git read-tree --prefix=apps/transactional-api/ -u origin-api/main
git commit -m "feat(importer): consolidate pay-api into apps/transactional-api"
git remote remove origin-api
```

#### Step 2: Unifying Data Contracts (`packages/contracts`)

Extract shared Zod types across apps to eliminate drift:

```typescript
// packages/contracts/src/transactions.ts
import { z } from 'zod';

export const TransferFundsSchema = z.object({
  sourceAccountId: z.string().uuid(),
  destinationAccountId: z.string().uuid(),
  amountCents: z.number().int().positive(),
  currency: z.enum(['USD', 'EUR', 'GBP']),
  idempotencyKey: z.string().min(16),
});

export type TransferFundsInput = z.infer<typeof TransferFundsSchema>;
```

#### Step 3: Consuming Contracts Directly in Apps

In the transactional API (`apps/transactional-api/src/transfers.controller.ts`):
```typescript
import { Controller, Post, Body, BadRequestException } from '@nestjs/common';
import { TransferFundsSchema, TransferFundsInput } from '@enterprise/contracts';

@Controller('transfers')
export class TransfersController {
  @Post()
  async executeTransfer(@Body() payload: unknown) {
    const parsed = TransferFundsSchema.safeParse(payload);
    if (!parsed.success) {
      throw new BadRequestException(parsed.error.flatten());
    }
    return this.process(parsed.data);
  }
  private process(data: TransferFundsInput) {
    /* transactional execution */
  }
}
```

In the consumer web app (`apps/consumer-web/actions/transfer.ts`):
```typescript
'use server';

import { TransferFundsSchema } from '@enterprise/contracts';

export async function submitTransferAction(formData: FormData) {
  const result = TransferFundsSchema.safeParse({
    sourceAccountId: formData.get('sourceAccountId'),
    destinationAccountId: formData.get('destinationAccountId'),
    amountCents: Number(formData.get('amountCents')),
    currency: formData.get('currency'),
    idempotencyKey: crypto.randomUUID(),
  });

  if (!result.success) {
    return { errors: result.error.flatten().fieldErrors };
  }

  const response = await fetch('https://api.internal/transfers', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(result.data),
  });

  return response.json();
}
```

### 5.4 Outcome Metrics (90 Days Post-Cutover)

| Metric | Pre-Monorepo Baseline | Post-Monorepo State | Differential |
| :--- | :--- | :--- | :--- |
| **CI Mean Time to Green** | 22m 14s | 3m 42s (cache hits) / 8m 10s (cold) | **-73.4%** |
| **Weekly Type/Contract Errors** | 14 incidents / month | 0 incidents / month | **-100%** |
| **Design System Propagation** | 57 minutes (4 manual PRs) | 0 minutes (instant via workspace linking) | **Instant** |
| **Monthly Compute Cost** | $4,200 | $1,150 | **-72.6%** |

---

## 6. Monorepo Diagnostic & Self-Healing Audit Checklist

Run this operational checklist and triage table whenever dependency cycles, lockfile drifts, or cache poisoning events occur.

### 6.1 Diagnostic Script: Workspace Integrity Verifier

Add this audit verification script to your monorepo tooling:

```bash
#!/usr/bin/env bash
# scripts/monorepo-audit.sh
set -eo pipefail

echo "==> Step 1: Checking for Phantom Dependencies..."
pnpm dlx check-dependency-version-consistency .

echo "==> Step 2: Validating Strict Workspace Protocol Constraints..."
MISCONFIGS=$(grep -rn "\"dependencies\":" apps/ packages/ --include="package.json" -A 10 | grep -E "\"@enterprise/.*\": \"[^workspace:\*]" || true)

if [ -n "$MISCONFIGS" ]; then
  echo "CRITICAL: Direct npm versions detected instead of 'workspace:*' protocol:"
  echo "$MISCONFIGS"
  exit 1
else
  echo "PASS: All workspace packages are properly bound."
fi

echo "==> Step 3: Validating Remote Cache Hashing Stability..."
pnpm exec turbo run build --dry=json > .turbo-run.json
DIVERGENT_HASHES=$(jq '.tasks[] | select(.cache.status == "MISS") | .taskId' .turbo-run.json)

if [ -n "$DIVERGENT_HASHES" ]; then
  echo "INFO: The following builds have cache misses under current conditions:"
  echo "$DIVERGENT_HASHES"
else
  echo "PASS: Remote cache matches run outputs."
fi
rm -f .turbo-run.json

echo "==> Monorepo health audit passed successfully."
```

### 6.2 Troubleshooting & Failure Mitigation Runbook

| Incident Profile | Diagnostic Signal | Root Cause | Immediate Mitigation Command |
| :--- | :--- | :--- | :--- |
| **Cache Miss Storm** | Every task shows `CACHE MISS` in CI despite no code changes. | Volatile inputs configured in `turbo.json` (e.g., dynamic timestamps, unignored log files, root `.env` updates). | Inspect task inputs in `turbo.json`. Run `turbo run <task> --summarize` and compare JSON summaries between runs using `diff`. |
| **Phantom Dependencies** | Code imports a package successfully locally, but fails inside Docker/CI with `MODULE_NOT_FOUND`. | The dependency is installed in root `node_modules` instead of the explicit package-level `package.json`. | Add `shamefully-hoist=false` to `.npmrc`. Run `pnpm --filter <app-name> add <missing-pkg>`. |
| **Stale Prisma Client Types** | TS compile error: Property does not exist on type `PrismaClient`. | Client generated in root `.pnpm` folder does not match local engine cache. | Run `pnpm --filter @enterprise/database run generate` and restart TypeScript Language Server (`Cmd+Shift+P` -> Restart TS Server). |
| **pnpm Lockfile Conflict** | `ERR_PNPM_LOCKFILE_CONFIG_MISMATCH` during `pnpm install --frozen-lockfile`. | Developer manually modified `package.json` or merged Git branches with conflicting lockfile resolutions. | Run `pnpm install --no-frozen-lockfile` locally, commit the updated `pnpm-lock.yaml`, then re-trigger CI. |
| **Out of Memory (OOM) Kill** | Process terminated: `Exit code 137` on runner. | Parallel Typechecking/Building consumes all V8 heap memory (Node default 4GB). | Export `NODE_OPTIONS="--max-old-space-size=6144"` in workflow `env` and add `--concurrency=50%` to `turbo run`. |
| **Cyclic Dependency Block** | `ERROR: Cyclic dependency detected between packages.` | Package A imports Package B, while Package B imports Package A (directly or transitively). | Run `pnpm dlx madge --circular --extensions ts,tsx packages/` to trace and isolate the circular link. |

### 6.3 Monorepo Maintenance Cadence

- **Daily (Automated)**:
  - CI Matrix checks build, lint, and test validation on all affected components.
  - Changeset bot consolidates open version declarations into the persistent Release PR.
- **Weekly**:
  - Run `pnpm update --interactive --latest` on shared tooling dependencies (TypeScript, ESLint, Prettier).
  - Clean out dead Turborepo remote cache keys older than 30 days via S3 lifecycle policies.
- **Monthly**:
