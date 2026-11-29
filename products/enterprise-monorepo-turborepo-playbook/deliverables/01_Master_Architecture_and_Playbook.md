# Module 1: Complete Architecture & Core Playbook

## 1. Enterprise Monorepo Topology

Scaling full-stack TypeScript architectures across multi-team organizations requires explicit layer isolation. Uncontrolled inter-package imports lead to circular dependencies, leaky domain abstractions, and catastrophic cache invalidation cascades.

The reference topology below organizes code into four tiers: **Applications** (`apps/`), **Domain Packages** (`packages/features/`), **Platform Packages** (`packages/platform/`), and **Tooling Configurations** (`tooling/`).

```
acme-monorepo/
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── release.yml
├── apps/
│   ├── api/                     # Fastify / Node.js backend runtime
│   │   ├── src/
│   │   │   ├── routes/
│   │   │   └── server.ts
│   │   ├── package.json
│   │   ├── tsconfig.json
│   │   └── Dockerfile
│   ├── web/                     # Customer-facing Next.js application
│   │   ├── app/
│   │   ├── public/
│   │   ├── next.config.mjs
│   │   ├── package.json
│   │   └── tsconfig.json
│   └── admin/                   # Vite + React Operations Dashboard
│       ├── src/
│       ├── index.html
│       ├── package.json
│       ├── tsconfig.json
│       └── vite.config.ts
├── packages/
│   ├── features/                # Domain-driven internal libraries
│   │   ├── auth/                # Session validation, RBAC, OAuth adapters
│   │   │   ├── src/
│   │   │   │   ├── index.ts
│   │   │   │   ├── middleware.ts
│   │   │   │   └── rbac.ts
│   │   │   ├── package.json
│   │   │   └── tsconfig.json
│   │   ├── billing/             # Stripe integrations and entitlement checks
│   │   │   ├── src/
│   │   │   │   ├── index.ts
│   │   │   │   └── stripe.ts
│   │   │   ├── package.json
│   │   │   └── tsconfig.json
│   │   └── notifications/       # Email (Resend) and SMS workflows
│   │       ├── src/
│   │       ├── package.json
│   │       └── tsconfig.json
│   └── platform/                # Low-level primitives (agnostic to business rules)
│       ├── database/            # Prisma/Drizzle schema, migrations, client
│       │   ├── prisma/
│       │   │   └── schema.prisma
│       │   ├── src/
│       │   │   ├── client.ts
│       │   │   └── index.ts
│       │   ├── package.json
│       │   └── tsconfig.json
│       ├── ui/                  # Shared component system (Tailwind + Radix)
│       │   ├── src/
│       │   │   ├── components/
│       │   │   │   ├── button.tsx
│       │   │   │   └── dialog.tsx
│       │   │   └── index.ts
│       │   ├── package.json
│       │   └── tsconfig.json
│       ├── analytics/           # PostHog/Segment telemetry wrapper
│       │   ├── src/
│       │   │   └── index.ts
│       │   ├── package.json
│       │   └── tsconfig.json
│       └── logger/              # Structured logging (Pino)
│           ├── src/
│           │   └── index.ts
│           ├── package.json
│           └── tsconfig.json
├── tooling/
│   ├── eslint-config/           # Custom boundary & style rules
│   │   ├── base.js
│   │   ├── next.js
│   │   ├── react.js
│   │   └── package.json
│   ├── tailwind-config/         # Shared design tokens & plugin config
│   │   ├── tailwind.config.ts
│   │   └── package.json
│   ├── typescript-config/       # Base tsconfig extensions
│   │   ├── base.json
│   │   ├── nextjs.json
│   │   ├── react-library.json
│   │   ├── node-library.json
│   │   └── package.json
│   └── vitest-config/           # Shared unit/integration test runner configs
│       ├── base.ts
│       └── package.json
├── .editorconfig
├── .gitignore
├── .npmrc
├── package.json
├── pnpm-lock.yaml
├── pnpm-workspace.yaml
└── turbo.json
```

---

## 2. Dependency Boundary Governance

Unconstrained workspace dependencies create cyclical graph topologies, bloat deployment binaries, and invalidate Turborepo cache targets prematurely. To enforce separation of concerns, workspace dependencies must follow strict unidirectional hierarchy:

```
[Applications (apps/*)]
       │
       ▼
[Domain Packages (packages/features/*)]
       │
       ▼
[Platform Packages (packages/platform/*)]
       │
       ▼
[Tooling & Configs (tooling/*)]
```

### 2.1 Workspace Dependency Matrix

| Requiring Layer | May Import From... | Prohibited From Importing... |
| :--- | :--- | :--- |
| **`apps/*`** | `packages/features/*`, `packages/platform/*`, `tooling/*` | Other apps (`apps/*`) |
| **`packages/features/*`** | Peer `features/*` (read-only interfaces), `packages/platform/*`, `tooling/*` | `apps/*` |
| **`packages/platform/*`** | Peer `packages/platform/*` (utilities only), `tooling/*` | `apps/*`, `packages/features/*` |
| **`tooling/*`** | External devDependencies only | `apps/*`, `packages/features/*`, `packages/platform/*` |

### 2.2 ESLint Boundary Enforcement

Install `eslint-plugin-import` and configure boundary restrictions inside `tooling/eslint-config/base.js` to block invalid import vectors at development and lint phases.

```javascript
// tooling/eslint-config/base.js
module.exports = {
  parser: "@typescript-eslint/parser",
  plugins: ["@typescript-eslint", "import"],
  extends: [
    "eslint:recommended",
    "plugin:@typescript-eslint/recommended",
    "turbo",
    "prettier"
  ],
  rules: {
    "no-console": ["warn", { allow: ["warn", "error"] }],
    "@typescript-eslint/explicit-function-return-type": "off",
    "@typescript-eslint/no-unused-vars": [
      "error",
      { argsIgnorePattern: "^_", varsIgnorePattern: "^_" }
    ],
    "import/no-restricted-paths": [
      "error",
      {
        zones: [
          // Platform packages cannot import from Features or Apps
          {
            target: "./packages/platform/**/*",
            from: "./packages/features/**/*",
            message: "Boundary Violation: Platform modules cannot depend on Feature modules."
          },
          {
            target: "./packages/platform/**/*",
            from: "./apps/**/*",
            message: "Boundary Violation: Platform modules cannot depend on Applications."
          },
          // Feature packages cannot import from Apps
          {
            target: "./packages/features/**/*",
            from: "./apps/**/*",
            message: "Boundary Violation: Feature modules cannot depend on Applications."
          },
          // Tooling cannot import from runtime code
          {
            target: "./tooling/**/*",
            from: "./packages/**/*",
            message: "Boundary Violation: Tooling configurations cannot depend on runtime modules."
          },
          {
            target: "./tooling/**/*",
            from: "./apps/**/*",
            message: "Boundary Violation: Tooling configurations cannot depend on runtime modules."
          }
        ]
      }
    ]
  }
};
```

---

## 3. Internal vs. External Packaging Strategy

To maximize CI velocity and eliminate compile overhead during local development, avoid bundling internal shared libraries ahead of time. Use **Just-in-Time (JIT) Transpilation** for internal packages and reserve **Ahead-of-Time (AOT) Bundling** strictly for deployable, standalone artifacts.

### 3.1 Architecture Trade-Offs

| Attribute | JIT (Direct Source Consumption) | AOT (Pre-compiled via `tsup`/`esbuild`) |
| :--- | :--- | :--- |
| **Local Dev Experience** | Instant updates via HMR; zero build watcher requirements. | Requires background build watchers; prone to out-of-sync cache. |
| **Pipeline Cache Footprint** | Extremely light; caching is managed per application boundary. | Heavy; intermediate artifacts (`dist/`) must be persisted and fetched. |
| **Package Exports Target** | Directly targets `src/index.ts`. | Targets `dist/index.cjs`, `dist/index.mjs`, `dist/index.d.ts`. |
| **Standard Use Case** | Monorepo-internal UI packages, validation schemas, utility libs. | Public NPM packages, third-party distribution, CLI binaries. |

### 3.2 JIT Implementation: `@acme/ui`

Internal React/TypeScript packages do not run a build step. The consuming app's bundler (Next.js SWC, Vite esbuild) compiles them directly from raw source.

#### `packages/platform/ui/package.json`
```json
{
  "name": "@acme/ui",
  "version": "0.0.0",
  "private": true,
  "sideEffects": false,
  "exports": {
    ".": "./src/index.ts",
    "./components/*": "./src/components/*.tsx"
  },
  "scripts": {
    "lint": "eslint . --max-warnings 0",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@radix-ui/react-dialog": "^1.0.5",
    "@radix-ui/react-slot": "^1.0.2",
    "clsx": "^2.1.0",
    "tailwind-merge": "^2.2.1"
  },
  "devDependencies": {
    "@acme/eslint-config": "workspace:*",
    "@acme/tailwind-config": "workspace:*",
    "@acme/typescript-config": "workspace:*",
    "@types/react": "^18.2.65",
    "@types/react-dom": "^18.2.22",
    "react": "^18.2.0",
    "typescript": "^5.4.2"
  },
  "peerDependencies": {
    "react": "^18.2.0"
  }
}
```

#### `packages/platform/ui/tsconfig.json`
```json
{
  "extends": "@acme/typescript-config/react-library.json",
  "compilerOptions": {
    "rootDir": "src",
    "outDir": "dist"
  },
  "include": ["src"]
}
```

#### Next.js Consumer Integration (`apps/web/next.config.mjs`)
Consuming packages via raw source in Next.js requires enabling the `transpilePackages` directive to pass non-compiled dependencies through the SWC compilation pipeline:

```javascript
/** @type {import('next').NextConfig} */
const nextConfig = {
  reactStrictMode: true,
  transpilePackages: [
    "@acme/ui",
    "@acme/auth",
    "@acme/billing",
    "@acme/analytics",
    "@acme/logger"
  ],
  experimental: {
    typedRoutes: true
  }
};

export default nextConfig;
```

### 3.3 AOT Implementation: `@acme/database`

For packages reliant on complex code generation (e.g., Prisma Engine, Native C bindings) or external tools outside the app bundler scope, employ AOT compilation using `tsup`.

#### `packages/platform/database/package.json`
```json
{
  "name": "@acme/database",
  "version": "0.0.0",
  "private": true,
  "main": "./dist/index.cjs",
  "module": "./dist/index.mjs",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "types": "./dist/index.d.ts",
      "import": "./dist/index.mjs",
      "require": "./dist/index.cjs"
    }
  },
  "scripts": {
    "build": "tsup src/index.ts --format cjs,esm --dts",
    "dev": "tsup src/index.ts --format cjs,esm --dts --watch",
    "clean": "rm -rf dist .turbo",
    "lint": "eslint . --max-warnings 0",
    "typecheck": "tsc --noEmit",
    "db:generate": "prisma generate",
    "db:push": "prisma db push"
  },
  "dependencies": {
    "@prisma/client": "^5.11.0"
  },
  "devDependencies": {
    "@acme/eslint-config": "workspace:*",
    "@acme/typescript-config": "workspace:*",
    "prisma": "^5.11.0",
    "tsup": "^8.0.2",
    "typescript": "^5.4.2"
  }
}
```

---

## 4. Root Configuration Manifests

The foundational layer guarantees package hoisting safety, engine immutability across operator systems, and workspace pathing.

### 4.1 `pnpm-workspace.yaml`
```yaml
packages:
  - "apps/*"
  - "packages/features/*"
  - "packages/platform/*"
  - "tooling/*"
```

### 4.2 `.npmrc`
```ini
# Strict Dependency Isolation & Determinism
engine-strict=true
auto-install-peers=true
strict-peer-dependencies=false
resolve-peers-from-workspace-root=true

# Hoisting Mechanics
# Prevents phantom imports by locking unresolved node_modules resolution
shamefully-hoist=false
hoist-pattern[]=*eslint*
hoist-pattern[]=*prettier*
hoist-pattern[]=@prisma/*

# Network, Concurrency & Cache Retries
fetch-retries=5
fetch-retry-factor=2
fetch-retry-mintimeout=10000
fetch-retry-maxtimeout=60000
network-concurrency=16
prefer-frozen-lockfile=true

# Security Configuration
audit=false
fund=false
```

### 4.3 Root `package.json`
```json
{
  "name": "acme-monorepo",
  "version": "0.0.0",
  "private": true,
  "packageManager": "pnpm@9.1.0",
  "engines": {
    "node": ">=20.10.0",
    "pnpm": ">=9.0.0"
  },
  "scripts": {
    "build": "turbo run build",
    "dev": "turbo run dev --parallel",
    "lint": "turbo run lint",
    "typecheck": "turbo run typecheck",
    "test": "turbo run test",
    "test:coverage": "turbo run test -- --coverage",
    "clean": "turbo run clean && rm -rf node_modules",
    "format": "prettier --write \"**/*.{ts,tsx,md,json}\" --ignore-path .gitignore"
  },
  "devDependencies": {
    "@turbo/gen": "^1.13.0",
    "prettier": "^3.2.5",
    "turbo": "^1.13.0",
    "typescript": "^5.4.2"
  }
}
```

---

## 5. Shared Tooling Packages

Shared configs should live inside the workspace rather than being distributed via an external NPM registry.

### 5.1 Root Shared TypeScript Configuration

#### `tooling/typescript-config/package.json`
```json
{
  "name": "@acme/typescript-config",
  "version": "0.0.0",
  "private": true,
  "files": [
    "base.json",
    "nextjs.json",
    "react-library.json",
    "node-library.json"
  ]
}
```

#### `tooling/typescript-config/base.json`
```json
{
  "$schema": "https://json.schemastore.org/tsconfig",
  "display": "Base",
  "compilerOptions": {
    "target": "ES2022",
    "lib": ["ES2022"],
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "resolveJsonModule": true,
    "strict": true,
    "strictNullChecks": true,
    "noImplicitAny": true,
    "strictBindCallApply": true,
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true,
    "noUncheckedIndexedAccess": true,
    "noUnusedLocals": true,
    "noUnusedParameters": true,
    "allowSyntheticDefaultImports": true,
    "esModuleInterop": true,
    "skipLibCheck": true
  },
  "exclude": ["node_modules", "dist", ".turbo"]
}
```

#### `tooling/typescript-config/react-library.json`
```json
{
  "$schema": "https://json.schemastore.org/tsconfig",
  "display": "React Library",
  "extends": "./base.json",
  "compilerOptions": {
    "lib": ["ES2022", "DOM", "DOM.Iterable"],
    "module": "ESNext",
    "moduleResolution": "Bundler",
    "jsx": "react-jsx"
  }
}
```

---

## 6. Turborepo Orchestration Engine (`turbo.json`)

`turbo.json` coordinates package task execution, build graphs, and remote output caching. This configuration relies on the **Schema v2** specification.

```json
{
  "$schema": "https://turbo.build/schema.json",
  "globalDependencies": [
    "**/.env.*local",
    "tsconfig.json",
    "tooling/typescript-config/**/*.json"
  ],
  "globalEnv": [
    "NODE_ENV",
    "CI",
    "VERCEL",
    "VERCEL_ENV",
    "PORT"
  ],
  "tasks": {
    "topo": {
      "dependsOn": ["^topo"]
    },
    "db:generate": {
      "cache": true,
      "inputs": ["prisma/schema.prisma"],
      "outputs": ["node_modules/.prisma/**", "src/generated/**"]
    },
    "build": {
      "dependsOn": ["^build", "^db:generate"],
      "inputs": [
        "src/**",
        "app/**",
        "public/**",
        "package.json",
        "tsconfig.json",
        "next.config.*",
        "vite.config.*"
      ],
      "outputs": [
        ".next/**",
        "!.next/cache/**",
        "dist/**",
        "build/**"
      ],
      "env": [
        "NEXT_PUBLIC_APP_URL",
        "NEXT_PUBLIC_API_URL",
        "NEXT_PUBLIC_STRIPE_KEY",
        "DATABASE_URL"
      ]
    },
    "dev": {
      "dependsOn": ["^db:generate"],
      "cache": false,
      "persistent": true
    },
    "typecheck": {
      "dependsOn": ["^db:generate"],
      "inputs": [
        "**/*.ts",
        "**/*.tsx",
        "tsconfig.json",
        "package.json"
      ],
      "outputs": []
    },
    "lint": {
      "dependsOn": ["^topo"],
      "inputs": [
        "**/*.ts",
        "**/*.tsx",
        "**/*.js",
        "**/*.mjs",
        "**/*.json",
        ".eslintrc*",
        "package.json"
      ],
      "outputs": []
    },
    "test": {
      "dependsOn": ["^build"],
      "inputs": [
        "src/**",
        "test/**",
        "**/*.test.ts",
        "**/*.test.tsx",
        "vite.config.*"
      ],
      "outputs": ["coverage/**"],
      "env": ["TEST_DATABASE_URL"]
    },
    "clean": {
      "cache": false
    }
  }
}
```

### 6.1 Critical Engine Mechanism Breakdown

1. **`dependsOn: ["^build"]` (Topological Execution)**: The carat (`^`) explicitly instructs Turborepo that the upstream dependencies in the workspace topological graph must resolve their `build` tasks *before* the dependent execution context begins.
2. **Negative Output Exclusions (`!.next/cache/**`)**: Next.js maintains internal incremental file caches in `.next/cache`. If Turborepo packages this entire directory, cache tarballs scale up into hundreds of megabytes, causing downstream network latency during remote artifact transport. Storing only compiled artifacts guarantees slim bundles.
3. **Strict Boundary Scoping (`inputs`)**: By default, Turborepo invalidates execution fingerprints if any file inside the workspace package root changes. Declaring precise arrays within `inputs` isolates cache keys to semantic changes—modifying a package's `README.md` will never invalidate a `build` or `test` cache target.

---

## 7. Operational Governance & Day-2 Execution Playbook

### 7.1 New Package Instantiation Protocol

When generating a new internal package, follow this operational sequence to prevent cache topology fragmentation:

```
[Create Directory Structure]
       │
       ▼
[Inject Normalized package.json (Name scoped under @acme/)]
       │
       ▼
[Extend Shared @acme/typescript-config]
       │
       ▼
[Append Local tsconfig Reference to Monorepo Root]
       │
       ▼
[Execute: pnpm install]
       │
       ▼
[Execute Verification: pnpm turbo run typecheck lint]
```

### 7.2 Cyclic Dependency Resolution Checklist

When Turborepo reports a cyclic dependency graph (`Circular dependency detected: pkgA -> pkgB -> pkgA`), apply this step-by-step resolution flow:

```markdown
### Cyclic Remediation Checklist

- [ ] **Step 1: Identify Intersection Node**
  Run `pnpm ls --depth 3 --filter <package-name>` to identify reciprocal inclusions.

- [ ] **Step 2: Abstract Shared Contracts**
  If `packages/features/auth` and `packages/platform/database` depend on each other's types, extract shared models into an intermediary library: `packages/platform/types`.

- [ ] **Step 3: Invert Application Dependencies via Dynamic Injection**
  Where shared libraries require dynamic initialization from an application context (e.g., passing a configured database client to an authentication service), decouple direct imports:
  
  ```typescript
  // DO NOT DO THIS (Tight Couplings across domains):
  // packages/features/auth/src/session.ts
  import { db } from "@acme/database"; // Leaks structural instance

  // PREFERRED: Dependency Injection Pattern
  // packages/features/auth/src/session.ts
  export interface SessionClient {
    findUser(id: string): Promise<User | null>;
  }

  export function createAuthManager(client: SessionClient) {
    return {
      validate: (id: string) => client.findUser(id)
    };
  }
  ```

- [ ] **Step 4: Update Workspace References**
  Refactor consumer package dependencies to use the newly isolated boundary contract.

- [ ] **Step 5: Validate Clean Graph Topology**
  Execute the deterministic build graph validation:
  ```bash
  pnpm turbo run build --graph=graph.png
  ```
```

---

## 8. CI Pipeline Cache Strategy: Zero Build Drift

To achieve sub-60-second CI execution times across massive monorepos, use this hardened GitHub Actions workflow template. It combines Turborepo Remote Caching with aggressive pnpm store isolation.

```yaml
# .github/workflows/ci.yml
name: Monorepo Continuous Integration

on:
  push:
    branches: [main]
  pull_request:
    types: [opened, synchronize, reopened]

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

env:
  TURBO_TOKEN: ${{ secrets.TURBO_TOKEN }}
  TURBO_TEAM: ${{ vars.TURBO_TEAM }}
  NODE_VERSION: 20.11.0
  PNPM_VERSION: 9.1.0

jobs:
  validate:
    name: Typecheck, Lint & Test
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code Pipeline
        uses: actions/checkout@v4
        with:
          fetch-depth: 2

      - name: Setup Corepack Engine
        run: |
          corepack enable
          corepack prepare pnpm@${{ env.PNPM_VERSION }} --activate

      - name: Setup Node.js Runtime
        uses: actions/setup-node@v4
        with:
          node-version: ${{ env.NODE_VERSION }}

      - name: Fetch pnpm Store Directory Path
        id: pnpm-install-cache
        shell: bash
        run: |
          echo "STORE_PATH=$(pnpm store path --silent)" >> $GITHUB_OUTPUT

      - name: Initialize pnpm Cache Orchestration
        uses: actions/cache@v4
        with:
          path: ${{ steps.pnpm-install-cache.outputs.STORE_PATH }}
          key: ${{ runner.os }}-pnpm-store-${{ hashFiles('**/pnpm-lock.yaml') }}
          restore-keys: |
            ${{ runner.os }}-pnpm-store-

      - name: Deterministic Install Workspace Dependencies
        run: pnpm install --frozen-lockfile --prefer-offline

      - name: Turborepo Task Execution Pipeline
        run: |
          pnpm turbo run lint typecheck test --filter=...[origin/main]

      - name: Build Deployable Artifacts
        run: |
          pnpm turbo run build --filter=...[origin/main]
```

This workflow ensures PR runs only execute work for changed packages and their dependents (`--filter=...[origin/main]`), pulling unchanged build artifacts directly from the Turborepo cache. Unchanged tasks execute in milliseconds.
