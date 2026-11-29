# Module 2: Ready-to-Use Templates, Prompts & Configurations

This module delivers drop-in, zero-placeholder configurations for high-velocity enterprise monorepos. Every file below is configured for strict dependency boundary enforcement, optimal Turborepo remote caching, deterministic pnpm workspace resolution, and production containerization.

---

## 1. Root Orchestration & Workspace Configuration

### 1.1 `pnpm-workspace.yaml`
Controls boundary resolution across applications, internal infrastructure packages, shared UI components, and microservices.

```yaml
packages:
  # User-facing applications
  - 'apps/*'
  # Shared runtime libraries, UI systems, and business domain engines
  - 'packages/*'
  # Tooling, configuration packages, and build plugins
  - 'tooling/*'
  # Backend services, background workers, and lambdas
  - 'services/*'
```

### 1.2 Production-Grade `.npmrc`
Enforces dependency isolation, prevents phantom dependencies via strict symlinks, locks node engines, and eliminates peer dependency resolution ambiguity.

```ini
# Dependency Isolation & Symlink Structure
hoist=true
hoist-pattern[]=*eslint*
hoist-pattern[]=*prettier*
hoist-pattern[]=@types*
shamefully-hoist=false
symlink=true
enable-modules-dir=true

# Peer Dependencies Handling
auto-install-peers=true
dedupe-peer-dependents=true
strict-peer-dependencies=true

# Engine & Lockfile Enforcement
engine-strict=true
frozen-lockfile=true
prefer-frozen-lockfile=true

# Cache and Network Optimization
fetch-retries=5
fetch-retry-factor=2
fetch-retry-mintimeout=10000
fetch-retry-maxtimeout=60000
network-concurrency=16
child-concurrency=8

# Resolution Guardrails
resolution-mode=highest
link-workspace-packages=deep
save-workspace-protocol=rolling
```

### 1.3 Root `package.json`
Declares global development scripts, exact tool versions via Corepack, and strict workspace management boundaries.

```json
{
  "name": "@enterprise/monorepo-root",
  "version": "0.0.0",
  "private": true,
  "description": "Enterprise monorepo workspace engine",
  "packageManager": "pnpm@9.15.0",
  "engines": {
    "node": ">=20.18.0",
    "pnpm": ">=9.15.0"
  },
  "scripts": {
    "build": "turbo run build",
    "dev": "turbo run dev --parallel",
    "lint": "turbo run lint",
    "lint:fix": "turbo run lint:fix",
    "typecheck": "turbo run typecheck",
    "test": "turbo run test",
    "test:coverage": "turbo run test:coverage -- --coverage",
    "clean": "turbo run clean && rimraf node_modules",
    "format": "biome format --write .",
    "format:check": "biome format .",
    "check": "biome check --write .",
    "audit:deps": "pnpm audit --audit-level high",
    "prepare": "husky"
  },
  "devDependencies": {
    "@biomejs/biome": "1.9.4",
    "husky": "9.1.7",
    "lint-staged": "15.2.11",
    "rimraf": "6.0.1",
    "turbo": "2.3.3",
    "typescript": "5.7.2"
  }
}
```

---

## 2. Turborepo Task Topologies (`turbo.json`)

This pipeline architecture features explicit input hashing, environment variable boundary locks, cross-workspace output caching, and topological execution guarantees.

```json
{
  "$schema": "https://turbo.build/schema.json",
  "ui": "tui",
  "globalDependencies": [
    "**/.env.*local",
    "tsconfig.json",
    "biome.json"
  ],
  "globalEnv": [
    "NODE_ENV",
    "CI",
    "VERCEL",
    "PORT"
  ],
  "tasks": {
    "topo": {
      "dependsOn": ["^topo"]
    },
    "build": {
      "dependsOn": ["^build"],
      "inputs": [
        "$TURBO_DEFAULT$",
        ".env.production",
        ".env.local"
      ],
      "outputs": [
        ".next/**",
        "!.next/cache/**",
        "dist/**",
        "build/**",
        ".output/**"
      ],
      "env": [
        "NEXT_PUBLIC_API_URL",
        "NEXT_PUBLIC_APP_ENV",
        "DATABASE_URL",
        "SESSION_SECRET"
      ]
    },
    "dev": {
      "cache": false,
      "persistent": true
    },
    "test": {
      "dependsOn": ["^build"],
      "inputs": [
        "$TURBO_DEFAULT$",
        "vitest.config.ts",
        "tests/**"
      ],
      "outputs": [
        "coverage/**"
      ]
    },
    "test:coverage": {
      "dependsOn": ["^build"],
      "inputs": [
        "$TURBO_DEFAULT$",
        "vitest.config.ts",
        "tests/**"
      ],
      "outputs": [
        "coverage/**"
      ]
    },
    "typecheck": {
      "dependsOn": ["^build"],
      "inputs": [
        "$TURBO_DEFAULT$",
        "tsconfig.json",
        "../../tooling/typescript-config/*.json"
      ],
      "outputs": []
    },
    "lint": {
      "inputs": [
        "$TURBO_DEFAULT$",
        "biome.json"
      ],
      "outputs": []
    },
    "lint:fix": {
      "inputs": [
        "$TURBO_DEFAULT$",
        "biome.json"
      ],
      "outputs": [],
      "cache": false
    },
    "db:generate": {
      "cache": false
    },
    "db:migrate": {
      "cache": false,
      "inputs": [
        "prisma/schema.prisma",
        "migrations/**"
      ]
    },
    "clean": {
      "cache": false
    }
  }
}
```

---

## 3. Strict TypeScript Configuration Matrix

Modern enterprise setups should avoid compiling internal code twice. The configurations below leverage TypeScript's modern features (`NodeNext`, Project References, declaration emitting, and `verbatimModuleSyntax`).

### 3.1 `tooling/typescript-config/package.json`
Exposes configurations via standard subpath package exports.

```json
{
  "name": "@enterprise/typescript-config",
  "version": "0.1.0",
  "private": true,
  "files": [
    "base.json",
    "nextjs.json",
    "node.json",
    "react-library.json"
  ]
}
```

### 3.2 `tooling/typescript-config/base.json`
Base configuration enforcing standard TypeScript safety and modern module syntax.

```json
{
  "$schema": "https://json.schemastore.org/tsconfig",
  "compilerOptions": {
    "strict": true,
    "target": "ES2022",
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "allowJs": false,
    "checkJs": false,
    "skipLibCheck": true,
    "declaration": true,
    "declarationMap": true,
    "sourceMap": true,
    "verbatimModuleSyntax": true,
    "isolatedModules": true,
    "esModuleInterop": false,
    "forceConsistentCasingInFileNames": true,
    "strictNullChecks": true,
    "noImplicitAny": true,
    "noImplicitReturns": true,
    "noFallthroughCasesInSwitch": true,
    "noUncheckedIndexedAccess": true,
    "noUnusedLocals": true,
    "noUnusedParameters": true,
    "useDefineForClassFields": true
  }
}
```

### 3.3 `tooling/typescript-config/nextjs.json`
Tailored for Next.js App Router applications with JSX compilation handled by the Next.js runtime compiler.

```json
{
  "$schema": "https://json.schemastore.org/tsconfig",
  "extends": "./base.json",
  "compilerOptions": {
    "target": "ES2022",
    "module": "Preserve",
    "moduleResolution": "Bundler",
    "jsx": "preserve",
    "lib": ["DOM", "DOM.Iterable", "ES2022"],
    "plugins": [
      {
        "name": "next"
      }
    ],
    "incremental": true,
    "resolveJsonModule": true
  },
  "exclude": ["node_modules"]
}
```

### 3.4 `tooling/typescript-config/node.json`
Optimized for Node.js backend microservices, workers, or serverless execution contexts.

```json
{
  "$schema": "https://json.schemastore.org/tsconfig",
  "extends": "./base.json",
  "compilerOptions": {
    "target": "ES2022",
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "lib": ["ES2022"],
    "outDir": "./dist",
    "rootDir": "./src"
  },
  "include": ["src/**/*"],
  "exclude": ["node_modules", "dist", "**/*.spec.ts", "**/*.test.ts"]
}
```

### 3.5 `tooling/typescript-config/react-library.json`
Configures internal React design system libraries consumed directly by Next.js or Vite frontends.

```json
{
  "$schema": "https://json.schemastore.org/tsconfig",
  "extends": "./base.json",
  "compilerOptions": {
    "target": "ES2022",
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "jsx": "react-jsx",
    "lib": ["DOM", "DOM.Iterable", "ES2022"],
    "outDir": "./dist",
    "rootDir": "./src"
  },
  "include": ["src/**/*"],
  "exclude": ["node_modules", "dist", "**/*.spec.tsx", "**/*.test.tsx"]
}
```

---

## 4. Shared Tooling: Biome & Tailwind CSS

### 4.1 Root `biome.json`
Replaces ESLint and Prettier across the entire monorepo with high-performance Rust linting and formatting.

```json
{
  "$schema": "https://biomejs.dev/schemas/1.9.4/schema.json",
  "vcs": {
    "enabled": true,
    "clientKind": "git",
    "useIgnoreFile": true
  },
  "files": {
    "ignoreUnknown": false,
    "ignore": [
      "**/node_modules/**",
      "**/dist/**",
      "**/.next/**",
      "**/coverage/**",
      "**/build/**",
      "**/.turbo/**",
      "**/routeTree.gen.ts"
    ]
  },
  "formatter": {
    "enabled": true,
    "formatWithErrors": false,
    "indentStyle": "space",
    "indentWidth": 2,
    "lineEnding": "lf",
    "lineWidth": 100,
    "attributePosition": "auto"
  },
  "organizeImports": {
    "enabled": true
  },
  "linter": {
    "enabled": true,
    "rules": {
      "recommended": true,
      "complexity": {
        "noExcessiveCognitiveComplexity": "error",
        "noVoid": "error"
      },
      "correctness": {
        "noUnusedVariables": "error",
        "noUnusedImports": "error",
        "useExhaustiveDependencies": "warn"
      },
      "style": {
        "useConst": "error",
        "useTemplate": "error",
        "noNonNullAssertion": "warn"
      },
      "suspicious": {
        "noExplicitAny": "warn",
        "noDebugger": "error",
        "noConsoleLog": "warn"
      }
    }
  },
  "javascript": {
    "formatter": {
      "jsxQuoteStyle": "double",
      "quoteProperties": "asNeeded",
      "trailingCommas": "all",
      "semicolons": "always",
      "arrowParentheses": "always",
      "bracketSpacing": true,
      "bracketSameLine": false,
      "quoteStyle": "single"
    }
  }
}
```

### 4.2 Shared Tailwind CSS Package

#### `packages/tailwind-config/package.json`
```json
{
  "name": "@enterprise/tailwind-config",
  "version": "0.1.0",
  "private": true,
  "main": "./tailwind.config.ts",
  "types": "./tailwind.config.ts",
  "dependencies": {
    "tailwindcss": "3.4.16"
  },
  "devDependencies": {
    "@tailwindcss/typography": "0.5.15",
    "autoprefixer": "10.4.20",
    "postcss": "8.4.49"
  }
}
```

#### `packages/tailwind-config/tailwind.config.ts`
```typescript
import type { Config } from 'tailwindcss';

const config: Omit<Config, 'content'> = {
  darkMode: ['class', '[data-theme="dark"]'],
  theme: {
    screens: {
      sm: '640px',
      md: '768px',
      lg: '1024px',
      xl: '1280px',
      '2xl': '1536px',
    },
    extend: {
      colors: {
        brand: {
          50: '#eff6ff',
          100: '#dbeafe',
          200: '#bfdbfe',
          300: '#93c5fd',
          400: '#60a5fa',
          500: '#3b82f6',
          600: '#2563eb',
          700: '#1d4ed8',
          800: '#1e40af',
          900: '#1e3a8a',
          950: '#172554',
        },
        surface: {
          base: 'var(--surface-base)',
          raised: 'var(--surface-raised)',
          overlay: 'var(--surface-overlay)',
        },
      },
      fontFamily: {
        sans: ['var(--font-inter)', 'system-ui', 'sans-serif'],
        mono: ['var(--font-jetbrains-mono)', 'monospace'],
      },
      borderRadius: {
        lg: 'var(--radius)',
        md: 'calc(var(--radius) - 2px)',
        sm: 'calc(var(--radius) - 4px)',
      },
    },
  },
  plugins: [],
};

export default config;
```

#### Consumer Integration Pattern (`apps/web/tailwind.config.ts`)
```typescript
import sharedConfig from '@enterprise/tailwind-config';
import type { Config } from 'tailwindcss';

const config: Config = {
  presets: [sharedConfig],
  content: [
    './src/**/*.{ts,tsx}',
    '../../packages/ui/src/**/*.{ts,tsx}',
    '../../node_modules/@enterprise/ui/src/**/*.{ts,tsx}',
  ],
};

export default config;
```

---

## 5. Multi-Stage Production Dockerfile (Next.js Standalone via `turbo prune`)

This Docker configuration isolates internal dependencies, compiles strictly scoped code using `turbo prune`, and builds a secure, minimal container image.

### 5.1 Root `.dockerignore`
```ignore
**/.git
**/node_modules
**/.next
**/dist
**/build
**/.turbo
**/.env.*local
.DS_Store
*.pem
npm-debug.log*
yarn-debug.log*
yarn-error.log*
pnpm-debug.log*
```

### 5.2 Production Multi-Stage `Dockerfile`
Deploy targets: Next.js app located at `apps/web`.

```dockerfile
# Stage 1: Base image setup
FROM node:20.18.0-alpine AS base
ENV PNPM_HOME="/pnpm"
ENV PATH="$PNPM_HOME:$PATH"
RUN corepack enable && corepack prepare pnpm@9.15.0 --activate
RUN apk add --no-cache libc6-compat
WORKDIR /app

# Stage 2: Prune the workspace to targeted application scope
FROM base AS pruner
ARG APP_NAME="@enterprise/web"
RUN pnpm add -g turbo@2.3.3
COPY . .
RUN turbo prune --scope=${APP_NAME} --docker

# Stage 3: Resolve dependencies and build application
FROM base AS builder
WORKDIR /app

# Copy lockfile and package structure from pruner
COPY --from=pruner /app/out/json/ .
COPY --from=pruner /app/out/pnpm-lock.yaml ./pnpm-lock.yaml

# Install dependencies strictly from lockfile
RUN pnpm install --frozen-lockfile

# Copy full application source for target scope
COPY --from=pruner /app/out/full/ .

# Inject build arguments
ARG NEXT_PUBLIC_API_URL
ARG NEXT_PUBLIC_APP_ENV
ENV NEXT_PUBLIC_API_URL=${NEXT_PUBLIC_API_URL}
ENV NEXT_PUBLIC_APP_ENV=${NEXT_PUBLIC_APP_ENV}
ENV NODE_ENV=production
ENV NEXT_TELEMETRY_DISABLED=1

# Compile and generate standalone output
RUN pnpm turbo run build --filter=@enterprise/web...

# Stage 4: Minimal, unprivileged runtime container
FROM node:20.18.0-alpine AS runner
WORKDIR /app

ENV NODE_ENV=production
ENV PORT=3000
ENV HOSTNAME="0.0.0.0"
ENV NEXT_TELEMETRY_DISABLED=1

RUN addgroup --system --gid 1001 nodejs
RUN adduser --system --uid 1001 nextjs

# Set up runtime directories and copy public assets
COPY --from=builder /app/apps/web/public ./apps/web/public

# Standalone execution artifacts (Next.js automatically extracts needed workspace deps)
COPY --from=builder --chown=nextjs:nodejs /app/apps/web/.next/standalone ./
COPY --from=builder --chown=nextjs:nodejs /app/apps/web/.next/static ./apps/web/.next/static

USER nextjs

EXPOSE 3000

CMD ["node", "apps/web/server.js"]
```

---

## 6. Monorepo LLM System Prompts & Maintenance Workflows

Use these prompts with internal engineering copilots or team LLMs to enforce architecture invariants across the repository.

### 6.1 System Prompt: Scaffolding a New Internal Workspace Package
```markdown
You are the Lead Systems Architect for the "@enterprise" TypeScript monorepo.
Your task is to generate complete, fully functional, production-ready internal shared packages.

### WORKSPACE ARCHITECTURE RULES:
1. PACKAGE SCOPE: All packages must use the `@enterprise/` scope.
2. PACKAGE MANAGER: pnpm with workspace protocol (`workspace:*`).
3. PATH CONVENTIONS:
   - Shared business packages: `packages/{package-name}`
   - Infrastructure & tool configs: `tooling/{package-name}`
   - User-facing applications: `apps/{app-name}`
4. BUILD PROCESS:
   - Pure TypeScript libraries consumed internally MUST NOT run build steps.
   - They must export TypeScript sources directly via `"exports"` conditions.
   - Use `verbatimModuleSyntax: true`.
5. STRICT TYPESCRIPT:
   - Must extend `@enterprise/typescript-config/base.json`.
   - Never import from relative root paths (e.g., `../../packages/other`). Always declare dependencies using `@enterprise/other: "workspace:*"`.

### OUTPUT REQUIREMENT:
Generate EVERY file completely with NO omissions:
1. `packages/{package-name}/package.json`
2. `packages/{package-name}/tsconfig.json`
3. `packages/{package-name}/src/index.ts`
4. Concrete tests using Vitest in `packages/{package-name}/tests/index.test.ts`

### CONTRACT:
- `package.json` must expose correct `main`, `types`, and subpath `exports`.
- Mark `"private": true` unless instructed otherwise.
- Never use `any`. Use strict generic inference or `unknown`.
```

### 6.2 System Prompt: Monorepo Boundary & Dependency Flow Auditor
```markdown
You are an automated CI code-review bot auditing a Pull Request for architectural boundary violations in an Enterprise Turborepo monorepo.

### MONOREPO RULES TO ENFORCE:
1. DEPENDENCY GRAPH DIRECTION:
   - UI Packages (`packages/ui`) CANNOT import from Application layers (`apps/*`).
   - Domain logic (`packages/core`) CANNOT import UI components or frameworks (`react`, `react-dom`).
   - Tooling packages (`tooling/*`) CANNOT depend on internal business packages (`packages/*`).
   - No Circular dependencies between packages under any circumstance.
2. IMPORT PROTOCOL:
   - Any dependency on another workspace package MUST be listed in the importing package's `package.json` under `dependencies` or `devDependencies` with version `"workspace:*"`.
   - Wildcard deep imports into internal package structures are forbidden (e.g., `import { foo } from "@enterprise/ui/src/button"`). Imports must go through public entrypoints declared in `package.json` `exports`.
3. HOISTING VIOLATIONS:
   - Ensure no package imports a package that is not explicitly in its own `package.json`. Phantom dependencies are strictly rejected.

### INPUT DATA FOR AUDIT:
- A Git diff of the PR.
- Modified `package.json` files.

### OUTPUT FORMAT:
Evaluate the diff against these rules. Output a structured report with:
- `STATUS`: "PASS" | "FAIL"
- `VIOLATIONS`: Array of objects containing:
  - `file`: Path to offending code
  - `violation_type`: "CIRCULAR_DEPENDENCY" | "INVERTED_DEPENDENCY_FLOW" | "UNDECLARED_WORKSPACE_DEP" | "PRIVATE_EXPORT_LEAK"
  - `description`: Technical explanation
  - `remediation`: Explicit code block or command to resolve the violation.
```

---

## 7. Enterprise CI Caching Strategy Matrix

| Pipeline Step | Tool / Mechanism | Primary Cache Key | Fallback / Restore Keys | Cache Invalidation Triggers | Storage Backend | Average Savings |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **pnpm Global Store** | `actions/setup-node` / `actions/cache` | `pnpm-store-${{ runner.os }}-${{ hashFiles('**/pnpm-lock.yaml') }}` | `pnpm-store-${{ runner.os }}-` | Any change to `pnpm-lock.yaml` or added dependencies across any workspace. | GitHub Actions Runner Cache | 60–90s per CI job |
| **Turborepo Remote Cache** | Turborepo Engine (`Vercel / Self-Hosted Remote Cache`) | Task Hash calculated over: Git commit sha + Task inputs (`turbo.json`) + Env vars + upstream package outputs | Matches sub-hashes based on file AST and environment checksums | Changing any file matching a task's `inputs` glob; mutating any variable declared in `env` or `globalEnv`. | Vercel Cache / MinIO / AWS S3 via Remote Cache Server | 8–15m per CI workflow |
| **Next.js Standalone Build** | Turborepo Outputs (`.next/**`, `!.next/cache/**`) | Turborepo output manifest matching current application hash | N/A (Handled deterministically by Turborepo hash) | Source code edits in target app or transitively dependent internal packages. | Turborepo Remote Caching API | 3–6m per App Deploy |
| **TypeScript Typecheck** | Turborepo Caching (`tsc --build`) | Output tsconfig manifest + input `.ts` file content hash | Turborepo task input signature | Changes to `.ts`, `.tsx`, or `tsconfig.json` references. | Turborepo Remote Cache | 45–120s per PR run |
| **Docker Multi-Stage Build** | Buildx / BuildKit Caching (`type=gha` or `type=registry`) | `docker-build-${{ runner.os }}-${{ hashFiles('apps/web/**', 'pnpm-lock.yaml') }}` | `docker-build-${{ runner.os }}-` | Base image upgrade, lockfile shift, or un-cached base layer modification. | OCI Registry / GitHub Actions Engine | 4–8m per Container Generation |

---

## 8. Implementation Verification Checklist

Follow this checklist when integrating these files into a new or migrated repository:

- [ ] **Lockfile Engine**: Run `pnpm --version` to ensure you are on `9.15.0` or higher. Corepack should be enabled via `corepack enable`.
- [ ] **Workspace Layout**: Run `pnpm -r exec pwd` to verify that all workspace directories (`apps/*`, `packages/*`, `tooling/*`) are correctly discovered by the workspace engine.
- [ ] **Turborepo Topology**: Run `pnpm turbo run build --dry=json` and verify that the topological dependency tree builds upstream packages before consumer applications.
- [ ] **Isolated Symlinks**: Run `pnpm install` and verify that node modules are organized strictly according to the explicit packages defined in each `package.json`. No undeclared root packages should be accessible in child packages.
- [ ] **Lint and Typecheck**: Run `pnpm biome check .` and `pnpm turbo run typecheck` to verify that there are no formatting anomalies or syntax conflicts with `verbatimModuleSyntax`.
- [ ] **Container Compilation**: Run `docker build -t enterprise-web:test -f apps/web/Dockerfile .` from the repository root to ensure the pruned workspace builds standalone assets cleanly.
