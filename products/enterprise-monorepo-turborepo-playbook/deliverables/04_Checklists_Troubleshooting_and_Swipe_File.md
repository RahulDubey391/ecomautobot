# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module provides production-grade runbooks, automated detection scripts, configuration templates, and architectural checklists for managing an enterprise TypeScript monorepo using `pnpm` and Turborepo.

---

## 1. Exhaustive Circular Dependency Resolution Runbook

Circular dependencies inside an enterprise monorepo degrade build performance, break Turborepo pipeline scheduling, introduce runtime `undefined` initialization bugs via module hoisting, and prevent Webpack/Rollup tree-shaking from eliminating dead code.

### 1.1 Structural Root Causes Matrix

| Cycle Type | Diagnostic Manifestation | Root Cause | Structural Remedy |
| :--- | :--- | :--- | :--- |
| **Package-Level Cycle** | Turborepo error: `Could not resolve dependency graph: cycle detected: @repo/ui -> @repo/utils -> @repo/ui` | Workspace package `A` lists package `B` in `dependencies`, and `B` lists `A` in its `dependencies`. | Extract shared primitives to an independent leaf node (e.g., `@repo/tokens` or `@repo/primitives`). |
| **Barrel File Re-Export Trap** | Runtime error: `ReferenceError: Cannot access 'X' before initialization` in dev/SSR bundles; build passes. | `packages/ui/src/index.ts` re-exports both component `A` and component `B`, while component `B` imports component `A` directly from `../index`. | Eradicate barrel internal imports. Direct intra-package imports must target exact module paths (`./ComponentA`), never the package root/barrel. |
| **Type-Only vs Runtime Leakage** | Bundler emits empty chunks or runtime initialization loops despite types compiling cleanly with `tsc`. | An import statement used strictly for TypeScript types is declared without `import type`, causing the transpiler/bundler to retain the module edge. | Enforce `isolatedModules` and `verbatimModuleSyntax` in `tsconfig.base.json`. Migrate all type imports to explicit `import type` syntax. |
| **Bidirectional Entity Coupling** | Database models or domain entities reference each other (e.g., `User` has `Tenant`, `Tenant` has `User`). | Placing related business domain classes with mutual navigability in separate, interdependent packages. | Decouple through abstract interfaces at the domain root, or leverage Dependency Inversion via concrete repositories passed at runtime. |

---

### 1.2 Five-Phase Circular Dependency Triage Protocol

```
+----------------------------------------------------------------------------------------------------+
| PHASE 1: CI Pipeline Stoppage                                                                      |
| - Turborepo topological sort fails or madge detects module cycle.                                  |
| - Freeze package-level refactoring; isolate the cycle to workspace boundary vs file boundary.     |
+-------------------------------------------------+--------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| PHASE 2: Graph Extraction & Edge Tracing                                                           |
| - Execute: pnpm --filter <workspace> exec madge --circular --extensions ts,tsx src/               |
| - Map explicit import paths responsible for loop: Module A -> Module B -> Module C -> Module A.    |
+-------------------------------------------------+--------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| PHASE 3: Module Boundary Classification                                                            |
| - Are the cycled edges composed exclusively of TypeScript type annotations?                         |
|   -> YES: Convert to `import type` (Remediation A).                                                |
|   -> NO: Proceed to Phase 4.                                                                       |
+-------------------------------------------------+--------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| PHASE 4: Extract Leaf-Node Primitives                                                              |
| - Create dedicated leaf package or subfolder for the shared abstraction.                           |
| - Relocate base interfaces, schemas, or pure utility functions to eliminate backward edge.         |
+-------------------------------------------------+--------------------------------------------------+
                                                  |
                                                  v
+----------------------------------------------------------------------------------------------------+
| PHASE 5: Verification & Anti-Regression Invariant Enforcement                                      |
| - Run package-level and workspace-level graph assertions.                                          |
| - Commit structural changes with updated eslint-plugin-import-x rules preventing regression.      |
+----------------------------------------------------------------------------------------------------+
```

---

### 1.3 Production CI Cycle Assertion Script

Save this script as `scripts/assert-no-circular.mjs`. It traverses the entire workspace, audits both intra-package file-level cycles and cross-package workspace-level cycles, and exits with a non-zero status code if any cycle is detected.

```javascript
#!/usr/bin/env node
import { execSync } from 'node:child_process';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { resolve, join } from 'node:path';
import madge from 'madge';

const ROOT_DIR = process.cwd();

async function getWorkspacePackages() {
  const pnpmWorkspaceRaw = readFileSync(join(ROOT_DIR, 'pnpm-workspace.yaml'), 'utf8');
  const packageGlobs = pnpmWorkspaceRaw
    .split('\n')
    .filter(line => line.trim().startsWith('-'))
    .map(line => line.replace(/^[\s-]*['"]?|['"]?$/g, '').trim());

  const packageDirs = [];

  for (const pattern of packageGlobs) {
    const cleanPattern = pattern.replace('/*', '');
    const searchPath = resolve(ROOT_DIR, cleanPattern);
    
    try {
      const entries = readdirSync(searchPath);
      for (const entry of entries) {
        const fullPath = join(searchPath, entry);
        if (statSync(fullPath).isDirectory()) {
          const pkgJsonPath = join(fullPath, 'package.json');
          try {
            const pkgJson = JSON.parse(readFileSync(pkgJsonPath, 'utf8'));
            packageDirs.push({ name: pkgJson.name, path: fullPath });
          } catch {
            // Not a valid package directory (e.g. documentation or build directory)
          }
        }
      }
    } catch {
      // Glob target does not exist yet
    }
  }

  return packageDirs;
}

async function auditFileCycles(packages) {
  let hasCycles = false;
  console.log('\x1b[34m[INFO]\x1b[0m Auditing intra-package file-level circular dependencies...');

  for (const pkg of packages) {
    const srcDir = join(pkg.path, 'src');
    try {
      if (!statSync(srcDir).isDirectory()) continue;
    } catch {
      continue;
    }

    const res = await madge(srcDir, {
      fileExtensions: ['ts', 'tsx', 'js', 'jsx'],
      baseDir: pkg.path,
      tsConfig: join(pkg.path, 'tsconfig.json'),
    });

    const cycles = res.circular();
    if (cycles.length > 0) {
      hasCycles = true;
      console.error(`\x1b[31m[ERROR]\x1b[0m Circular dependency detected in ${pkg.name}:`);
      for (const cycle of cycles) {
        console.error(`  CYCLE: ${cycle.join(' -> ')} -> ${cycle[0]}`);
      }
    }
  }

  return !hasCycles;
}

function auditWorkspaceCycles() {
  console.log('\x1b[34m[INFO]\x1b[0m Auditing package-level dependency graph with Turborepo...');
  try {
    execSync('pnpm exec turbo run build --dry-run=json', { stdio: 'pipe' });
    console.log('\x1b[32m[PASS]\x1b[0m Turborepo topological sorting succeeded without graph cycles.');
    return true;
  } catch (err) {
    console.error('\x1b[31m[CRITICAL]\x1b[0m Circular dependency identified across workspace graph:');
    console.error(err.stderr ? err.stderr.toString() : err.message);
    return false;
  }
}

async function run() {
  const packages = await getWorkspacePackages();
  const fileAuditPass = await auditFileCycles(packages);
  const workspaceAuditPass = auditWorkspaceCycles();

  if (!fileAuditPass || !workspaceAuditPass) {
    console.error('\n\x1b[31m[FAIL]\x1b[0m Architectural boundary audit failed. Fix cycles before merging.');
    process.exit(1);
  }

  console.log('\n\x1b[32m[SUCCESS]\x1b[0m Zero circular dependencies detected across all boundaries.');
  process.exit(0);
}

run().catch((err) => {
  console.error('[UNCAUGHT EXCEPTION]', err);
  process.exit(1);
});
```

---

## 2. Phantom and Ghost Dependency Audit Rubric

`pnpm` uses a content-addressable storage engine and non-flat `node_modules` symlink hierarchy to guarantee strict isolation. When code imports a package that exists inside `.pnpm/node_modules` (via a transitive dependency) but is not explicitly declared in that package's local `package.json`, a **Phantom Dependency** occurs. 

This causes silent build passes in development that crash during CI runs, production bundle explosions, or runtime crashes in containerized production deployments.

### 2.1 Dependency Isolation Audit Matrix

Use this rubric during architectural pull request reviews to assess dependency health across workspaces.

| Defect Class | Diagnostic Test | Criticality | Immediate Failure Mode | Permanent Prevention Mechanism |
| :--- | :--- | :--- | :--- | :--- |
| **Phantom Runtime Dependency** | Code executes `import { get } from 'lodash'` without `lodash` in workspace `package.json`. | **CRITICAL** | Production runtime failure: `Cannot find module 'lodash'` inside standalone Docker builds. | Configure `pnpm` with `node-linker=isolated` (default) and enforce strict linting via `depcheck`. |
| **Leaked DevDependency** | Workspace references a tool (e.g., `esbuild`, `vitest`) declared only in the monorepo root `package.json`. | **HIGH** | Build fails on isolated CI runner or deployment environments where root `devDependencies` are omitted (`NODE_ENV=production`). | Root-level `devDependencies` must be strictly limited to monorepo-wide orchestrators (Turbo, ESLint, Prettier, Husky). |
| **Mismatched Version Drift** | `@repo/web` references `zod@^3.22.4`, while `@repo/api` references `zod@^3.21.0`. | **MEDIUM** | Duplicate instances bundled into runtime outputs; prototype checks fail (`instanceof` validations break across boundaries). | Enforce version locks across all internal packages with `syncpack`. |
| **Undeclared Peer Dependency** | Package `A` imports `@tanstack/react-query` provided by parent app without declaring it in `peerDependencies`. | **HIGH** | Silent installation of incompatible major versions down-tree, breaking context hooks and singleton stores. | Strict package metadata validation; mandatory `peerDependencies` declarations with `"workspace:*"` ranges. |

---

### 2.2 Production-Ready Syncpack Configuration (`.syncpackrc.json`)

To eliminate version skew and prevent phantom dependency inheritance across packages, place this configuration file at the repository root:

```json
{
  "$schema": "https://cdn.jsdelivr.net/npm/syncpack@12.3.0/dist/schema.json",
  "dependencyTypes": ["dev", "prod", "peer"],
  "formatBugs": false,
  "formatRepository": false,
  "indent": "  ",
  "semverGroups": [
    {
      "range": "",
      "isIgnored": false,
      "dependencies": ["**"],
      "packages": ["**"],
      "label": "All dependencies must use exact pinned versions to ensure reproducible builds"
    }
  ],
  "versionGroups": [
    {
      "dependencies": ["@repo/*"],
      "packages": ["**"],
      "pinVersion": "workspace:*",
      "label": "Internal workspace packages must always reference workspace:*"
    },
    {
      "dependencies": ["react", "react-dom"],
      "packages": ["**"],
      "isIgnored": false,
      "snapTo": ["@repo/ui"],
      "label": "React versions must strictly mirror the central UI library version"
    },
    {
      "dependencies": ["typescript"],
      "packages": ["**"],
      "pinVersion": "5.4.5",
      "label": "TypeScript must be locked across all workspaces to prevent compiler discrepancies"
    }
  ]
}
```

---

### 2.3 Automated Phantom Dependency Hunter Script

Save this script as `scripts/audit-phantom-deps.mjs`. It reads every TypeScript source file inside every workspace, parses AST import paths, maps them against local `package.json` dependencies, and flags all phantom imports.

```javascript
#!/usr/bin/env node
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { resolve, join, basename } from 'node:path';
import ts from 'typescript';

const ROOT_DIR = process.cwd();
const BUILTIN_MODULES = new Set([
  'assert', 'async_hooks', 'buffer', 'child_process', 'cluster', 'console',
  'constants', 'crypto', 'dgram', 'dns', 'domain', 'events', 'fs', 'fs/promises',
  'http', 'http2', 'https', 'inspector', 'module', 'net', 'os', 'path', 'perf_hooks',
  'process', 'punycode', 'querystring', 'readline', 'repl', 'stream', 'string_decoder',
  'timers', 'tls', 'trace_events', 'tty', 'url', 'util', 'v8', 'vm', 'wasi', 'worker_threads', 'zlib', 'node:test'
]);

function getWorkspacePackages() {
  const pnpmWorkspaceRaw = readFileSync(join(ROOT_DIR, 'pnpm-workspace.yaml'), 'utf8');
  const lines = pnpmWorkspaceRaw.split('\n');
  const packages = [];

  for (const line of lines) {
    if (line.trim().startsWith('-')) {
      const globPath = line.replace(/^[\s-]*['"]?|['"]?$/g, '').trim().replace('/*', '');
      const absBase = resolve(ROOT_DIR, globPath);
      try {
        const dirs = readdirSync(absBase);
        for (const dir of dirs) {
          const pkgPath = join(absBase, dir);
          if (statSync(pkgPath).isDirectory()) {
            const pkgJsonPath = join(pkgPath, 'package.json');
            try {
              const pkgJson = JSON.parse(readFileSync(pkgJsonPath, 'utf8'));
              packages.push({ name: pkgJson.name, path: pkgPath, manifest: pkgJson });
            } catch {}
          }
        }
      } catch {}
    }
  }
  return packages;
}

function collectSourceFiles(dir, files = []) {
  const entries = readdirSync(dir);
  for (const entry of entries) {
    const fullPath = join(dir, entry);
    const stat = statSync(fullPath);
    if (stat.isDirectory()) {
      if (entry !== 'node_modules' && entry !== 'dist' && entry !== '.turbo' && entry !== '.next') {
        collectSourceFiles(fullPath, files);
      }
    } else if (/\.(ts|tsx|js|jsx|mjs)$/.test(entry) && !entry.endsWith('.d.ts')) {
      files.push(fullPath);
    }
  }
  return files;
}

function extractModuleSpecifiers(filePath) {
  const code = readFileSync(filePath, 'utf8');
  const sourceFile = ts.createSourceFile(basename(filePath), code, ts.ScriptTarget.Latest, true);
  const specifiers = [];

  function visit(node) {
    if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) {
      if (node.moduleSpecifier && ts.isStringLiteral(node.moduleSpecifier)) {
        specifiers.push(node.moduleSpecifier.text);
      }
    }
    if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) {
      const arg = node.arguments[0];
      if (arg && ts.isStringLiteral(arg)) {
        specifiers.push(arg.text);
      }
    }
    ts.forEachChild(node, visit);
  }

  visit(sourceFile);
  return specifiers;
}

function getPackageRootName(specifier) {
  if (specifier.startsWith('node:')) return specifier.replace('node:', '');
  if (specifier.startsWith('.')) return null; // Relative path
  if (specifier.startsWith('@')) {
    const segments = specifier.split('/');
    return segments.length >= 2 ? `${segments[0]}/${segments[1]}` : specifier;
  }
  return specifier.split('/')[0];
}

function runAudit() {
  const packages = getWorkspacePackages();
  let violationsFound = 0;

  console.log(`\x1b[34m[INFO]\x1b[0m Auditing ${packages.length} workspaces for phantom dependencies...\n`);

  for (const pkg of packages) {
    const srcDir = join(pkg.path, 'src');
    try {
      if (!statSync(srcDir).isDirectory()) continue;
    } catch {
      continue;
    }

    const files = collectSourceFiles(srcDir);
    const manifest = pkg.manifest;
    const declaredDeps = new Set([
      ...Object.keys(manifest.dependencies || {}),
      ...Object.keys(manifest.devDependencies || {}),
      ...Object.keys(manifest.peerDependencies || {}),
    ]);

    const discoveredPhantoms = new Set();

    for (const file of files) {
      const specifiers = extractModuleSpecifiers(file);
      for (const specifier of specifiers) {
        const rootPkg = getPackageRootName(specifier);
        if (!rootPkg) continue;
        if (BUILTIN_MODULES.has(rootPkg)) continue;

        if (!declaredDeps.has(rootPkg)) {
          discoveredPhantoms.add(JSON.stringify({ pkg: rootPkg, file: file.replace(ROOT_DIR + '/', '') }));
        }
      }
    }

    if (discoveredPhantoms.size > 0) {
      console.error(`\x1b[31m[PHANTOM DEPENDENCY DETECTED]\x1b[0m In workspace \x1b[33m${pkg.name}\x1b[0m:`);
      for (const itemStr of discoveredPhantoms) {
        const item = JSON.parse(itemStr);
        console.error(`  - "${item.pkg}" used in ${item.file}`);
        violationsFound++;
      }
      console.error('');
    }
  }

  if (violationsFound > 0) {
    console.error(`\x1b[31m[FAILED]\x1b[0m Found ${violationsFound} undeclared external dependency usages.`);
    console.error('All dependencies must be explicitly declared in the workspace\'s package.json.');
    process.exit(1);
  }

  console.log('\x1b[32m[PASSED]\x1b[0m All module imports correlate directly to declared dependencies.');
  process.exit(0);
}

runAudit();
```

---

## 3. CI Build-Time Optimization Benchmarking Guide

Turborepo remote caching reduces build times by preserving artifact trees keyed against inputs, environment variables, and lockfiles. Sub-optimal CI pipeline configuration can lead to "cache friction," where cache transfers cost more time than local code generation.

### 3.1 Target Metrics vs. Alert Thresholds

```
[CI Run Time] = [Checkout & Setup] + [pnpm Install] + [Remote Cache Fetch] + [Compile/Test] + [Artifact Upload]
                \_________________________________/   \____________________________________________________/
                             Overhead                                     Turborepo Execution
```

| Pipeline Metric | Elite Benchmark | Acceptable Nominal | Pipeline Regression Alert | Diagnostic Vector |
| :--- | :--- | :--- | :--- | :--- |
| **Global Cache Hit Rate** | `> 85%` | `60% - 85%` | `< 50%` | Cache invalidation via non-deterministic inputs (e.g., dynamic timestamps, non-isolated `env` variables). |
| **Cache Fetch Overhead** | `< 12s` | `12s - 30s` | `> 45s` | Storing massive `dist` bundles or uploading unpruned directories. Network link saturation between CI runner and Remote Cache. |
| **Zero-Change CI Run** | `< 45s` | `45s - 90s` | `> 180s` | `pnpm install` re-executing lifecycle build hooks, or cache misses triggered on root metadata changes. |
| **Critical Path Variance** | `< 10%` dev | `10% - 25%` | `> 35%` | Non-deterministic test runners; lack of proper workspace dependency pruning. |
| **pnpm Store Restore** | `< 15s` | `15s - 35s` | `> 60s` | Native Actions Cache thrashing or downloading uncompressed store trees. |

---

### 3.2 High-Throughput GitHub Actions Workflow Template

This workflow showcases how to structure a build pipeline with optimal layer caching: GitHub Actions Cache manages the local pnpm content-addressable store, while Turborepo manages workspace task caching.

```yaml
name: CI Engine

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

env:
  TURBO_TOKEN: ${{ secrets.TURBO_TOKEN }}
  TURBO_TEAM: ${{ vars.TURBO_TEAM }}
  TURBO_SUMMARY: true
  CI: true
  FORCE_COLOR: 1

jobs:
  validate:
    name: Lint, Test & Compile
    runs-on: ubuntu-latest
    timeout-minutes: 15

    steps:
      - name: Checkout Source Architecture
        uses: actions/checkout@v4
        with:
          fetch-depth: 2

      - name: Setup Corepack Engine
        run: corepack enable

      - name: Resolve Engine Versions
        id: resolve-engines
        run: |
          NODE_VERSION=$(node -e "console.log(JSON.parse(require('fs').readFileSync('./package.json')).engines.node || '20.x')")
          echo "node_version=$NODE_VERSION" >> $GITHUB_OUTPUT

      - name: Setup Node.js Runtime
        uses: actions/setup-node@v4
        with:
          node-version: ${{ steps.resolve-engines.outputs.node_version }}

      - name: Get pnpm Store Directory
        id: pnpm-cache-dir
        shell: bash
        run: |
          echo "STORE_PATH=$(pnpm store path --silent)" >> $GITHUB_OUTPUT

      - name: Restore pnpm Store Infrastructure
        uses: actions/cache@v4
        id: pnpm-cache
        with:
          path: ${{ steps.pnpm-cache-dir.outputs.STORE_PATH }}
          key: ${{ runner.os }}-pnpm-store-${{ hashFiles('**/pnpm-lock.yaml') }}
          restore-keys: |
            ${{ runner.os }}-pnpm-store-

      - name: Non-Interactive Dependency Hydration
        run: pnpm install --frozen-lockfile --prefer-offline

      - name: Execute Workspace Guardrails
        run: |
          node scripts/assert-no-circular.mjs
          node scripts/audit-phantom-deps.mjs
          pnpm exec syncpack lint

      - name: Build and Test via Turborepo Graph Pipeline
        run: pnpm exec turbo run build test lint --api="https://api.turbo.build" --token="${{ secrets.TURBO_TOKEN }}" --team="${{ vars.TURBO_TEAM }}"

      - name: Analyze Performance Summary
        if: always()
        shell: bash
        run: |
          if [ -d ".turbo/runs" ]; then
            echo "### Turborepo Execution Metrics" >> $GITHUB_STEP_SUMMARY
            find .turbo/runs -name "*.json" -exec node -e '
              const run = JSON.parse(require("fs").readFileSync(process.argv[1]));
              console.log("| Metric | Value |");
              console.log("| :--- | :--- |");
              console.log(`| Execution ID | \`${run.id}\` |`);
              console.log(`| Total Tasks Cached | ${run.tasks.filter(t => t.cache.status === "HIT").length} / ${run.tasks.length} |`);
              console.log(`| Cache Hit Ratio | ${((run.tasks.filter(t => t.cache.status === "HIT").length / run.tasks.length) * 100).toFixed(2)}% |`);
            ' {} \; >> $GITHUB_STEP_SUMMARY
          fi
```

---

## 4. Enterprise Monorepo Migration & Automation Swipe File

### 4.1 Zero-Loss Polyrepo to Monorepo Git Stitching Script

When migrating distinct repositories into an enterprise monorepo, standard copy-pasting strips commit history, authored revisions, and blame contexts. This script stitches an external repository into a workspace subfolder while preserving every commit, tree-hash, and tag.

```bash
#!/usr/bin/env bash
set -euo pipefail

# USAGE:
# ./scripts/stitch-repo.sh \
#    -r git@github.com:acme/legacy-auth-service.git \
#    -t packages/auth \
#    -b main

REMOTE_URL=""
TARGET_DIR=""
BRANCH="main"

while getopts "r:t:b:" opt; do
  case ${opt} in
    r ) REMOTE_URL=$OPTARG ;;
    t ) TARGET_DIR=$OPTARG ;;
    b ) BRANCH=$OPTARG ;;
    \? ) echo "Usage: cmd -r <remote_url> -t <target_dir> [-b <branch>]" && exit 1 ;;
  esac
done

if [[ -z "$REMOTE_URL" || -z "$TARGET_DIR" ]]; then
  echo "[ERROR] Missing mandatory parameters: -r (remote) or -t (target directory)"
  exit 1
fi

TEMP_REMOTE_NAME="migration-remote-$(date +%s)"

echo "=== PHASE 1: Attaching Remote Architecture ==="
git remote add "$TEMP_REMOTE_NAME" "$REMOTE_URL"
git fetch "$TEMP_REMOTE_NAME" "$BRANCH"

echo "=== PHASE 2: Preparing Target Branch Integration ==="
MERGE_BRANCH="merge-${TEMP_REMOTE_NAME}"
git checkout -b "$MERGE_BRANCH" "${TEMP_REMOTE_NAME}/${BRANCH}"

echo "=== PHASE 3: Relocating File Tree to Workspace Subfolder: $TARGET_DIR ==="
mkdir -p "$TARGET_DIR"

# Stage all files except git internal structures into target directory
git ls-tree -z --name-only HEAD | while IFS= read -r -d '' entry; do
  git mv "$entry" "$TARGET_DIR/"
done

git commit -m "chore(migration): relocate files into monorepo partition $TARGET_DIR [skip ci]"

echo "=== PHASE 4: Stitching Workspace Tree into Target Monorepo Branch ==="
git checkout main
git merge --allow-unrelated-histories -m "feat(migration): merge external repository ($REMOTE_URL) into $TARGET_DIR" "$MERGE_BRANCH"

echo "=== PHASE 5: Teardown Cleanup ==="
git branch -D "$MERGE_BRANCH"
git remote remove "$TEMP_REMOTE_NAME"

echo "[COMPLETE] Repository securely incorporated into '$TARGET_DIR' with full commit history intact."
```

---

### 4.2 TypeScript Project Reference Auto-Generator

TypeScript `composite` project references require each `tsconfig.json` to explicitly define `"references": [{ "path": "../sibling" }]` corresponding to internal packages. Maintaining these references manually across dozens of workspace packages leads to build divergence and editor slowdowns.

Save this script as `scripts/generate-project-references.mjs`.

```javascript
#!/usr/bin/env node
import { readFileSync, writeFileSync, readdirSync, statSync } from 'node:fs';
import { resolve, join, relative } from 'node:path';

const ROOT_DIR = process.cwd();

function discoverWorkspaces() {
  const pnpmWorkspaceRaw = readFileSync(join(ROOT_DIR, 'pnpm-workspace.yaml'), 'utf8');
  const packageGlobs = pnpmWorkspaceRaw
    .split('\n')
    .filter(line => line.trim().startsWith('-'))
    .map(line => line.replace(/^[\s-]*['"]?|['"]?$/g, '').trim().replace('/*', ''));

  const packages = new Map();

  for (const pattern of packageGlobs) {
    const baseDir = resolve(ROOT_DIR, pattern);
    try {
      const dirs = readdirSync(baseDir);
      for (const dir of dirs) {
        const pkgDir = join(baseDir, dir);
        if (statSync(pkgDir).isDirectory()) {
          const pkgJsonPath = join(pkgDir, 'package.json');
          try {
            const pkgJson = JSON.parse(readFileSync(pkgJsonPath, 'utf8'));
            packages.set(pkgJson.name, {
              dir: pkgDir,
              manifest: pkgJson,
              tsconfigPath: join(pkgDir, 'tsconfig.json')
            });
          } catch {}
        }
      }
    } catch {}
  }

  return packages;
}

function synchronizeTypeScriptReferences() {
  const packages = discoverWorkspaces();
  console.log(`\x1b[34m[INFO]\x1b[0m Synchronizing TypeScript references for ${packages.size} workspaces...`);

  let modifiedConfigs = 0;

  for (const [name, pkg] of packages.entries()) {
    let tsconfigRaw;
    try {
      tsconfigRaw = readFileSync(pkg.tsconfigPath, 'utf8');
    } catch {
      continue; // No tsconfig found, ignore non-TypeScript package
    }

    let tsconfig;
    try {
      tsconfig = JSON.parse(tsconfigRaw);
    } catch {
      console.warn(`\x
