# CLAUDE.md

AI agent guidance for working with Redpanda Connect codebase.

---

## Skills and Agents

| Task | Skill / Agent |
|---|---|
| Writing or modifying Go code | `godev` agent |
| Writing or modifying tests | `tester` agent |
| Code review | `/review` skill |

## Plugin: Redpanda Connect

YAML configuration, Bloblang authoring, and component discovery are provided by the `redpanda-connect` plugin from `.claude-plugin`.

### Prerequisites

```bash
brew install redpanda-data/tap/redpanda python3 jq
rpk connect install
```

### Installation

```bash
/plugin marketplace add /path/to/connect   # local dev
/plugin install redpanda-connect
```

Restart Claude Code after installation.

### Commands

| Command | Purpose |
|---|---|
| `/rpcn:search <query>` | Natural language component discovery |
| `/rpcn:blobl <description> [sample=<json>]` | Bloblang transformation authoring |
| `/rpcn:pipeline <description> [file=<path>]` | Pipeline creation and repair |

The plugin also auto-triggers on mentions of Redpanda Connect, streaming pipelines, or Bloblang.

---

## Project Overview

Redpanda Connect is a high-performance stream processor built on **benthos** (`github.com/redpanda-data/benthos/v4`).
This repository adds enterprise features, proprietary connectors, and Redpanda-specific optimizations to the upstream benthos framework.

---

## Build Commands

### Building
```bash
task build:all                    # Build all 4 binary distributions
task build:redpanda-connect       # Full-featured binary
task build:redpanda-connect-cloud # Cloud-safe version (no filesystem)
task build:redpanda-connect-community # Apache 2.0 only version
task build:redpanda-connect-ai    # AI-focused version

# Build with external dependencies (ZMQ, etc.)
TAGS=x_benthos_extra task build:all
```

### Testing
```bash
task test                         # Run unit and template tests
task test:unit                    # Run unit tests only (alias: task test:ut)
task test:unit-race               # Run unit tests with race detection
task test:template                # Run template/Bloblang tests (alias: task test:tmpl)
task test:integration                    # Run all integration tests (alias: task test:it)
task test:integration -- aws kafka       # Run integration tests filtered by package name

# Run specific test
go test -v -run TestFunctionName ./internal/impl/category/
```

Integration tests require Docker and are skipped by default.

### Code Quality
```bash
task fmt                          # Format code with gofumpt
task lint                         # Run golangci-lint
task vuln                         # Run vulnerability scanner
task build:clean                  # Clean build artifacts
```

### Documentation
```bash
task docs                         # Generate documentation and validate examples
```

`task docs` writes the generated reference docs to `docs/modules/`, which is gitignored. Each release attaches them to the GitHub release, and the docs site reads them from there. To change what the docs say, edit the spec in Go; see `docs/README.md`.

### Running Locally
```bash
task run                          # Run with default config (config/dev.yaml)
task run CONF=./path/to/config.yaml # Run with specific config

# Or directly with go
go run ./cmd/redpanda-connect --config ./config.yaml

# Or using rpk (if installed)
rpk connect run ./config.yaml
```

### Benchmarks
```bash
task bench:list                   # Every connector benchmark suite, what it needs, its scenarios
task bench:start SUITE=aws_dynamodb_cdc   # Run a whole benchmark, writes target/bench/.../result.json
task bench:start SUITE=postgres_cdc SCENARIO=snapshot-narrow ROWS=10000
task bench:check                  # Suites follow the suite contract
```

Every suite with a `bench.yaml` is run this way. The suite contract and the result schema are in `cmd/tools/bench/README.md`; how to write a suite is in `docs/benchmarking.md`. Check `status` and `messages` in `result.json` before reading a throughput number. Enterprise connectors need `REDPANDA_LICENSE_FILEPATH`.

### Other Commands
```bash
task deps                         # Tidy Go modules
task bundles                      # Update bundle imports
task bump-benthos                 # Update benthos dependency
```

---

## Architecture

### Multi-Distribution System

Four binary distributions with different component sets:

| Distribution | Purpose | Components |
|---|---|---|
| `redpanda-connect` | Full-featured, self-hosted | All (community + enterprise) |
| `redpanda-connect-cloud` | Serverless/cloud | Cloud-safe subset, no filesystem |
| `redpanda-connect-community` | Open-source | Apache 2.0 only |
| `redpanda-connect-ai` | AI workflows | Cloud + AI integrations |

Component availability controlled by:
- `public/bundle/enterprise/` and `public/bundle/free/` - Distribution-specific package imports
- `public/schema/` - Schema generation and filtering per distribution
- `internal/plugins/info.csv` - Component metadata (columns: `cloud`, `cloud_with_gpu`)

### Directory Structure

`internal/impl/{category}/` - Component implementations. Each category contains inputs, outputs, processors, caches for that system.

`public/components/{category}/` - Public API wrappers. Thin `import _` wrappers for selective compilation.

`internal/cli/` - Enterprise CLI (license management, MCP server, agent mode).

`internal/license/` - RCL validation and enforcement.

`internal/rpcplugin/` - RPC plugin system (Python/Go templates).

`public/schema/` - Distribution-specific schema generation.

`cmd/` - Binary entry points for each distribution.

`docs/specs/` - Database-independent behaviour specs for cross-connector features (e.g. range-chunked snapshots).

### Benthos Integration

Redpanda Connect imports benthos's public service API: `github.com/redpanda-data/benthos/v4/public/service`.
Inherits benthos's component interfaces, configuration DSL, validation, and runtime.

Component registration, config specs, license headers, and certification standards are covered in the `godev` skill/agent.

---

## Key Non-Obvious Patterns

1. **Distribution gating is compile-time:** Different binaries import different `public/components/` packages. Schema filters at runtime based on `internal/plugins/info.csv`.

2. **Template tests validate YAML configs:** `task test:template` runs actual binaries against config files in `config/test/` and `internal/impl/*/tmpl.yaml`.

3. **Cloud distribution is restrictive:** Only pure processors (no side effects) and pure Bloblang functions. Check `schema.Cloud()` for filtering logic.

---

## Common Gotchas

- **External dependencies:** Components requiring C libraries (like ZMQ) are excluded by default. Use `TAGS=x_benthos_extra task build:all`.
- **Template tests are slow:** They build and run actual binaries. Run only changed tests during development.
- **License headers matter:** CI fails if headers don't match the component's distribution classification. See `godev` skill/agent for header formats.
- **Action lockfile:** `.github/workflows/actions.lock` pins every action, including transitive ones. After you change a workflow's `uses:` line, run `gh actions-lock` and commit the lockfile. See CONTRIBUTING.md §3.3.4.
