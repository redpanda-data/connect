---
name: dead-code
description: Find dead code in one Redpanda Connect component (for example aws_dynamodb_cdc, mongodb_cdc, postgres_cdc, or a package path under internal/impl): unused functions and methods, code only tests call, struct fields that are read but never set, and results no caller reads. Reports verified findings with file:line and a proposed fix, then offers to apply them. Use when asked to look for dead code, unused code, or cleanup opportunities in a connector.
argument-hint: "<component-name | internal/impl/... path>"
disable-model-invocation: true
allowed-tools: Bash(golangci-lint *), Bash(go version*), Bash(go list *), Bash(go build *), Bash(go vet *), Bash(go test *), Bash(grep *), Bash(find *), Bash(git grep *), Bash(git log *), Bash(git status*), Bash(deadcode *), Bash(.claude/skills/dead-code/scripts/exported-refs.sh *), Read, Glob, Grep
---

# Dead code in a component

Find code in one component that production never runs, prove each finding by reading the code, and report it. Change nothing until the user picks what to fix.

## Why the standard tools are not enough

Each tool answers a narrower question than "can this ever run in production?", and in this repo every one misses a class of dead code:

| Tool | Misses |
|---|---|
| `unused` (staticcheck U1000, in golangci-lint) | Every exported name, which it assumes another package might use, even under `internal/`. It also checks a `const` block as one unit. |
| `deadcode` (whole-program reachability from `main`) | Every exported method. The binary uses reflection to look up methods by name (as `text/template` does), so `deadcode` treats them all as reachable. It still finds unreachable plain functions. |
| `unparam` | Exported functions, by default. It also treats a result a test reads as used. |
| all of them | A field that code reads but nothing sets (the result is always the zero value). |

So the linters give a quick first pass, and the real work is counting references to exported names and reading each candidate.

## Workflow

Put scratch files in the session's scratchpad directory, not in the repo.

### 1. Find the component

- Find where it is registered: `grep -rn '"<name>"' internal/impl --include='*.go' | grep -i register`. That gives the package directory.
- List the package's non-test files and any subpackages. A package often hosts several components: `internal/impl/aws/dynamodb` also contains the DynamoDB cache, output and PartiQL processor. Scope findings to the named component's files, and list anything found in the others separately.
- Find the packages that import it: `grep -rl --include='*.go' 'impl/<path>"' internal public cmd | grep -v _test.go`. If only `public/components/...` imports it, nothing outside the package uses its exported names.
- Group the subpackages before counting. A subpackage that registers its own component (for example `internal/impl/postgresql/aws`, which `public/components/aws` imports) belongs to that component. A helper package that only `_test.go` files import (for example `pgtest`) is test support: leave it out of scope and say so under limits, or it fills the report with false "0 non-test" rows.

### 2. Check the tools before trusting their output

Run `go version`, `golangci-lint version`, and check the `go` line in `go.mod`. A tool built with a Go older than the module requires fails with errors about export data versions or "requires newer Go version", and its output means nothing. golangci-lint is usually current. The standalone `staticcheck` and `deadcode` binaries in `~/go/bin` are often too old. Don't fetch tools with `go run …@latest`: that downloads and runs code from the network, which the permission checks may refuse. A tool built with an older patch release of the required Go version (go1.27.0 when `go.mod` says 1.27.4) works fine; only an older minor version (go1.25 against 1.26 or later) breaks. If a tool is too old, say so and suggest the user run `! go install <tool>@latest` themselves.

### 3. Linter pass

```bash
P=./internal/impl/<path>/...
golangci-lint run --enable-only unused --max-issues-per-linter=0 --max-same-issues=0 $P
golangci-lint run --tests=false --enable-only unused --max-issues-per-linter=0 --max-same-issues=0 $P
golangci-lint run --tests=false --enable-only unparam,ineffassign,wastedassign --max-issues-per-linter=0 --max-same-issues=0 $P
```

Use `--enable-only`. The repo's `.golangci.yml` enables about 20 linters, and `--default=none -E <linter>` still runs all of them, which mixes other findings into each pass. golangci-lint exits with code 1 whenever it reports an issue; that's not a failure.

Without tests, `unused` reports unexported code that only tests use. Without tests, `unparam` reports results production never reads. Rerun it with tests too: a finding that disappears means a test depends on that result, which changes the fix.

`unused` checks a `const` block as one unit, so an unused entry next to used ones goes unreported. The reference count in step 4 lists block entries one by one, which covers this.

### 4. Count references to exported names

```bash
.claude/skills/dead-code/scripts/exported-refs.sh internal/impl/<path> [importer-dirs...] > <scratchpad>/refs.tsv
```

The package directory is always searched; any further arguments are extra folders to search, such as the importers from step 1. It takes a few seconds for a large package.

The columns are: non-test references, test files that mention the name, the name, and where it's declared. The lowest counts come first. These counts are for sorting candidates, not proof, so read each one with a low count:

- **0 non-test, 0 test:** probably dead. Search the whole repo with `git grep -nw` to be sure.
- **0 non-test, some tests:** only tests use it. Check its comment: "exported for testing" confirms it, while "for diagnostics" means someone may want it kept.
- **Low counts:** list each reference and drop comment lines.

Before calling a method dead, rule out an interface. These look unused but aren't:
- benthos service methods: `Connect`, `ReadBatch`, `WriteBatch`, `ProcessBatch`, `Close`, `Get`, `Set`, `SetMulti`, `Add`, `Delete`, `ConnectionTest`
- standard library interfaces: `heap.Interface` and `sort.Interface` (`Len`, `Less`, `Swap`, `Push`, `Pop`), `fmt.Stringer`, `json.Marshaler`, `io.*`
- the package's own interfaces, and shared ones in `internal/replication/...`, such as the incremental-snapshot coordinator's `Watermark` (`OpensAt`, `ClosesAt`, `Quiesced`) and its deps interfaces

To check, grep for the method name inside `interface {` blocks: `grep -rn --include='*.go' -B2 -A20 'interface {' <dirs> | grep -w <Name>`.

Short names (`Len`, `Close`, `Err`) collide with other types, so their counts run high. They're rarely the dead ones, so don't spend time on them.

### 5. Fields and config

- **Struct fields that are read but never set.** For each exported field of a config or options struct (`...Config`, `...Options`), find every composite literal that builds the struct (`grep -rn 'TypeName{'`). Check whether any of them sets the field, and whether any code assigns it (`\.Field =`). If neither, it's always the zero value. Also look for a field every caller sets to the same value: `DropReplicationSlotOptions{Wait: false}` and `DropReplicationSlotOptions{}` mean `Wait` is always false, so the branch it guards never runs. Find out what that one value turns into downstream before proposing a fix (see "Behaviour traps").
- **Config spec field constants.** A field-name constant used only once, in the spec, may still be read by string elsewhere. For example, the shared MongoDB client fields are parsed in `mongodb.ClientConfigFromParsed`. Check for a parse call before reporting one.
- **Is it user-facing?** If the user asks whether a removal affects customers, compare against the config spec (`service.New...Field(...)`) and the parsed config struct. An internal struct field is not a config option.

### 6. Optional: `deadcode`

If a current build is installed, run `deadcode -filter '<package regexp>' ./cmd/redpanda-connect`. It's useful for plain functions. For a method, ask why it's live: `deadcode -whylive='<importpath>.<Type>.<Method>' ./cmd/redpanda-connect`. Write the name as `pkg.Type.Method`, not `(*pkg.Type).Method`; the latter returns "not found in program". The answer "reachable only through reflection" means `deadcode` can't help with that name.

## Behaviour traps

Dead code can still decide behaviour. Before proposing a removal, check:

- **Zero values that feed library defaults.** In this session, `SnapshotScannerConfig.MaxBackoff` was never set, so `boff.MaxElapsedTime = s.maxBackoff` was always 0, which means retries never stop. Deleting the assignment would have brought back backoff/v4's 15-minute default. The fix keeps the behaviour explicit (`MaxElapsedTime = 0` with a comment).
- **Branches that become unreachable.** After that fix, `NextBackOff()` can never return `backoff.Stop`, so that error branch is dead too. Look for this kind of knock-on removal.
- **Persisted state.** A struct field that's serialised to a checkpoint or cache, or loaded from one, stays even if its only setter is dead (`SegmentState.Complete`).
- **Enum zero values.** A const like `snapshotStateNotStarted int32 = 0` names a state that nothing assigns, because the atomic starts at 0. Report it as kept, not as dead.

## Report

Give the report in your reply; don't write it to a file unless the user asks. Use this structure. Every item gets a file:line and a one-line proof (who calls it, or that nothing does).

```markdown
## Dead code in <component>

**Dead in production**
1. **`Name`** (`file.go:NN`): <why it's dead>. Fix: <delete / inline / make explicit>. <Behaviour note if any.>

**Called only by tests**
- `Name` (`file.go:NN`): <tests that use it>. <Comment says "for diagnostics", if so.>

**Unused results**
- `func` (`file.go:NN`): <result> is never read / always nil. <Callers, and whether a test asserts it.>

**Checked and kept**
- `Name`: <interface it satisfies / read by string in X / persisted / enum zero value>.

**Not run / limits**: <tools that failed, and why>.
```

Then ask which findings to fix. Recommend fixing the dead code and unused results. For the test-only items, recommend leaving them where they are. This team prefers not to move test-only accessors into `export_test.go`: the move is churn, and some accessors are deliberately kept for diagnostics. Only move them if the user asks.

## Applying fixes (only once the user agrees)

- Create a branch from a freshly fetched `origin/main`. Don't edit `main`.
- Follow CONTRIBUTING.md §3.4 for commit subjects: `<component>: <imperative, lowercase message>`, for example `aws_dynamodb_cdc: remove code the input never runs`. In the body, give a one-line reason for each removal. Don't edit `CHANGELOG.md`.
- Verify, then report each result:
  - `go build` and `go vet` on the package, with and without any build tags its tests use: `grep -l '^//go:build' <dir>/*.go`, which is usually `integration`.
  - `go test -count=1 ./internal/impl/<path>/...`
  - `golangci-lint run ./internal/impl/<path>/...`
  - Compile any conformance suites that import the package, such as `internal/plugins/cdctest`, with `go test -run XXX_none`.
- If commits split one file, stage hunks with a filtered `git diff` patch and `git apply --cached`; interactive `git add -p` isn't available. Check that each commit builds on its own in a temporary `git worktree`.
- Push and open a PR only when the user asks. Never force-push to `redpanda-data/connect`. To undo a pushed commit, add a `git revert` commit.

## Shell notes

- The user's shell is zsh, which doesn't split unquoted variables into words. Put loops over file lists in a bash script, or use `grep -r --include`.
- macOS ships bash 3.2: no `mapfile` and no associative arrays.
- `grep` may be ugrep. Use only flags both understand: `-r -n -w -l --include`.
- macOS has no `timeout` command; use the Bash tool's timeout instead.
