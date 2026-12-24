// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"debug/buildinfo"
	"encoding/json"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// resultSchemaVersion changes when a field of Result is renamed or removed.
// Adding a field does not change it.
const resultSchemaVersion = 1

// versionTimeout bounds the --version call of a binary. That call does not
// depend on the workload, so it is not a flag.
const versionTimeout = 30 * time.Second

// Statuses of a result.
const (
	// statusOK: messages were measured.
	statusOK = "ok"
	// statusNoSamples: the run logged no sample with messages.
	statusNoSamples = "no_samples"
	// statusFailed: the pipeline failed or the run was interrupted, see Error.
	statusFailed = "failed"
)

// Reasons a run ended.
const (
	stopExited      = "exited"
	stopIdle        = "idle"
	stopMaxDuration = "max_duration"
	stopInterrupted = "interrupted"
)

// Environment variables the suite's Taskfile hands to the run wrapper.
const (
	envRows        = "BENCH_ROWS"
	envRowBytes    = "BENCH_ROW_BYTES"
	envCores       = "BENCH_CORES"
	envIdleTimeout = "BENCH_IDLE_TIMEOUT"
	// envOutDir tells the pipeline where the files of the run go.
	envOutDir = "BENCH_OUT_DIR"
	// envVarPrefix marks a knob of the suite to record with the result.
	envVarPrefix = "BENCH_VAR_"
)

// Result is the document one run writes. Field names that also exist in the
// catalogue of the AWS harness (benchmarking/aws) are spelt the same way.
type Result struct {
	SchemaVersion int    `json:"schema_version"`
	Suite         string `json:"suite"`
	Component     string `json:"component"`
	Scenario      string `json:"scenario"`
	Status        string `json:"status"`
	// Error says why the status is not ok.
	Error string `json:"error,omitempty"`
	// Warnings say why an ok result may not mean what its labels say.
	Warnings []string `json:"warnings,omitempty"`

	// ConnectVersion is the git describe output of the measured tree, or the
	// version of the binary when the run was given one.
	ConnectVersion string `json:"connect_version"`
	// BuildSHA is the commit of the measured tree or binary. It is empty for
	// a released binary, which has only its version.
	BuildSHA string `json:"build_sha"`
	// GitDirty is set when tracked files had uncommitted changes, or when the
	// binary was built from a tree with some. The first counts for a binary
	// from elsewhere too, because the suite itself comes from this tree.
	GitDirty bool `json:"git_dirty"`

	// StartedAt and FinishedAt bound the run of the pipeline, without setup
	// and teardown. They include the time `go run` takes to build Connect.
	StartedAt       time.Time `json:"started_at"`
	FinishedAt      time.Time `json:"finished_at"`
	DurationSeconds float64   `json:"duration_seconds"`
	// StopReason says why the run ended: exited, idle, max_duration or
	// interrupted.
	StopReason string `json:"stop_reason,omitempty"`

	Host ResultHost `json:"host"`
	// Dataset is what was loaded, when the suite can say.
	Dataset *ResultDataset `json:"dataset,omitempty"`
	Env     ResultEnv      `json:"env"`
	// Vars are the knobs of the run: the suite's own, plus cores and
	// idle_timeout when they were set.
	Vars map[string]string `json:"vars,omitempty"`

	// Messages is the sum of the one-second samples: the number of messages
	// the pipeline processed.
	Messages int64 `json:"messages"`
	// Delivered is what the suite's verify command counted at the
	// destination after the run, for a suite that writes somewhere: the rows
	// in the table, the records in the topic. Nil when the suite has no
	// verify command or the count failed.
	Delivered *int64 `json:"delivered,omitempty"`
	// Metrics is what the suite measured itself, for a suite where throughput
	// is not the point. The suite owns its shape. Nil when it wrote none.
	Metrics json.RawMessage `json:"metrics,omitempty"`
	// Summary aggregates the active window of the run.
	Summary Summary `json:"summary"`
	// Total is the lifetime average the benchmark processor logs at shutdown.
	Total   *Total   `json:"total,omitempty"`
	Samples []Sample `json:"samples,omitempty"`

	// ResultPath and LogPath are relative to the repository root.
	ResultPath string `json:"result_path,omitempty"`
	LogPath    string `json:"log_path,omitempty"`
}

// ResultHost describes the machine the run was measured on.
type ResultHost struct {
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	CPUs      int    `json:"cpus"`
	GoVersion string `json:"go_version"`
}

// ResultDataset is the size of the data the scenario loaded.
type ResultDataset struct {
	Rows     int64 `json:"rows,omitempty"`
	RowBytes int64 `json:"row_bytes,omitempty"`
}

// ResultEnv holds the runtime limits the pipeline ran under.
type ResultEnv struct {
	GOMAXPROCS int    `json:"gomaxprocs"`
	GOMEMLIMIT string `json:"gomemlimit,omitempty"`
}

func hostInfo() ResultHost {
	return ResultHost{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GoVersion: runtime.Version()}
}

// treeInfo says which source code was measured.
type treeInfo struct {
	version string
	sha     string
	// dirty means that sha does not say everything: there were uncommitted
	// changes on top of it.
	dirty bool
}

// gitInfo describes the tree at root. Every value is empty outside a git
// checkout.
func gitInfo(root string) treeInfo {
	git := func(args ...string) string {
		out, err := exec.Command("git", append([]string{"-C", root}, args...)...).Output()
		if err != nil {
			return ""
		}
		return strings.TrimSpace(string(out))
	}
	sha := git("rev-parse", "HEAD")
	if sha == "" {
		return treeInfo{}
	}
	return treeInfo{
		// Only release tags: the repository also tags its Go submodules
		// (public/bundle/enterprise/v4.x.y), which can be the nearest tag.
		version: git("describe", "--tags", "--match", "v[0-9]*", "--always"),
		sha:     sha,
		dirty:   git("status", "--porcelain", "--untracked-files=no") != "",
	}
}

// applyVersion records which version of Connect is measured: binary, or a build
// of the checkout at root when binary is empty. The suite always comes from the
// checkout, so uncommitted changes there count for a binary too.
func (r *Result) applyVersion(ctx context.Context, root, binary string) {
	tree := gitInfo(root)
	if binary != "" {
		suiteDirty := tree.dirty
		tree = binaryInfo(ctx, binary)
		tree.dirty = tree.dirty || suiteDirty
		if tree.version == "" && tree.sha == "" {
			r.Warnings = append(r.Warnings, binary+" does not say which version it is")
		}
	}
	r.ConnectVersion, r.BuildSHA, r.GitDirty = tree.version, tree.sha, tree.dirty
}

// binaryInfo describes the tree that a Connect binary was built from. A local
// build has its commit in its build information. A release does not, and
// prints its version instead. Every value is empty when neither says.
func binaryInfo(ctx context.Context, path string) treeInfo {
	var t treeInfo
	if info, err := buildinfo.ReadFile(path); err == nil {
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				t.sha = s.Value
			case "vcs.modified":
				t.dirty = s.Value == "true"
			}
		}
		if t.sha != "" {
			t.version = info.Main.Version
			return t
		}
	}
	ctx, cancel := context.WithTimeout(ctx, versionTimeout)
	defer cancel()
	out, _ := exec.CommandContext(ctx, path, "--version").Output()
	for line := range strings.Lines(string(out)) {
		if v, ok := strings.CutPrefix(line, "Version:"); ok && strings.TrimSpace(v) != "" {
			t.version = "v" + strings.TrimPrefix(strings.TrimSpace(v), "v")
		}
	}
	return t
}

// applyEnviron fills the parts of a result that come from the environment
// the suite's Taskfile built for the run.
func (r *Result) applyEnviron(environ []string) {
	env := map[string]string{}
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok {
			env[k] = v
		}
	}
	positive := func(name string) int64 {
		n, err := strconv.ParseInt(env[name], 10, 64)
		if err != nil || n <= 0 {
			return 0
		}
		return n
	}

	if rows, rowBytes := positive(envRows), positive(envRowBytes); rows > 0 || rowBytes > 0 {
		r.Dataset = &ResultDataset{Rows: rows, RowBytes: rowBytes}
	}

	r.Env = ResultEnv{GOMAXPROCS: runtime.NumCPU(), GOMEMLIMIT: env["GOMEMLIMIT"]}
	if n := positive("GOMAXPROCS"); n > 0 {
		r.Env.GOMAXPROCS = int(n)
	}
	if n := positive(envCores); n > 0 {
		r.Env.GOMAXPROCS = int(n)
	}

	vars := map[string]string{}
	for k, v := range env {
		if name, ok := strings.CutPrefix(k, envVarPrefix); ok && name != "" && v != "" {
			vars[strings.ToLower(name)] = v
		}
	}
	if v := env[envCores]; v != "" {
		vars["cores"] = v
	}
	if v := env[envIdleTimeout]; v != "" {
		vars["idle_timeout"] = v
	}
	if len(vars) > 0 {
		r.Vars = vars
	}
}
