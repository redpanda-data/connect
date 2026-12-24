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

//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests run the shared Taskfile (taskfiles/bench-suite.yml) and the
// root bench tasks for real, with the task binary, against a fixture suite
// whose pipeline is a shell script. They need neither Docker nor Connect.

const (
	fakeOK      = echoBusy + "\n" + echoBusy + "\n" + echoBusy + "\n" + echoTotal + "\n"
	fakeFails   = "exit 3\n"
	fakeForever = "while :; do " + echoBusy + "; sleep 0.2; done\n"
)

type e2eFixture struct {
	root string
	dir  string
	name string
}

// newE2EFixture creates a suite under <repo>/target, inside the Go module
// like a real suite, and removes it and its results when the test ends.
func newE2EFixture(t *testing.T, name, fakeScript string) e2eFixture {
	t.Helper()
	if _, err := exec.LookPath("task"); err != nil {
		t.Skip("the task binary is not on PATH")
	}
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	require.NoError(t, err)
	// Not t.TempDir(): the suite has to be inside the module, so that the
	// shared Taskfile is two directories up and `go run` works from it.
	dir := filepath.Join(root, "target", "bench-e2e-"+name)
	results := filepath.Join(root, filepath.FromSlash(resultsDir), name)
	require.NoError(t, os.RemoveAll(dir))
	require.NoError(t, os.RemoveAll(results))
	require.NoError(t, os.MkdirAll(dir, 0o755))
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
		_ = os.RemoveAll(results)
	})

	files := map[string]string{
		"README.md": "# Fixture\n",
		"fake.sh":   fakeScript,
		manifestFile: `name: ` + name + `
component: generate
kind: pipeline
summary: Fixture for the end-to-end tests of the shared Taskfile
requires:
  tools: [sh]
scenarios:
  - name: default
    max_duration: 1m
`,
		taskfileName: `version: '3'
includes:
  std:
    taskfile: ../../taskfiles/bench-suite.yml
    flatten: true
vars:
  SCENARIO: '{{.SCENARIO | default "default"}}'
  ROWS: '{{.ROWS | default "450"}}'
  BATCH: '{{.BATCH | default "100"}}'
env:
  BENCH_VAR_BATCH: '{{.BATCH}}'
tasks:
  bench:up: {cmd: echo up >> steps.log}
  bench:load: {cmd: echo load >> steps.log}
  bench:reset: {cmd: echo reset >> steps.log}
  bench:down: {cmd: echo down >> steps.log}
  bench:run:
    cmds:
      - task: bench:measure
        vars: {CMD: sh ./fake.sh}
`,
	}
	for file, content := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644))
	}
	return e2eFixture{root: root, dir: dir, name: name}
}

// task runs the task binary in dir and returns its combined output.
func runTaskIn(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "task", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (f e2eFixture) steps(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(f.dir, "steps.log"))
	require.NoError(t, err)
	return strings.Join(strings.Fields(string(raw)), " ")
}

// runFile returns the path of a file of the fixture's only run, or "" when
// the run has not written it yet.
func (f e2eFixture) runFile(name string) string {
	matches, _ := filepath.Glob(filepath.Join(f.root, filepath.FromSlash(resultsDir), f.name, "default", "*", name))
	if len(matches) == 0 {
		return ""
	}
	return matches[len(matches)-1]
}

func (f e2eFixture) result(t *testing.T) Result {
	t.Helper()
	path := f.runFile(resultFile)
	require.NotEmpty(t, path, "the run wrote no %s", resultFile)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var res Result
	require.NoError(t, json.Unmarshal(raw, &res))
	return res
}

func TestSharedIncludeEndToEnd(t *testing.T) {
	f := newE2EFixture(t, "e2e_start", fakeOK)

	out, err := runTaskIn(t, f.dir, "bench:start", "ROWS=1000", "BATCH=5000", "CORES=2")
	require.NoError(t, err, out)
	assert.Equal(t, "down up load reset down", f.steps(t))

	res := f.result(t)
	assert.Equal(t, statusOK, res.Status)
	assert.Equal(t, stopExited, res.StopReason)
	assert.Equal(t, "e2e_start", res.Suite)
	assert.Equal(t, "default", res.Scenario)
	assert.Equal(t, int64(3000), res.Messages)
	require.NotNil(t, res.Dataset)
	assert.Equal(t, int64(1000), res.Dataset.Rows)
	assert.Equal(t, 2, res.Env.GOMAXPROCS)
	assert.Equal(t, map[string]string{"batch": "5000", "cores": "2", "idle_timeout": "30s"}, res.Vars)
	assert.NotEmpty(t, res.BuildSHA)
}

func TestSharedIncludeDefaults(t *testing.T) {
	f := newE2EFixture(t, "e2e_defaults", fakeOK)

	// The suite's own defaults reach the result when nothing is passed.
	out, err := runTaskIn(t, f.dir, "bench:start")
	require.NoError(t, err, out)
	res := f.result(t)
	require.NotNil(t, res.Dataset)
	assert.Equal(t, int64(450), res.Dataset.Rows)
	assert.Equal(t, map[string]string{"batch": "100", "idle_timeout": "30s"}, res.Vars)
}

func TestSharedIncludeTearsDownOnFailure(t *testing.T) {
	f := newE2EFixture(t, "e2e_failure", fakeFails)

	out, err := runTaskIn(t, f.dir, "bench:start")
	require.Error(t, err, out)
	assert.Equal(t, "down up load reset down", f.steps(t))
	res := f.result(t)
	assert.Equal(t, statusFailed, res.Status)
	assert.Contains(t, res.Error, "exit status 3")
}

func TestSharedIncludeUnknownScenario(t *testing.T) {
	f := newE2EFixture(t, "e2e_scenario", fakeOK)

	out, err := runTaskIn(t, f.dir, "bench:start", "SCENARIO=nope")
	require.Error(t, err, out)
	assert.Contains(t, out, `no scenario "nope"`)
	// Nothing was started.
	assert.Equal(t, "down", f.steps(t))
}

func TestSharedIncludeKeep(t *testing.T) {
	f := newE2EFixture(t, "e2e_keep", fakeOK)

	out, err := runTaskIn(t, f.dir, "bench:start", "KEEP=1")
	require.NoError(t, err, out)
	assert.Equal(t, "down up load reset", f.steps(t))
}

func TestSharedIncludeRerun(t *testing.T) {
	f := newE2EFixture(t, "e2e_rerun", fakeOK)

	out, err := runTaskIn(t, f.dir, "bench:rerun")
	require.NoError(t, err, out)
	assert.Equal(t, "reset", f.steps(t))
	assert.Equal(t, statusOK, f.result(t).Status)
}

// addTaskfileVar adds a top-level variable to the fixture's Taskfile.
func (f e2eFixture) addTaskfileVar(t *testing.T, line string) {
	t.Helper()
	path := filepath.Join(f.dir, taskfileName)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	patched := strings.Replace(string(raw), "vars:\n", "vars:\n  "+line+"\n", 1)
	require.NotEqual(t, string(raw), patched)
	require.NoError(t, os.WriteFile(path, []byte(patched), 0o644))
}

// A source that is slow to produce its first message needs a longer idle
// timeout than the shared default: its suite sets one in its own Taskfile.
func TestSharedIncludeSuiteIdleTimeoutDefault(t *testing.T) {
	f := newE2EFixture(t, "e2e_idle_timeout", fakeOK)
	f.addTaskfileVar(t, `IDLE_TIMEOUT: '{{.IDLE_TIMEOUT | default "120s"}}'`)

	out, err := runTaskIn(t, f.dir, "bench:rerun")
	require.NoError(t, err, out)
	assert.Equal(t, "120s", f.result(t).Vars["idle_timeout"])

	// The command line still wins over the suite's default.
	out, err = runTaskIn(t, f.dir, "bench:rerun", "IDLE_TIMEOUT=10s")
	require.NoError(t, err, out)
	assert.Equal(t, "10s", f.result(t).Vars["idle_timeout"])
}

// A suite whose pipeline cannot stop by itself asks the helper to interrupt
// it on idle, by default, in its own Taskfile.
func TestSharedIncludeSuiteIdleSamplesDefault(t *testing.T) {
	f := newE2EFixture(t, "e2e_idle_samples", echoBusy+"\nwhile :; do "+echoIdle+"; sleep 0.05; done\n")
	f.addTaskfileVar(t, `IDLE_SAMPLES: '{{.IDLE_SAMPLES | default "2"}}'`)

	out, err := runTaskIn(t, f.dir, "bench:rerun")
	require.NoError(t, err, out)
	res := f.result(t)
	assert.Equal(t, stopIdle, res.StopReason)
	assert.Equal(t, statusOK, res.Status)
}

// A suite that writes somewhere declares VERIFY, a command that counts what
// reached the destination; the helper records the count with the result. The
// command has quotes and a pipe, as a real one would.
func TestSharedIncludeSuiteVerify(t *testing.T) {
	f := newE2EFixture(t, "e2e_verify", fakeOK)
	f.addTaskfileVar(t, `VERIFY: 'echo "3000 rows" | cut -d" " -f1'`)

	out, err := runTaskIn(t, f.dir, "bench:rerun", "ROWS=3000")
	require.NoError(t, err, out)
	res := f.result(t)
	require.NotNil(t, res.Delivered, out)
	assert.Equal(t, int64(3000), *res.Delivered)
	assert.Empty(t, res.Warnings)
}

// BIN runs a binary that was built elsewhere, so that an old version can be
// measured. It is passed on from the root tasks too.
func TestSharedIncludeBin(t *testing.T) {
	f := newE2EFixture(t, "e2e_bin", fakeOK)
	path := filepath.Join(f.dir, taskfileName)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	patched := strings.Replace(string(raw), `- task: bench:measure
        vars: {CMD: sh ./fake.sh}`, `- task: bench:connect
        vars: {CONFIG: ./benchmark_config.yaml}`, 1)
	require.NotEqual(t, string(raw), patched)
	require.NoError(t, os.WriteFile(path, []byte(patched), 0o644))

	bin := writeScript(t, `if [ "$1" = --version ]; then echo "Version: 4.115.7"; exit; fi
echo "args: $*, binary: $BENCH_CONNECT_BIN"
`+fakeOK)
	rel, err := filepath.Rel(f.root, f.dir)
	require.NoError(t, err)
	out, err := runTaskIn(t, f.root, "bench:start", "SUITE="+filepath.ToSlash(rel), "ROWS=3000", "BIN="+bin)
	require.NoError(t, err, out)
	assert.Contains(t, out, "args: run ./benchmark_config.yaml, binary: "+bin)
	assert.NotContains(t, out, "go build")
	res := f.result(t)
	assert.Equal(t, "v4.115.7", res.ConnectVersion)
	assert.Empty(t, res.Warnings)
}

func TestSharedIncludeBadBin(t *testing.T) {
	f := newE2EFixture(t, "e2e_bad_bin", fakeOK)

	out, err := runTaskIn(t, f.dir, "bench:start", "BIN="+filepath.Join(f.dir, "missing"))
	require.Error(t, err, out)
	assert.Contains(t, out, "the binary to measure cannot run")
	// Nothing was started.
	assert.Equal(t, "down", f.steps(t))
}

func TestSharedIncludeInterrupt(t *testing.T) {
	f := newE2EFixture(t, "e2e_interrupt", fakeForever)

	var out bytes.Buffer
	cmd := exec.Command("task", "bench:start")
	cmd.Dir = f.dir
	cmd.Stdout = &out
	cmd.Stderr = &out
	// Ctrl-C in a terminal reaches the whole foreground process group: task,
	// go run and the helper. The same is done here.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })

	require.Eventually(t, func() bool {
		path := f.runFile(logFile)
		if path == "" {
			return false
		}
		raw, err := os.ReadFile(path)
		return err == nil && bytes.Contains(raw, []byte("rolling stats"))
	}, 3*time.Minute, 50*time.Millisecond, "the pipeline never logged a sample:\n%s", &out)

	require.NoError(t, syscall.Kill(-cmd.Process.Pid, syscall.SIGINT))
	select {
	case err := <-done:
		require.Error(t, err, out.String())
	case <-time.After(time.Minute):
		t.Fatalf("task did not exit after the interrupt:\n%s", out.String())
	}

	assert.Equal(t, "down up load reset down", f.steps(t), out.String())
	res := f.result(t)
	assert.Equal(t, stopInterrupted, res.StopReason)
	assert.Equal(t, statusFailed, res.Status)
}

func TestRootTasks(t *testing.T) {
	f := newE2EFixture(t, "e2e_root", fakeOK)

	out, err := runTaskIn(t, f.root, "bench:check")
	require.NoError(t, err, out)
	assert.Contains(t, out, "suites checked, 0 failed")

	out, err = runTaskIn(t, f.root, "--silent", "bench:list", "--", "--json")
	require.NoError(t, err, out)
	var suites []map[string]any
	require.NoError(t, json.Unmarshal([]byte(out[strings.Index(out, "["):]), &suites), out)
	assert.NotEmpty(t, suites)

	// A suite is run from the root by its directory, with its variables and,
	// after --, its own knobs.
	rel, err := filepath.Rel(f.root, f.dir)
	require.NoError(t, err)
	out, err = runTaskIn(t, f.root, "bench:start", "SUITE="+filepath.ToSlash(rel), "ROWS=77", "--", "BATCH=9")
	require.NoError(t, err, out)
	assert.Equal(t, "down up load reset down", f.steps(t))
	res := f.result(t)
	assert.Equal(t, statusOK, res.Status)
	require.NotNil(t, res.Dataset)
	assert.Equal(t, int64(77), res.Dataset.Rows)
	assert.Equal(t, "9", res.Vars["batch"])

	out, err = runTaskIn(t, f.root, "bench:start")
	require.Error(t, err, out)
	assert.Contains(t, out, "SUITE")
}
