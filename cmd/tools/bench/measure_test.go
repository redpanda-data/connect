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
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// The lines a benchmark processor logs, as shell commands.
	echoBusy  = `echo 'level=info msg="rolling stats: 1000 msg/sec, 2.0 MB/sec" msg/sec=1000 bytes/sec=2e+06'`
	echoIdle  = `echo 'level=info msg="rolling stats: 0 msg/sec, 0 B/sec" msg/sec=0 bytes/sec=0'`
	echoTotal = `echo 'level=info msg="total stats: 900 msg/sec, 1.8 MB/sec" msg/sec=900 bytes/sec=1.8e+06'`
)

// measureFixture is a suite in a temporary root with options that run a
// shell script as the pipeline.
func measureFixture(t *testing.T, script string) (root string, opts measureOptions) {
	t.Helper()
	root = t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)
	require.Len(t, suites, 1)
	scenario, err := suites[0].scenario("")
	require.NoError(t, err)
	return root, measureOptions{
		Suite:       suites[0],
		Scenario:    scenario,
		OutDir:      filepath.Join(root, "out"),
		MaxDuration: 30 * time.Second,
		Command:     []string{"sh", "-c", script},
		Dir:         suites[0].abs,
		Environ:     []string{"PATH=" + os.Getenv("PATH")},
		Stderr:      io.Discard,
	}
}

// readResult returns the result document measure wrote.
func readResult(t *testing.T, opts measureOptions) Result {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(opts.OutDir, "result.json"))
	require.NoError(t, err)
	var res Result
	require.NoError(t, json.Unmarshal(raw, &res))
	return res
}

func TestMeasureExitsByItself(t *testing.T) {
	root, opts := measureFixture(t, strings.Join([]string{echoBusy, echoBusy, echoBusy, echoTotal}, "; "))

	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	assert.Empty(t, res.Error)
	assert.Equal(t, stopExited, res.StopReason)
	assert.Equal(t, int64(3000), res.Messages)
	assert.Equal(t, 3, res.Summary.Samples)
	assert.InDelta(t, 1000, res.Summary.MedianMsgPerSec, 0.001)
	require.NotNil(t, res.Total)
	assert.InDelta(t, 900, res.Total.MsgPerSec, 0.001)
	assert.Len(t, res.Samples, 3)

	assert.Equal(t, resultSchemaVersion, res.SchemaVersion)
	assert.Equal(t, "widget_cdc", res.Suite)
	assert.Equal(t, "widget_cdc", res.Component)
	assert.Equal(t, "snapshot", res.Scenario)
	assert.Equal(t, runtime.GOARCH, res.Host.Arch)
	assert.False(t, res.StartedAt.IsZero())
	assert.False(t, res.FinishedAt.Before(res.StartedAt))
	assert.Equal(t, "out/result.json", res.ResultPath)
	assert.Equal(t, "out/run.log", res.LogPath)

	written := readResult(t, opts)
	assert.Equal(t, statusOK, written.Status)
	assert.Len(t, written.Samples, 3)

	log, err := os.ReadFile(filepath.Join(opts.OutDir, "run.log"))
	require.NoError(t, err)
	assert.Equal(t, 4, strings.Count(string(log), "\n"))
	assert.Contains(t, string(log), "total stats: 900 msg/sec")
}

func TestMeasureRunsInTheSuiteDirectory(t *testing.T) {
	root, opts := measureFixture(t, echoBusy+"; pwd > where.txt")
	_, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.FileExists(t, filepath.Join(opts.Suite.abs, "where.txt"))
}

func TestMeasureDefaultOutputDirectory(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	opts.OutDir = ""
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Regexp(t, `^target/bench/widget_cdc/snapshot/\d{8}T\d{6}Z/result\.json$`, res.ResultPath)
	assert.FileExists(t, filepath.Join(root, filepath.FromSlash(res.ResultPath)))
}

func TestMeasureNoSamples(t *testing.T) {
	root, opts := measureFixture(t, "echo hello")
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusNoSamples, res.Status)
	assert.Contains(t, res.Error, "benchmark processor")
	assert.Equal(t, int64(0), res.Messages)
	assert.Equal(t, statusNoSamples, readResult(t, opts).Status)

	// Samples without a message are not a measurement either.
	root, opts = measureFixture(t, echoIdle+"; "+echoIdle)
	res, err = measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusNoSamples, res.Status)
}

func TestMeasureNoSamplesSaysWhenTheRunWasCutShort(t *testing.T) {
	root, opts := measureFixture(t, "sleep 30")
	opts.MaxDuration = 300 * time.Millisecond
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusNoSamples, res.Status)
	assert.Equal(t, stopMaxDuration, res.StopReason)
	// Not the pipeline's fault: it never got to log anything.
	assert.Contains(t, res.Error, "maximum duration of 300ms")
}

// A rerun given another SCENARIO or ROWS than the load would otherwise be an
// ok result with the wrong label.
func TestMeasureWarnsWhenMessagesDifferFromRows(t *testing.T) {
	script := strings.Join([]string{echoBusy, echoBusy, echoBusy}, "; ")

	root, opts := measureFixture(t, script)
	opts.Environ = append(opts.Environ, "BENCH_ROWS=5000")
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "3000 messages")
	assert.Contains(t, res.Warnings[0], "5000 rows")
	assert.Equal(t, res.Warnings, readResult(t, opts).Warnings)

	root, opts = measureFixture(t, script)
	opts.Environ = append(opts.Environ, "BENCH_ROWS=3000")
	res, err = measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Empty(t, res.Warnings)

	// A suite that does not say how many rows it loaded is not checked.
	root, opts = measureFixture(t, script)
	res, err = measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Empty(t, res.Warnings)

	// A run cut at its maximum duration did not read everything: the count
	// says nothing about the label.
	root, opts = measureFixture(t, "while :; do "+echoBusy+"; sleep 0.2; done")
	opts.MaxDuration = time.Second
	opts.Environ = append(opts.Environ, "BENCH_ROWS=5000")
	res, err = measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Empty(t, res.Warnings)
}

func TestMeasureFailedCommand(t *testing.T) {
	root, opts := measureFixture(t, echoBusy+"; exit 3")
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusFailed, res.Status)
	assert.Contains(t, res.Error, "exit status 3")
	assert.Equal(t, stopExited, res.StopReason)
	assert.Equal(t, statusFailed, readResult(t, opts).Status)
}

func TestMeasureCommandThatCannotStart(t *testing.T) {
	root, opts := measureFixture(t, "")
	opts.Command = []string{"no-such-command-con649"}
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusFailed, res.Status)
	assert.Contains(t, res.Error, "no-such-command-con649")
	assert.Equal(t, statusFailed, readResult(t, opts).Status)
}

func TestMeasureIdleInterrupt(t *testing.T) {
	root, opts := measureFixture(t, echoBusy+"; "+echoBusy+"; while :; do "+echoIdle+"; sleep 0.05; done")
	opts.IdleSamples = 2
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	assert.Equal(t, stopIdle, res.StopReason)
	assert.Equal(t, int64(2000), res.Messages)
	assert.Equal(t, 2, res.Summary.Samples)
}

func TestMeasureIdleInterruptWaitsForTheFirstMessage(t *testing.T) {
	// A source that is slow to start is not idle: five empty samples, then
	// messages, then the idle tail that ends the run.
	script := "for i in 1 2 3 4 5; do " + echoIdle + "; done; " + echoBusy + "; while :; do " + echoIdle + "; sleep 0.05; done"
	root, opts := measureFixture(t, script)
	opts.IdleSamples = 2
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	assert.Equal(t, stopIdle, res.StopReason)
	assert.Equal(t, int64(1000), res.Messages)
}

func TestMeasureMaxDuration(t *testing.T) {
	root, opts := measureFixture(t, "while :; do "+echoBusy+"; sleep 0.2; done")
	opts.MaxDuration = time.Second
	start := time.Now()
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 10*time.Second)
	assert.Equal(t, statusOK, res.Status)
	assert.Equal(t, stopMaxDuration, res.StopReason)
	assert.Positive(t, res.Messages)
}

func TestMeasureMaxDurationDefaultsToTheScenario(t *testing.T) {
	root, opts := measureFixture(t, "while :; do "+echoBusy+"; sleep 0.2; done")
	opts.MaxDuration = 0
	opts.Scenario.MaxDuration = "1s"
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, stopMaxDuration, res.StopReason)
}

func TestMeasureInterrupted(t *testing.T) {
	root, opts := measureFixture(t, "while :; do "+echoBusy+"; sleep 0.2; done")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		// Interrupt once the pipeline has logged its first sample.
		logPath := filepath.Join(opts.OutDir, "run.log")
		for ctx.Err() == nil {
			if raw, err := os.ReadFile(logPath); err == nil && bytes.Contains(raw, []byte("rolling stats")) {
				cancel()
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	res, err := measure(ctx, root, opts)
	require.NoError(t, err)
	assert.Equal(t, stopInterrupted, res.StopReason)
	assert.Equal(t, statusFailed, res.Status)
	assert.Contains(t, res.Error, "interrupted")
	assert.Positive(t, res.Messages)

	written := readResult(t, opts)
	assert.Equal(t, stopInterrupted, written.StopReason)
}

func TestMeasureRecordsEnv(t *testing.T) {
	root, opts := measureFixture(t, echoBusy+`; echo "rows=$BENCH_ROWS knob=$BENCH_VAR_BATCH" > env.txt`)
	opts.Environ = append(opts.Environ,
		"BENCH_ROWS=1000", "BENCH_ROW_BYTES=520", "BENCH_CORES=2", "BENCH_IDLE_TIMEOUT=10s",
		"BENCH_VAR_BATCH=5000", "BENCH_VAR_EMPTY=", "GOMEMLIMIT=4GiB")
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)

	require.NotNil(t, res.Dataset)
	assert.Equal(t, ResultDataset{Rows: 1000, RowBytes: 520}, *res.Dataset)
	assert.Equal(t, ResultEnv{GOMAXPROCS: 2, GOMEMLIMIT: "4GiB"}, res.Env)
	assert.Equal(t, map[string]string{"batch": "5000", "cores": "2", "idle_timeout": "10s"}, res.Vars)

	// The pipeline sees the same environment.
	seen, err := os.ReadFile(filepath.Join(opts.Suite.abs, "env.txt"))
	require.NoError(t, err)
	assert.Equal(t, "rows=1000 knob=5000\n", string(seen))
}

func TestMeasureOmitsDataset(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Nil(t, res.Dataset)
	assert.Equal(t, ResultEnv{GOMAXPROCS: runtime.NumCPU()}, res.Env)
	assert.Empty(t, res.Vars)

	raw, err := os.ReadFile(filepath.Join(opts.OutDir, "result.json"))
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(raw, &doc))
	assert.NotContains(t, doc, "dataset")
	assert.NotContains(t, doc, "vars")
	assert.Contains(t, doc, "messages")
}

func TestRunMeasureExitCode(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	var stdout bytes.Buffer
	require.NoError(t, runMeasure(t.Context(), &stdout, root, opts))

	// Stdout carries the result without its samples; the file keeps them.
	var doc map[string]any
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &doc))
	assert.Equal(t, statusOK, doc["status"])
	assert.NotContains(t, doc, "samples")
	assert.Len(t, readResult(t, opts).Samples, 1)

	root, opts = measureFixture(t, "echo hello")
	stdout.Reset()
	err := runMeasure(t.Context(), &stdout, root, opts)
	require.ErrorContains(t, err, statusNoSamples)
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &doc))
	assert.Equal(t, statusNoSamples, doc["status"])

	root, opts = measureFixture(t, "exit 3")
	stdout.Reset()
	require.ErrorContains(t, runMeasure(t.Context(), &stdout, root, opts), statusFailed)
}

func TestMeasureVerifyRecordsDelivered(t *testing.T) {
	root, opts := measureFixture(t, strings.Join([]string{echoBusy, echoBusy, echoBusy}, "; "))
	opts.Environ = append(opts.Environ, "BENCH_ROWS=3000")
	opts.Verify = "echo ' 3000 '"

	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	require.NotNil(t, res.Delivered)
	assert.Equal(t, int64(3000), *res.Delivered)
	assert.Empty(t, res.Warnings)
}

func TestMeasureVerifyRunsInTheSuiteDirectoryWithTheEnvironment(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	opts.Environ = append(opts.Environ, "WHO=verify")
	opts.Verify = `pwd > verified.txt; echo "$WHO" >> verified.txt; echo 1000`

	_, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(opts.Suite.abs, "verified.txt"))
	require.NoError(t, err)
	assert.Contains(t, string(raw), "verify")
}

func TestMeasureVerifyMismatchWarns(t *testing.T) {
	root, opts := measureFixture(t, strings.Join([]string{echoBusy, echoBusy, echoBusy}, "; "))
	opts.Environ = append(opts.Environ, "BENCH_ROWS=3000")
	opts.Verify = "echo 2500"

	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	require.NotNil(t, res.Delivered)
	assert.Equal(t, int64(2500), *res.Delivered)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "2500")
	assert.Contains(t, res.Warnings[0], "3000")
}

func TestMeasureVerifyWithoutDatasetComparesMessages(t *testing.T) {
	root, opts := measureFixture(t, strings.Join([]string{echoBusy, echoBusy}, "; "))
	opts.Verify = "echo 1500"

	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "1500")
	assert.Contains(t, res.Warnings[0], "2000")
}

func TestMeasureVerifyFailureWarns(t *testing.T) {
	for name, verify := range map[string]string{
		"exit code":   "echo 3000; exit 3",
		"not a count": "echo lots",
		"empty":       "true",
	} {
		t.Run(name, func(t *testing.T) {
			root, opts := measureFixture(t, strings.Join([]string{echoBusy, echoBusy, echoBusy}, "; "))
			opts.Environ = append(opts.Environ, "BENCH_ROWS=3000")
			opts.Verify = verify

			res, err := measure(t.Context(), root, opts)
			require.NoError(t, err)
			assert.Equal(t, statusOK, res.Status)
			assert.Nil(t, res.Delivered)
			require.Len(t, res.Warnings, 1)
			assert.Contains(t, res.Warnings[0], "could not count what the pipeline delivered")
		})
	}
}

func TestMeasureVerifySkippedWhenNotOK(t *testing.T) {
	root, opts := measureFixture(t, "exit 1")
	opts.Verify = "echo 1 > verify-ran.txt; echo 1"

	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusFailed, res.Status)
	assert.Nil(t, res.Delivered)
	assert.NoFileExists(t, filepath.Join(opts.Suite.abs, "verify-ran.txt"))
}

// A run stopped at max_duration did not drain its source: the destination is
// compared with what the pipeline processed, not with the rows loaded.
func TestMeasureVerifyAfterMaxDurationComparesMessages(t *testing.T) {
	root, opts := measureFixture(t, fakeForever)
	opts.MaxDuration = 1500 * time.Millisecond
	opts.Environ = append(opts.Environ, "BENCH_ROWS=1000000")

	// The count is only known once the run is over: verify echoes what the
	// pipeline processed, read back from the log the helper wrote.
	opts.Verify = `grep -c 'rolling stats' ` + filepath.Join(opts.OutDir, "run.log") + ` | awk '{print $1 * 1000}'`
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, stopMaxDuration, res.StopReason)
	require.NotNil(t, res.Delivered)
	assert.Equal(t, res.Messages, *res.Delivered)
	assert.Empty(t, res.Warnings)
}

// When the run was labelled with other rows than it processed, the existing
// warning already says so; verify compares with what was processed and does
// not add a second, wrong cause.
func TestMeasureVerifyAfterRowsMismatchComparesMessages(t *testing.T) {
	root, opts := measureFixture(t, strings.Join([]string{echoBusy, echoBusy}, "; "))
	opts.Environ = append(opts.Environ, "BENCH_ROWS=5000")
	opts.Verify = "echo 2000"

	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	require.NotNil(t, res.Delivered)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "labelled with 5000 rows")
}

func TestMeasureVerifyTimesOut(t *testing.T) {
	defer func(d time.Duration) { verifyTimeout = d }(verifyTimeout)
	verifyTimeout = 500 * time.Millisecond

	root, opts := measureFixture(t, echoBusy)
	// The grandchild keeps stdout open after sh is killed.
	opts.Verify = "sleep 5 & sleep 5; echo 1000"

	start := time.Now()
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 10*time.Second)
	assert.Nil(t, res.Delivered)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "could not count what the pipeline delivered")
}

func TestMeasureNamesTheBinaryThatRan(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	opts.Binary = writeScript(t, `echo "Version: 4.115.7"`)
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, "v4.115.7", res.ConnectVersion)
	assert.Empty(t, res.BuildSHA)
	assert.Empty(t, res.Warnings)
}

// A result that does not say what ran must not be recorded, and a warning is
// what keeps it out.
func TestMeasureWarnsWhenTheBinaryIsUnknown(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	opts.Binary = writeScript(t, "exit 1")
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Equal(t, statusOK, res.Status)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "does not say which version it is")
}

// The helper and the pipeline run in different directories, so a relative
// path would name two files.
func TestMeasureRejectsARelativeBinary(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	opts.Binary = "bin/connect"
	_, err := measure(t.Context(), root, opts)
	require.ErrorContains(t, err, "absolute path")
}

func TestMeasureKeepsTheMetricsOfTheSuite(t *testing.T) {
	root, opts := measureFixture(t, echoBusy+`; echo '{"latency": {"p99": 5.1}, "lost": 0}' > "$BENCH_OUT_DIR/metrics.json"`)
	_, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	res := readResult(t, opts)
	assert.JSONEq(t, `{"latency": {"p99": 5.1}, "lost": 0}`, string(res.Metrics))
	assert.Empty(t, res.Warnings)
}

// The output directory can be one that an earlier run used.
func TestMeasureIgnoresTheMetricsOfAnEarlierRun(t *testing.T) {
	root, opts := measureFixture(t, echoBusy)
	require.NoError(t, os.MkdirAll(opts.OutDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(opts.OutDir, metricsFile), []byte(`{"lost": 9}`), 0o644))
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Empty(t, res.Metrics)
	assert.Empty(t, res.Warnings)
}

func TestMeasureWarnsAboutUnreadableMetrics(t *testing.T) {
	root, opts := measureFixture(t, echoBusy+`; echo 'p99=5.1' > "$BENCH_OUT_DIR/metrics.json"`)
	res, err := measure(t.Context(), root, opts)
	require.NoError(t, err)
	assert.Empty(t, res.Metrics)
	require.Len(t, res.Warnings, 1)
	assert.Contains(t, res.Warnings[0], "metrics.json")
}
