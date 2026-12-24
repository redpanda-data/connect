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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	// resultsDir is where runs write, relative to the repository root. It is
	// git-ignored.
	resultsDir = "target/bench"
	resultFile = "result.json"
	logFile    = "run.log"
	// metricsFile is where the pipeline of a suite can leave metrics of its
	// own, as JSON, for the result document.
	metricsFile = "metrics.json"

	// stopGrace is how long an interrupted pipeline gets to shut down and log
	// its total stats before it is killed.
	stopGrace = 30 * time.Second
)

// verifyTimeout bounds the suite's verify command. A variable for the tests.
var verifyTimeout = 2 * time.Minute

// measureOptions describes one run of a suite's pipeline.
type measureOptions struct {
	Suite    *Suite
	Scenario Scenario
	// OutDir receives result.json and run.log. Empty means a timestamped
	// directory under target/bench.
	OutDir string
	// MaxDuration bounds the run. Zero means the scenario's.
	MaxDuration time.Duration
	// IdleSamples, when positive, interrupts the pipeline once it has seen
	// messages and then this many samples in a row without one. Zero leaves
	// the pipeline to stop by itself.
	IdleSamples int
	// Command is the pipeline, run in Dir with Environ.
	Command []string
	Dir     string
	// Binary is the Connect binary that Command runs, when it is not a build
	// of this checkout. The result then names its version.
	Binary string
	// Verify, when set, is a shell command run in Dir with Environ after an ok
	// run. It prints how many messages reached the destination, which the
	// result records as delivered.
	Verify string
	// Environ is the environment of the pipeline, and where the dataset and
	// the knobs of the run are read from. Nil means the helper's own.
	Environ []string
	// Stderr receives the output of the pipeline as it arrives.
	Stderr io.Writer
}

// measure runs the pipeline of a suite, collects the stats its benchmark
// processor logs, and writes the result document and the log. A pipeline that
// fails is a result with the status failed, not an error: the error is for
// what keeps the helper itself from doing its job.
func measure(ctx context.Context, root string, opts measureOptions) (*Result, error) {
	if len(opts.Command) == 0 {
		return nil, errors.New("no command to measure")
	}
	if opts.Environ == nil {
		opts.Environ = os.Environ()
	}
	if opts.Stderr == nil {
		opts.Stderr = io.Discard
	}
	if opts.Binary != "" && !filepath.IsAbs(opts.Binary) {
		return nil, fmt.Errorf("the binary to measure must be an absolute path, not %q", opts.Binary)
	}
	maxDuration := opts.MaxDuration
	if maxDuration <= 0 {
		maxDuration = opts.Scenario.maxDuration()
	}
	outDir := opts.OutDir
	if outDir == "" {
		outDir = filepath.Join(root, filepath.FromSlash(resultsDir), opts.Suite.Name, opts.Scenario.Name,
			time.Now().UTC().Format("20060102T150405Z"))
	}
	// The pipeline gets this path too, and runs in another directory.
	outDir, err := filepath.Abs(outDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	opts.Environ = append(slices.Clone(opts.Environ), envOutDir+"="+outDir)
	logPath := filepath.Join(outDir, logFile)
	resultPath := filepath.Join(outDir, resultFile)
	logW, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	defer logW.Close()

	res := &Result{
		SchemaVersion: resultSchemaVersion,
		Suite:         opts.Suite.Name,
		Component:     opts.Suite.Component,
		Scenario:      opts.Scenario.Name,
		Host:          hostInfo(),
		ResultPath:    relPath(root, resultPath),
		LogPath:       relPath(root, logPath),
	}
	tree := gitInfo(root)
	if opts.Binary != "" {
		suiteDirty := tree.dirty
		tree = binaryInfo(ctx, opts.Binary)
		tree.dirty = tree.dirty || suiteDirty
		if tree.version == "" && tree.sha == "" {
			res.Warnings = append(res.Warnings, opts.Binary+" does not say which version it is")
		}
	}
	res.ConnectVersion, res.BuildSHA, res.GitDirty = tree.version, tree.sha, tree.dirty
	res.applyEnviron(opts.Environ)

	stats, reason, runErr := runPipeline(ctx, opts, maxDuration, io.MultiWriter(opts.Stderr, logW), res)
	res.StopReason = reason
	res.Samples = stats.samples
	res.Total = stats.total
	res.Summary = summarise(stats.samples)
	res.Messages = messageCount(stats.samples)
	switch {
	case runErr != nil:
		res.Status = statusFailed
		res.Error = runErr.Error()
	case res.Summary.Samples == 0:
		res.Status = statusNoSamples
		if reason == stopMaxDuration {
			res.Error = fmt.Sprintf("the run was stopped at its maximum duration of %s before the pipeline logged a sample with messages: the source may be slow to start, or the scenario's max_duration too short", maxDuration)
		} else {
			res.Error = "the run logged no rolling stats with messages: check that the pipeline has a benchmark processor with interval: 1s and that data was loaded"
		}
	default:
		res.Status = statusOK
		// A pipeline that drained its source read every row. When the count
		// is not the one the run was given, the run was not given what was
		// loaded, and its scenario and dataset labels cannot be trusted.
		if res.Dataset != nil && res.Dataset.Rows > 0 && reason != stopMaxDuration && res.Messages != res.Dataset.Rows {
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"the pipeline processed %d messages but the run is labelled with %d rows: if the data was loaded with another SCENARIO, ROWS or ROW_BYTES than this run was given, the scenario and the dataset of this result are wrong",
				res.Messages, res.Dataset.Rows))
		}
		verifyDelivered(ctx, opts, res)
		readMetrics(filepath.Join(outDir, metricsFile), res)
	}
	for _, w := range res.Warnings {
		fmt.Fprintln(opts.Stderr, "warning: "+w)
	}

	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(resultPath, append(raw, '\n'), 0o644); err != nil {
		return nil, err
	}
	return res, nil
}

// verifyDelivered runs the suite's verify command, records the count it
// prints, and warns when it is not the number of messages the pipeline
// processed. The rows check in measure already compares those messages with
// the rows loaded. A count that cannot be read is a warning too, since the
// result then says nothing about what arrived.
func verifyDelivered(ctx context.Context, opts measureOptions, res *Result) {
	if opts.Verify == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, verifyTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", opts.Verify)
	// A killed sh can leave children holding stdout open: stop waiting for
	// them shortly after.
	cmd.WaitDelay = 2 * time.Second
	cmd.Dir = opts.Dir
	cmd.Env = opts.Environ
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err == nil {
		var n int64
		if n, err = strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); err == nil {
			res.Delivered = &n
		}
	}
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		res.Warnings = append(res.Warnings, fmt.Sprintf(
			"could not count what the pipeline delivered: the verify command %q: %s", opts.Verify, msg))
		return
	}
	if *res.Delivered != res.Messages {
		res.Warnings = append(res.Warnings, fmt.Sprintf(
			"the destination holds %d messages after the run, not the %d the pipeline processed: the pipeline lost or duplicated messages, or the destination was not empty",
			*res.Delivered, res.Messages))
	}
}

// readMetrics adds the metrics that the pipeline left at path, if any.
func readMetrics(path string, res *Result) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err == nil && !json.Valid(raw) {
		err = errors.New("not valid JSON")
	}
	if err != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("could not read the %s of the suite: %s", metricsFile, err))
		return
	}
	res.Metrics = raw
}

// runPipeline runs the command and feeds its output to the stats collector.
// It interrupts the command when the run is over for another reason than the
// command exiting, and returns why the run ended. The error is set when the
// run is not a measurement: the command failed or the run was interrupted.
func runPipeline(ctx context.Context, opts measureOptions, maxDuration time.Duration, out io.Writer, res *Result) (*statsCollector, string, error) {
	stats := &statsCollector{}

	pr, pw, err := os.Pipe()
	if err != nil {
		return stats, "", err
	}
	cmd := exec.Command(opts.Command[0], opts.Command[1:]...)
	cmd.Dir = opts.Dir
	cmd.Env = opts.Environ
	cmd.Stdout = pw
	cmd.Stderr = pw
	// The pipeline runs in its own process group so that stopping it reaches
	// the whole tree: go run, the Connect process and anything piped after it.
	setProcessGroup(cmd)

	res.StartedAt = time.Now().UTC()
	res.FinishedAt = res.StartedAt
	if err := cmd.Start(); err != nil {
		pw.Close()
		pr.Close()
		return stats, stopExited, fmt.Errorf("starting the pipeline: %w", err)
	}
	pw.Close()

	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		br := bufio.NewReader(pr)
		for {
			line, err := br.ReadString('\n')
			if line != "" {
				lines <- line
			}
			if err != nil {
				return
			}
		}
	}()
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	deadline := time.NewTimer(maxDuration)
	defer deadline.Stop()
	var grace <-chan time.Time
	interrupted := ctx.Done()

	reason := ""
	stop := func(why string) {
		if reason != "" {
			return
		}
		reason = why
		fmt.Fprintf(out, "==> stopping the pipeline: %s\n", why)
		interruptProcess(cmd)
		grace = time.After(stopGrace)
	}

	var waitErr error
	for lines != nil || exited != nil {
		select {
		case line, ok := <-lines:
			if !ok {
				lines = nil
				continue
			}
			_, _ = io.WriteString(out, line)
			if stats.add(line) && opts.IdleSamples > 0 && stats.trailingIdle() >= opts.IdleSamples {
				stop(stopIdle)
			}
		case waitErr = <-exited:
			exited = nil
			res.FinishedAt = time.Now().UTC()
			// Whatever still holds the pipe open is a stray child: the
			// output that matters is in by now.
			time.AfterFunc(2*time.Second, func() { pr.Close() })
		case <-deadline.C:
			stop(stopMaxDuration)
		case <-interrupted:
			interrupted = nil
			stop(stopInterrupted)
		case <-grace:
			grace = nil
			fmt.Fprintf(out, "==> the pipeline did not stop within %s, killing it\n", stopGrace)
			killProcess(cmd)
		}
	}
	pr.Close()
	res.DurationSeconds = res.FinishedAt.Sub(res.StartedAt).Seconds()

	switch reason {
	case "":
		// The pipeline ended by itself: its exit code is its own.
		if waitErr != nil {
			return stats, stopExited, fmt.Errorf("the pipeline failed: %w", waitErr)
		}
		return stats, stopExited, nil
	case stopInterrupted:
		return stats, reason, errors.New("the run was interrupted before the pipeline finished")
	default:
		// Idle or out of time: the pipeline was stopped on purpose, and how
		// it exits after an interrupt says nothing about the measurement.
		return stats, reason, nil
	}
}

// relPath returns path relative to root with forward slashes, or path itself
// when it is not under root.
func relPath(root, path string) string {
	if rel, err := filepath.Rel(realPath(root), realPath(path)); err == nil && !strings.HasPrefix(rel, "..") {
		return filepath.ToSlash(rel)
	}
	return path
}

// runMeasure measures, prints the result without its samples, and fails
// unless the run is a measurement.
func runMeasure(ctx context.Context, stdout io.Writer, root string, opts measureOptions) error {
	res, err := measure(ctx, root, opts)
	if err != nil {
		return err
	}
	printed := *res
	printed.Samples = nil
	if err := writeJSON(stdout, printed); err != nil {
		return err
	}
	if res.Status != statusOK {
		return fmt.Errorf("benchmark %s %s: %s: %s", res.Suite, res.Scenario, res.Status, res.Error)
	}
	return nil
}

func cmdMeasure(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("measure", flag.ExitOnError)
	suiteRef := fs.String("suite", "", "Suite to measure: its name or its directory")
	scenarioName := fs.String("scenario", "", "Scenario that runs (default: the first one of the suite)")
	outDir := fs.String("out", "", "Directory for result.json and run.log (default: target/bench/<suite>/<scenario>/<timestamp>)")
	maxDuration := fs.Duration("max-duration", 0, "Interrupt the pipeline after this long (default: the scenario's max_duration, or 10m)")
	verify := fs.String("verify", "", "Shell command, run in the suite's directory after an ok run, that prints how many messages reached the destination")
	binary := fs.String("binary", "", "Absolute path of the Connect binary that the command runs, when it is not a build of this checkout: the result then names its version")
	idleSamples := fs.Int("idle-samples", 0, "Interrupt the pipeline after this many samples in a row without a message, once messages have flowed (0: the pipeline stops by itself)")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: bench measure --suite DIR [flags] -- <command> [args...]")
		fs.PrintDefaults()
	}
	_ = fs.Parse(args)
	if *suiteRef == "" || fs.NArg() == 0 {
		fs.Usage()
		return errors.New("a suite and a command are required")
	}

	root, suites, err := loadSuites()
	if err != nil {
		return err
	}
	suite, err := findSuite(root, suites, *suiteRef)
	if err != nil {
		return err
	}
	if len(suite.Problems) > 0 {
		return fmt.Errorf("suite %s does not honour the benchmark contract: %s", suite.Dir, strings.Join(suite.Problems, "; "))
	}
	scenario, err := suite.scenario(*scenarioName)
	if err != nil {
		return err
	}

	// An interrupt of the helper is passed on to the pipeline, which runs in
	// a process group of its own, so that the result is still written.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	return runMeasure(ctx, stdout, root, measureOptions{
		Suite:       suite,
		Scenario:    scenario,
		OutDir:      *outDir,
		MaxDuration: *maxDuration,
		IdleSamples: *idleSamples,
		Verify:      *verify,
		Command:     fs.Args(),
		Binary:      *binary,
		// The helper is started from the repository root; the pipeline's
		// paths are relative to its suite.
		Dir:    suite.abs,
		Stderr: stderr,
	})
}
