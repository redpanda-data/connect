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
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// preflightEnv is what a prerequisite check asks the host. Tests replace it.
type preflightEnv struct {
	lookPath func(name string) (string, error)
	getenv   func(name string) string
	goarch   string
	portFree func(port int) bool
	dockerUp func(ctx context.Context) error
}

func hostPreflightEnv() preflightEnv {
	return preflightEnv{
		lookPath: exec.LookPath,
		getenv:   os.Getenv,
		goarch:   runtime.GOARCH,
		portFree: tcpPortFree,
		dockerUp: func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			return exec.CommandContext(ctx, "docker", "info").Run()
		},
	}
}

// tcpPortFree reports whether nothing listens on the port: neither on the
// loopback address, where a local database usually sits, nor on every address,
// where Docker publishes.
func tcpPortFree(port int) bool {
	p := strconv.Itoa(port)
	if conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", p), 500*time.Millisecond); err == nil {
		_ = conn.Close()
		return false
	}
	l, err := net.Listen("tcp", ":"+p)
	if err != nil {
		return false
	}
	_ = l.Close()
	return true
}

// preflight returns one line for each prerequisite of req the host lacks. A
// run that starts without them fails late and unclearly: a pipeline that
// cannot reach its source reports no message, not an error.
func preflight(ctx context.Context, req Requires, skipPorts bool, env preflightEnv) []string {
	var missing []string
	for _, tool := range req.Tools {
		if _, err := env.lookPath(tool); err != nil {
			missing = append(missing, "tool not found on PATH: "+tool)
			continue
		}
		if tool == "docker" && env.dockerUp(ctx) != nil {
			missing = append(missing, "docker daemon is not answering")
		}
	}
	for _, entry := range req.Env {
		names := strings.Split(entry, "|")
		if !slices.ContainsFunc(names, func(name string) bool { return env.getenv(name) != "" }) {
			missing = append(missing, "environment variable not set: "+strings.Join(names, " or "))
		}
	}
	if len(req.Arch) > 0 && !slices.Contains(req.Arch, env.goarch) {
		missing = append(missing, fmt.Sprintf("host architecture %s is not supported by this suite (needs: %s)",
			env.goarch, strings.Join(req.Arch, ", ")))
	}
	if !skipPorts {
		for _, port := range req.Ports {
			if !env.portFree(port) {
				missing = append(missing, "port in use: "+strconv.Itoa(port))
			}
		}
	}
	return missing
}

// checkBinary fails when path is set and is not an executable that a pipeline
// can start. The pipeline runs in the directory of its suite, so a relative
// path would not mean what the caller wrote.
func checkBinary(path string) error {
	if path == "" {
		return nil
	}
	if !filepath.IsAbs(path) {
		return fmt.Errorf("the binary to measure must be an absolute path, not %q", path)
	}
	if _, err := exec.LookPath(path); err != nil {
		return fmt.Errorf("the binary to measure cannot run: %w", err)
	}
	return nil
}

// runPreflight checks that the suite ref can run the scenario: it honours the
// contract, the scenario exists, and the host has what the manifest requires.
// Each missing prerequisite is printed on its own line.
func runPreflight(ctx context.Context, stdout io.Writer, root string, suites []*Suite, ref, scenario string, skipPorts bool, env preflightEnv) error {
	s, err := findSuite(root, suites, ref)
	if err != nil {
		return err
	}
	if len(s.Problems) > 0 {
		return fmt.Errorf("suite %s does not honour the benchmark contract: %s", s.Dir, strings.Join(s.Problems, "; "))
	}
	if s.Kind == kindComparison {
		return fmt.Errorf("suite %s is a comparison suite: it is run by hand from its README", s.Name)
	}
	if _, err := s.scenario(scenario); err != nil {
		return err
	}
	missing := preflight(ctx, s.Requires, skipPorts, env)
	for _, line := range missing {
		fmt.Fprintln(stdout, "missing: "+line)
	}
	switch len(missing) {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("suite %s cannot run: 1 prerequisite missing", s.Name)
	default:
		return fmt.Errorf("suite %s cannot run: %d prerequisites missing", s.Name, len(missing))
	}
}

func cmdPreflight(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("preflight", flag.ExitOnError)
	scenario := fs.String("scenario", "", "Scenario that will run (default: the first one of the suite)")
	skipPorts := fs.Bool("skip-ports", false, "Do not require the suite's ports to be free: it is already up")
	binary := fs.String("binary", "", "Connect binary that will be measured, when it is not a build of this checkout")
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("usage: bench preflight [--scenario NAME] [--skip-ports] [--binary PATH] <suite-or-dir>")
	}
	if err := checkBinary(*binary); err != nil {
		return err
	}
	root, suites, err := loadSuites()
	if err != nil {
		return err
	}
	return runPreflight(context.Background(), stdout, root, suites, fs.Arg(0), *scenario, *skipPorts, hostPreflightEnv())
}
