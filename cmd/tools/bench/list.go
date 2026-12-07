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
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
)

// loadSuites finds the repository root and every suite under it.
func loadSuites() (root string, suites []*Suite, err error) {
	if root, err = repoRoot(); err != nil {
		return "", nil, err
	}
	suites, err = discover(root)
	return root, suites, err
}

func cmdList(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "Print the suites as a JSON array")
	_ = fs.Parse(args)

	root, suites, err := loadSuites()
	if err != nil {
		return err
	}
	if fs.NArg() > 0 {
		// One suite, in full.
		s, err := findSuite(root, suites, fs.Arg(0))
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(stdout, s)
		}
		return writeSuiteDetail(stdout, s)
	}
	if *asJSON {
		return writeJSON(stdout, suites)
	}
	if err := writeList(stdout, suites); err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, "\nA suite's scenarios, sizes and notes: task bench:list -- <suite>")
	return err
}

// writeList prints the suites in three groups: the ones that honour the
// contract, the comparison suites, and the ones still to migrate or fix.
func writeList(stdout io.Writer, suites []*Suite) error {
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SUITE\tCOMPONENT\tSCENARIOS\tREQUIRES\tDIR")
	for _, s := range suites {
		if !s.Conformant || s.Kind == kindComparison {
			continue
		}
		var scenarios []string
		for _, sc := range s.Scenarios {
			scenarios = append(scenarios, sc.Name)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", s.Name, s.Component,
			strings.Join(scenarios, ","), strings.Join(requirements(s.Requires), ","), s.Dir)
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	section := func(title string, keep func(*Suite) bool, line func(*Suite) string) {
		header := false
		for _, s := range suites {
			if !keep(s) {
				continue
			}
			if !header {
				fmt.Fprintf(stdout, "\n%s\n", title)
				header = true
			}
			fmt.Fprintf(stdout, "  %s\n", line(s))
		}
	}
	section("Comparison suites, run by hand from their README:",
		func(s *Suite) bool { return s.Conformant && s.Kind == kindComparison },
		func(s *Suite) string { return fmt.Sprintf("%s (%s): %s", s.Name, s.Dir, s.Summary) })
	section("Not runnable with 'task bench:start' yet:",
		func(s *Suite) bool { return !s.Conformant },
		func(s *Suite) string { return fmt.Sprintf("%s: %s", s.Dir, strings.Join(s.Problems, "; ")) })
	return nil
}

// writeSuiteDetail prints everything the manifest of one suite says, so that
// its sizes and its caveats are read before a run is started, not after.
func writeSuiteDetail(stdout io.Writer, s *Suite) error {
	fmt.Fprintf(stdout, "%s: %s\n", s.Name, s.Summary)
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	if s.Component != "" {
		fmt.Fprintf(tw, "  component:\t%s (%s)\n", s.Component, s.Kind)
	}
	fmt.Fprintf(tw, "  directory:\t%s\n", s.Dir)
	if s.Results != "" {
		fmt.Fprintf(tw, "  results:\t%s\n", s.Results)
	}
	if req := requirements(s.Requires); len(req) > 0 {
		fmt.Fprintf(tw, "  requires:\t%s\n", strings.Join(req, ", "))
	}
	if s.Requires.Notes != "" {
		fmt.Fprintf(tw, "  notes:\t%s\n", strings.TrimSpace(s.Requires.Notes))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(s.Problems) > 0 {
		fmt.Fprintf(stdout, "  problems:\n")
		for _, p := range s.Problems {
			fmt.Fprintf(stdout, "    %s\n", p)
		}
	}
	if len(s.Scenarios) == 0 {
		return nil
	}

	fmt.Fprintln(stdout, "  scenarios:")
	tw = tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	for i, sc := range s.Scenarios {
		name := sc.Name
		if i == 0 {
			name += " (default)"
		}
		fmt.Fprintf(tw, "    %s\t%s\tmax %s\n", name, sc.Description, shortDuration(sc.maxDuration()))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if s.Conformant {
		fmt.Fprintf(stdout, "  run: task bench:start SUITE=%s [SCENARIO=<name>] [ROWS=<n>]\n", s.Name)
	}
	return nil
}

// shortDuration prints 10m0s as 10m and 1h0m0s as 1h.
func shortDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// requirements flattens what a suite needs into short labels.
func requirements(req Requires) []string {
	out := append([]string{}, req.Tools...)
	out = append(out, req.Env...)
	for _, p := range req.Ports {
		out = append(out, "port "+strconv.Itoa(p))
	}
	if len(req.Arch) > 0 {
		out = append(out, strings.Join(req.Arch, "/"))
	}
	return out
}

// writeSuiteDir prints the directory of the suite ref, relative to root.
func writeSuiteDir(stdout io.Writer, root string, suites []*Suite, ref string) error {
	s, err := findSuite(root, suites, ref)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, s.Dir)
	return err
}

// cmdDir prints where a suite lives, for the root tasks that run a suite's
// own Taskfile.
func cmdDir(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("dir", flag.ExitOnError)
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("usage: bench dir <suite>")
	}
	root, suites, err := loadSuites()
	if err != nil {
		return err
	}
	return writeSuiteDir(stdout, root, suites, fs.Arg(0))
}

// cmdCheck fails when a suite that declares a manifest does not honour the
// contract. Suites without a manifest are not checked: they are migrated one
// at a time.
func cmdCheck(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	_ = fs.Parse(args)

	_, suites, err := loadSuites()
	if err != nil {
		return err
	}

	var checked, failed, legacy int
	for _, s := range suites {
		switch {
		case s.Conformant:
			checked++
			fmt.Fprintf(stdout, "ok    %s (%s)\n", s.Name, s.Dir)
		case s.Migrated:
			checked++
			failed++
			fmt.Fprintf(stdout, "FAIL  %s\n", s.Dir)
			for _, p := range s.Problems {
				fmt.Fprintf(stdout, "        %s\n", p)
			}
		default:
			legacy++
		}
	}
	fmt.Fprintf(stdout, "%d suites checked, %d failed, %d without a manifest\n", checked, failed, legacy)
	if failed > 0 {
		return errors.New("some suites do not honour the benchmark contract, see cmd/tools/bench/README.md")
	}
	return nil
}
