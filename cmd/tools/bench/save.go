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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// recordedDir is where results kept in git live, relative to the repository
// root, next to the markdown files that describe them.
const recordedDir = "docs/benchmark-results/data"

// saveResult copies the latest ok result of a scenario into the repository,
// without its samples, and returns the path of the copy relative to root.
func saveResult(root string, s *Suite, scenario string, allowDirty bool) (string, error) {
	runs := filepath.Join(root, filepath.FromSlash(resultsDir), s.Name, scenario)
	entries, _ := os.ReadDir(runs)
	// Run directories are named after their start time: the last is the newest.
	slices.Reverse(entries)

	var res *Result
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(runs, e.Name(), resultFile))
		if err != nil {
			continue
		}
		var candidate Result
		if json.Unmarshal(raw, &candidate) == nil && candidate.Status == statusOK {
			res = &candidate
			break
		}
	}
	if res == nil {
		return "", fmt.Errorf("no result with status ok under %s: run `task bench:start SUITE=%s SCENARIO=%s` first",
			relPath(root, runs), s.Name, scenario)
	}
	if res.GitDirty && !allowDirty {
		return "", fmt.Errorf("%s was measured on a tree with uncommitted changes, so its build_sha does not say what ran: commit and run again, or pass --allow-dirty",
			res.ResultPath)
	}
	if len(res.Warnings) > 0 {
		return "", fmt.Errorf("%s has a warning and is not recorded: %s", res.ResultPath, strings.Join(res.Warnings, "; "))
	}
	res.Samples = nil
	res.ResultPath = ""
	res.LogPath = ""

	dir := filepath.Join(root, filepath.FromSlash(recordedDir), s.Name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return "", err
	}
	base := res.StartedAt.UTC().Format("2006-01-02") + "-" + scenario
	for n := 1; ; n++ {
		name := base + ".json"
		if n > 1 {
			name = fmt.Sprintf("%s-%d.json", base, n)
		}
		// O_EXCL: a result that is already recorded is never replaced.
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		_, err = f.Write(append(raw, '\n'))
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return "", err
		}
		return relPath(root, filepath.Join(dir, name)), nil
	}
}

func cmdSave(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("save", flag.ExitOnError)
	scenarioName := fs.String("scenario", "", "Scenario whose result to record (default: the first one of the suite)")
	allowDirty := fs.Bool("allow-dirty", false, "Record a result measured on a tree with uncommitted changes")
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("usage: bench save [--scenario NAME] [--allow-dirty] <suite>")
	}
	root, suites, err := loadSuites()
	if err != nil {
		return err
	}
	suite, err := findSuite(root, suites, fs.Arg(0))
	if err != nil {
		return err
	}
	scenario, err := suite.scenario(*scenarioName)
	if err != nil {
		return err
	}
	path, err := saveResult(root, suite, scenario.Name, *allowDirty)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, path)
	return err
}
