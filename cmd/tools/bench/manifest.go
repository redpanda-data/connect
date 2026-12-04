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
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	manifestFile = "bench.yaml"
	taskfileName = "Taskfile.yaml"
	// suitesRoot is where suites are searched, relative to the repository root.
	suitesRoot = "internal/impl"
	// sharedInclude is the Taskfile every suite includes, relative to the
	// repository root. It defines bench:start and bench:rerun.
	sharedInclude = "taskfiles/bench-suite.yml"

	taskUp    = "bench:up"
	taskLoad  = "bench:load"
	taskRun   = "bench:run"
	taskReset = "bench:reset"
	taskDown  = "bench:down"

	// kindComparison marks a suite that measures another engine (Kafka
	// Connect, Debezium). It is listed, and is exempt from the task contract.
	kindComparison = "comparison"

	defaultMaxDuration = 10 * time.Minute
)

// requiredTasks is the task interface every suite exposes. A suite with
// nothing to do for one of them still declares it, as a no-op, so that a
// caller never has to read the Taskfile to know what exists.
var requiredTasks = []string{taskUp, taskLoad, taskReset, taskRun, taskDown}

var (
	taskfileNames = []string{taskfileName, "Taskfile.yml"}
	nameRe        = regexp.MustCompile(`^[a-z0-9]+(?:[_-][a-z0-9]+)*$`)
	varRe         = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	kinds         = []string{"input", "output", "processor", "cache", "pipeline", kindComparison}
	archs         = []string{"arm64", "amd64"}
)

// Manifest is the bench.yaml of a suite: what it measures, what it needs, and
// which scenarios it runs.
type Manifest struct {
	// Name identifies the suite on the command line. Unique in the repository.
	Name string `yaml:"name" json:"name,omitempty"`
	// Component is the connector under test, by its config name.
	Component string `yaml:"component" json:"component,omitempty"`
	// Kind is the component type: input, output, processor, cache, pipeline
	// for a suite that measures several together, or comparison for a suite
	// that measures another engine.
	Kind    string `yaml:"kind" json:"kind,omitempty"`
	Summary string `yaml:"summary" json:"summary,omitempty"`
	// Results is the repository path of the file that records past runs.
	Results   string     `yaml:"results" json:"results,omitempty"`
	Requires  Requires   `yaml:"requires" json:"requires"`
	Scenarios []Scenario `yaml:"scenarios" json:"scenarios,omitempty"`
}

// Requires declares what must be in place before the suite can run.
type Requires struct {
	// Tools are the executables the tasks call. A "docker" entry also
	// requires a reachable Docker daemon.
	Tools []string `yaml:"tools" json:"tools,omitempty"`
	// Env are the environment variables that must be set. An entry is one
	// name, or alternatives joined with "|" when any one of them is enough.
	Env []string `yaml:"env" json:"env,omitempty"`
	// Ports are the TCP ports that must be free before bench:up.
	Ports []int `yaml:"ports" json:"ports,omitempty"`
	// Arch lists the CPU architectures the suite runs on (arm64, amd64).
	// Empty means any.
	Arch []string `yaml:"arch" json:"arch,omitempty"`
	// Notes covers what a check cannot: retention windows, accounts, disk space.
	Notes string `yaml:"notes" json:"notes,omitempty"`
}

// Scenario is one measurement of a suite. The suite's Taskfile owns what a
// scenario does; the manifest names and describes it.
type Scenario struct {
	Name        string `yaml:"name" json:"name"`
	Description string `yaml:"description" json:"description,omitempty"`
	// MaxDuration bounds the run. Defaults to ten minutes.
	MaxDuration string `yaml:"max_duration" json:"max_duration,omitempty"`
}

func (s Scenario) maxDuration() time.Duration {
	if d, err := time.ParseDuration(s.MaxDuration); err == nil && d > 0 {
		return d
	}
	return defaultMaxDuration
}

// Suite is a benchmark directory. It is conformant when it declares a valid
// manifest and honours the task contract; the other ones are listed with what
// they lack so they stay discoverable until they are migrated.
type Suite struct {
	// Dir is relative to the repository root, with forward slashes.
	Dir string `json:"dir"`
	// Migrated is set when the directory has a manifest, valid or not.
	Migrated   bool     `json:"migrated"`
	Conformant bool     `json:"conformant"`
	Problems   []string `json:"problems,omitempty"`
	// Tasks are the tasks of the suite's Taskfile.
	Tasks []string `json:"tasks,omitempty"`
	Manifest

	// abs is the absolute path of the directory.
	abs string
}

func (s *Suite) scenario(name string) (Scenario, error) {
	if len(s.Scenarios) == 0 {
		return Scenario{}, fmt.Errorf("suite %s has no scenario", s.Name)
	}
	if name == "" {
		return s.Scenarios[0], nil
	}
	var names []string
	for _, sc := range s.Scenarios {
		if sc.Name == name {
			return sc, nil
		}
		names = append(names, sc.Name)
	}
	return Scenario{}, fmt.Errorf("suite %s has no scenario %q: its scenarios are %s", s.Name, name, strings.Join(names, ", "))
}

// repoRoot returns the root of the checkout the tool runs in.
func repoRoot() (string, error) {
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", fmt.Errorf("finding the repository root: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// discover returns every benchmark suite under root, sorted by directory: the
// directories with a manifest, and the ones under a bench directory that only
// have a Taskfile.
func discover(root string) ([]*Suite, error) {
	var suites []*Suite
	err := filepath.WalkDir(filepath.Join(root, suitesRoot), func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		_, statErr := os.Stat(filepath.Join(path, manifestFile))
		hasManifest := statErr == nil
		legacy := findTaskfile(path) != "" && slices.Contains(strings.Split(filepath.ToSlash(rel), "/"), "bench")
		if !hasManifest && !legacy {
			return nil
		}
		suites = append(suites, loadSuite(root, path))
		return nil
	})
	if err != nil {
		return nil, err
	}

	seen := map[string]*Suite{}
	for _, s := range suites {
		if s.Name == "" {
			continue
		}
		if other, ok := seen[s.Name]; ok {
			s.Problems = append(s.Problems, fmt.Sprintf("name %q is already used by %s", s.Name, other.Dir))
			s.Conformant = false
			continue
		}
		seen[s.Name] = s
	}
	return suites, nil
}

// loadSuite reads and validates the suite in the directory abs.
func loadSuite(root, abs string) *Suite {
	rel := abs
	// The two may spell one location differently (/tmp and /private/tmp).
	if r, err := filepath.Rel(realPath(root), realPath(abs)); err == nil {
		rel = r
	}
	s := &Suite{Dir: filepath.ToSlash(rel), abs: abs}

	var tf *taskfileDoc
	if path := findTaskfile(abs); path != "" {
		doc, err := loadTaskfile(path)
		if err != nil {
			s.Problems = append(s.Problems, err.Error())
		} else {
			tf = doc
			s.Tasks = slices.Sorted(maps.Keys(doc.Tasks))
		}
	}

	if _, err := os.Stat(filepath.Join(abs, manifestFile)); err == nil {
		s.Migrated = true
		m, err := loadManifest(filepath.Join(abs, manifestFile))
		if err != nil {
			s.Problems = append(s.Problems, err.Error())
		} else {
			s.Manifest = *m
		}
		s.Problems = append(s.Problems, validate(root, s, tf)...)
	} else {
		s.Problems = append(s.Problems, "no "+manifestFile)
		if missing := missingTasks(s.Tasks, requiredTasks); len(missing) > 0 {
			s.Problems = append(s.Problems, "missing tasks: "+strings.Join(missing, ", "))
		}
	}
	s.Conformant = len(s.Problems) == 0
	return s
}

func findTaskfile(dir string) string {
	for _, name := range taskfileNames {
		p := filepath.Join(dir, name)
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

func loadManifest(path string) (*Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	// A misspelt key would otherwise be dropped without a word.
	dec.KnownFields(true)
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%s: %w", manifestFile, err)
	}
	return &m, nil
}

// taskfileDoc is the part of a Taskfile the contract is checked against.
type taskfileDoc struct {
	path     string
	Includes map[string]yaml.Node `yaml:"includes"`
	Vars     map[string]yaml.Node `yaml:"vars"`
	Tasks    map[string]yaml.Node `yaml:"tasks"`
}

func loadTaskfile(path string) (*taskfileDoc, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	doc := taskfileDoc{path: path}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return &doc, nil
}

func missingTasks(have, want []string) []string {
	var missing []string
	for _, t := range want {
		if !slices.Contains(have, t) {
			missing = append(missing, t)
		}
	}
	return missing
}

// validate returns what keeps a suite with a manifest from being conformant.
// tf is nil when the suite has no readable Taskfile.
func validate(root string, s *Suite, tf *taskfileDoc) []string {
	var problems []string
	addf := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	if !nameRe.MatchString(s.Name) {
		addf("name %q must be lowercase letters and digits separated by _ or -", s.Name)
	}
	if !slices.Contains(kinds, s.Kind) {
		addf("kind %q must be one of %s", s.Kind, strings.Join(kinds, ", "))
	}
	if s.Summary == "" {
		addf("summary is required")
	}
	if _, err := os.Stat(filepath.Join(s.abs, "README.md")); errors.Is(err, fs.ErrNotExist) {
		addf("no README.md")
	}
	if s.Kind == kindComparison {
		// Another engine is measured its own way: nothing else is asked.
		return problems
	}

	if s.Component == "" {
		addf("component is required")
	}
	if s.Results != "" {
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(s.Results))); err != nil {
			addf("results file %s does not exist", s.Results)
		}
	}
	if len(s.Requires.Tools) == 0 {
		addf("requires.tools is required: list at least the executables the tasks call")
	}
	for _, entry := range s.Requires.Env {
		for name := range strings.SplitSeq(entry, "|") {
			if !varRe.MatchString(name) {
				addf("requires.env %q must be an environment variable name, or alternatives separated by |", entry)
				break
			}
		}
	}
	for _, arch := range s.Requires.Arch {
		if !slices.Contains(archs, arch) {
			addf("requires.arch %q must be one of %s", arch, strings.Join(archs, ", "))
		}
	}
	for _, port := range s.Requires.Ports {
		if port < 1 || port > 65535 {
			addf("requires.ports %d must be between 1 and 65535", port)
		}
	}

	problems = append(problems, validateTaskfile(root, s, tf)...)

	if len(s.Scenarios) == 0 {
		addf("at least one scenario is required")
	}
	seen := map[string]bool{}
	for _, sc := range s.Scenarios {
		if !nameRe.MatchString(sc.Name) {
			addf("scenario name %q must be lowercase letters and digits separated by _ or -", sc.Name)
		}
		if seen[sc.Name] {
			addf("scenario %q is declared twice", sc.Name)
		}
		seen[sc.Name] = true
		if sc.MaxDuration != "" {
			if d, err := time.ParseDuration(sc.MaxDuration); err != nil || d <= 0 {
				addf("scenario %q: max_duration %q is not a positive duration", sc.Name, sc.MaxDuration)
			}
		}
	}
	return problems
}

// validateTaskfile returns where the suite's Taskfile departs from the
// contract: its name, the five tasks, the shared include and the default
// scenario.
func validateTaskfile(root string, s *Suite, tf *taskfileDoc) []string {
	path := findTaskfile(s.abs)
	if path == "" {
		return []string{"no " + taskfileName}
	}
	var problems []string
	if name := filepath.Base(path); name != taskfileName {
		problems = append(problems, fmt.Sprintf("the Taskfile must be named %s, not %s", taskfileName, name))
	}
	if tf == nil {
		// It could not be read, which loadSuite has reported.
		return problems
	}
	if missing := missingTasks(s.Tasks, requiredTasks); len(missing) > 0 {
		problems = append(problems, "missing tasks: "+strings.Join(missing, ", "))
	}
	if !includesShared(root, s.abs, tf) {
		problems = append(problems, fmt.Sprintf("%s must include %s of this repository with flatten: true", taskfileName, sharedInclude))
	}
	if len(s.Scenarios) > 0 {
		// A task run by hand must pick the same scenario as the manifest says
		// is the default one.
		want := `default "` + s.Scenarios[0].Name + `"`
		if node, ok := tf.Vars["SCENARIO"]; !ok || node.Kind != yaml.ScalarNode || !strings.Contains(node.Value, want) {
			problems = append(problems, fmt.Sprintf("%s must declare the top-level variable SCENARIO with %s, the first scenario of %s", taskfileName, want, manifestFile))
		}
	}
	return problems
}

// includesShared reports whether the Taskfile of the suite in dir includes
// the shared Taskfile of the repository, flattened.
func includesShared(root, dir string, tf *taskfileDoc) bool {
	// Both directories exist, the included file may not (in a test): resolve
	// the directories, then compare the joined paths as text.
	want := filepath.Join(realPath(root), filepath.FromSlash(sharedInclude))
	dir = realPath(dir)
	for _, node := range tf.Includes {
		var inc struct {
			Taskfile string `yaml:"taskfile"`
			Flatten  bool   `yaml:"flatten"`
		}
		// The short form, a bare path, cannot ask for flatten.
		if node.Kind != yaml.MappingNode || node.Decode(&inc) != nil || !inc.Flatten {
			continue
		}
		path := filepath.FromSlash(inc.Taskfile)
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		if filepath.Clean(path) == want {
			return true
		}
	}
	return false
}

// realPath resolves the symbolic links of a path, so that two spellings of
// one location compare equal (/tmp and /private/tmp). The path need not
// exist: its longest existing ancestor is resolved and the rest is kept.
func realPath(path string) string {
	path = filepath.Clean(path)
	rest := ""
	for p := path; ; {
		if resolved, err := filepath.EvalSymlinks(p); err == nil {
			return filepath.Join(resolved, rest)
		}
		parent := filepath.Dir(p)
		if parent == p {
			return path
		}
		rest = filepath.Join(filepath.Base(p), rest)
		p = parent
	}
}

// findSuite resolves a suite by its manifest name or its directory. A
// directory is absolute or relative to root; one that discover did not visit
// is loaded directly, so a suite outside internal/impl can be run by its path.
func findSuite(root string, suites []*Suite, ref string) (*Suite, error) {
	abs := filepath.FromSlash(ref)
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(root, abs)
	}
	abs = filepath.Clean(abs)

	var names []string
	for _, s := range suites {
		if (s.Name != "" && s.Name == ref) || realPath(s.abs) == realPath(abs) {
			return s, nil
		}
		if s.Name != "" {
			names = append(names, s.Name)
		}
	}
	if _, err := os.Stat(filepath.Join(abs, manifestFile)); err == nil {
		return loadSuite(root, abs), nil
	}
	return nil, fmt.Errorf("no suite %q: the suites with a manifest are %s", ref, strings.Join(names, ", "))
}
