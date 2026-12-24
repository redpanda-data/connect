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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	validManifest = `name: widget_cdc
component: widget_cdc
kind: input
summary: Read throughput of the widget input
requires:
  tools: [docker]
  env: [WIDGET_DSN]
scenarios:
  - name: snapshot
  - name: streaming
    max_duration: 2m
`
	suiteDir = "internal/impl/widget/bench"

	taskfileTasks = `tasks:
  bench:up: {cmd: "true"}
  bench:load: {cmd: "true"}
  bench:run: {cmd: "true"}
  bench:reset: {cmd: "true"}
  bench:down: {cmd: "true"}
`
)

// taskfileFor returns a Taskfile that honours the contract for a suite four
// directories below the root whose first scenario is named first.
func taskfileFor(first string) string {
	return `version: '3'
includes:
  std:
    taskfile: ../../../../taskfiles/bench-suite.yml
    flatten: true
vars:
  SCENARIO: '{{.SCENARIO | default "` + first + `"}}'
` + taskfileTasks
}

var validTaskfile = taskfileFor("snapshot")

// writeSuite creates a suite directory under a fresh repository root. An
// empty content leaves the file out.
func writeSuite(t *testing.T, root, dir, manifest, taskfile string) {
	t.Helper()
	writeSuiteFiles(t, root, dir, map[string]string{
		manifestFile: manifest, taskfileName: taskfile, "README.md": "# Bench\n",
	})
}

func writeSuiteFiles(t *testing.T, root, dir string, files map[string]string) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(dir))
	require.NoError(t, os.MkdirAll(abs, 0o755))
	for name, content := range files {
		if content != "" {
			require.NoError(t, os.WriteFile(filepath.Join(abs, name), []byte(content), 0o644))
		}
	}
}

// problemsOf discovers the single suite of root and returns its problems
// joined by newlines.
func problemsOf(t *testing.T, root string) string {
	t.Helper()
	suites, err := discover(root)
	require.NoError(t, err)
	require.Len(t, suites, 1)
	return strings.Join(suites[0].Problems, "\n")
}

func TestDiscoverConformantSuite(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)

	suites, err := discover(root)
	require.NoError(t, err)
	require.Len(t, suites, 1)

	s := suites[0]
	assert.Empty(t, s.Problems)
	assert.True(t, s.Conformant)
	assert.True(t, s.Migrated)
	assert.Equal(t, suiteDir, s.Dir)
	assert.Equal(t, "widget_cdc", s.Name)
	assert.Equal(t, []string{"WIDGET_DSN"}, s.Requires.Env)
	assert.Contains(t, s.Tasks, "bench:run")

	first, err := s.scenario("")
	require.NoError(t, err)
	assert.Equal(t, "snapshot", first.Name)
	assert.Equal(t, defaultMaxDuration, first.maxDuration())

	streaming, err := s.scenario("streaming")
	require.NoError(t, err)
	assert.Equal(t, "2m0s", streaming.maxDuration().String())

	_, err = s.scenario("nope")
	require.ErrorContains(t, err, "snapshot, streaming")

	found, err := findSuite(root, suites, "widget_cdc")
	require.NoError(t, err)
	assert.Same(t, s, found)
	found, err = findSuite(root, suites, suiteDir+"/")
	require.NoError(t, err)
	assert.Same(t, s, found)
	found, err = findSuite(root, suites, filepath.Join(root, filepath.FromSlash(suiteDir)))
	require.NoError(t, err)
	assert.Same(t, s, found)
	_, err = findSuite(root, suites, "gadget")
	require.ErrorContains(t, err, "widget_cdc")
}

func TestDiscoverReportsProblems(t *testing.T) {
	tests := []struct {
		name     string
		manifest string
		taskfile string
		problem  string
	}{
		{
			name:     "no manifest lists the tasks to add",
			taskfile: "version: '3'\ntasks:\n  bench:run: {cmd: \"true\"}\n  up: {cmd: \"true\"}\n",
			problem:  "missing tasks: bench:up, bench:load, bench:reset, bench:down",
		},
		{
			name:     "missing task",
			manifest: validManifest,
			taskfile: strings.Replace(validTaskfile, "  bench:load: {cmd: \"true\"}\n", "", 1),
			problem:  "missing tasks: bench:load",
		},
		{
			name:     "unknown manifest key",
			manifest: validManifest + "prerequisites: [docker]\n",
			taskfile: validTaskfile,
			problem:  "field prerequisites not found",
		},
		{
			name:     "no scenario",
			manifest: "name: widget\ncomponent: widget\nkind: input\nsummary: s\nrequires: {tools: [go]}\n",
			taskfile: validTaskfile,
			problem:  "at least one scenario is required",
		},
		{
			name:     "bad kind",
			manifest: strings.Replace(validManifest, "kind: input", "kind: source", 1),
			taskfile: validTaskfile,
			problem:  `kind "source" must be one of`,
		},
		{
			name:     "missing results file",
			manifest: validManifest + "results: docs/benchmark-results/widget.md\n",
			taskfile: validTaskfile,
			problem:  "results file docs/benchmark-results/widget.md does not exist",
		},
		{
			name:     "no tools declared",
			manifest: "name: widget\ncomponent: widget\nkind: input\nsummary: s\nscenarios:\n  - name: snapshot\n",
			taskfile: validTaskfile,
			problem:  "requires.tools is required",
		},
		{
			name:     "no Taskfile",
			manifest: validManifest,
			problem:  "no Taskfile.yaml",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			writeSuite(t, root, suiteDir, test.manifest, test.taskfile)

			suites, err := discover(root)
			require.NoError(t, err)
			require.Len(t, suites, 1)
			assert.False(t, suites[0].Conformant)
			assert.Equal(t, test.manifest != "", suites[0].Migrated)
			assert.Contains(t, strings.Join(suites[0].Problems, "\n"), test.problem)
		})
	}
}

func TestDiscoverAllProblemsOfAManifest(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir,
		"name: Widget CDC\ncomponent: widget\nkind: source\nsummary: s\nrequires: {tools: [go], env: [dsn]}\nscenarios:\n  - name: a\n    max_duration: soon\n  - name: a\n",
		taskfileFor("a"))

	suites, err := discover(root)
	require.NoError(t, err)
	require.Len(t, suites, 1)
	// Every problem is reported in one pass, not only the first one: the
	// name, the kind, the env name, the duration and the duplicate scenario.
	assert.Len(t, suites[0].Problems, 5, "%v", suites[0].Problems)
}

func TestDiscoverScope(t *testing.T) {
	root := t.TempDir()
	// A second suite reusing a name, in a directory not called bench.
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	writeSuite(t, root, "internal/impl/widget/perf", validManifest, validTaskfile)
	// A Taskfile outside a bench directory is not a suite.
	writeSuite(t, root, "internal/impl/widget/tools", "", validTaskfile)
	// Nested legacy suites are found one by one.
	writeSuite(t, root, "internal/impl/gadget/bench/read/rpcn", "", "version: '3'\n"+taskfileTasks)

	suites, err := discover(root)
	require.NoError(t, err)
	var dirs []string
	for _, s := range suites {
		dirs = append(dirs, s.Dir)
	}
	assert.Equal(t, []string{
		"internal/impl/gadget/bench/read/rpcn",
		suiteDir,
		"internal/impl/widget/perf",
	}, dirs)

	assert.Equal(t, []string{"no bench.yaml"}, suites[0].Problems)
	assert.False(t, suites[0].Migrated)
	assert.True(t, suites[1].Conformant)
	assert.False(t, suites[2].Conformant)
	assert.Contains(t, suites[2].Problems[0], "already used by "+suiteDir)
}

func TestListJSON(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)

	var buf bytes.Buffer
	require.NoError(t, writeJSON(&buf, suites))
	var got []map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &got))
	require.Len(t, got, 1)
	assert.Equal(t, "widget_cdc", got[0]["name"])
	assert.Equal(t, true, got[0]["conformant"])
	assert.Equal(t, true, got[0]["migrated"])
	assert.Equal(t, map[string]any{"tools": []any{"docker"}, "env": []any{"WIDGET_DSN"}}, got[0]["requires"])
	assert.Len(t, got[0]["scenarios"], 2)
}

func TestWriteListGroups(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	writeSuite(t, root, suiteDir+"/kafka-connect", "name: widget_kc\nkind: comparison\nsummary: Kafka Connect widget source\n", "")
	writeSuite(t, root, "internal/impl/gadget/bench", "", "version: '3'\n"+taskfileTasks)
	suites, err := discover(root)
	require.NoError(t, err)

	var buf bytes.Buffer
	require.NoError(t, writeList(&buf, suites))
	out := buf.String()
	assert.Regexp(t, `widget_cdc\s+widget_cdc\s+snapshot,streaming\s+docker,WIDGET_DSN\s+`+suiteDir, out)
	assert.Contains(t, out, "widget_kc ("+suiteDir+"/kafka-connect): Kafka Connect widget source")
	assert.Contains(t, out, "internal/impl/gadget/bench: no bench.yaml")
}

func TestWriteSuiteDetail(t *testing.T) {
	root := t.TempDir()
	manifest := strings.Replace(validManifest, "  env: [WIDGET_DSN]\n", "  env: [WIDGET_DSN]\n  ports: [5544]\n  notes: Needs 20 GB of disk.\n", 1)
	manifest = strings.Replace(manifest, "  - name: snapshot\n", "  - name: snapshot\n    description: 1M rows of 1 KB\n", 1)
	writeSuite(t, root, suiteDir, manifest, validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)
	require.Empty(t, suites[0].Problems)

	var buf bytes.Buffer
	require.NoError(t, writeSuiteDetail(&buf, suites[0]))
	out := buf.String()
	// Everything someone needs before starting a run, without the README.
	for _, want := range []string{
		"widget_cdc", "Read throughput of the widget input", suiteDir,
		"docker", "WIDGET_DSN", "port 5544", "Needs 20 GB of disk.",
		"snapshot (default)", "1M rows of 1 KB", "max 10m",
		"streaming", "max 2m",
		"task bench:start SUITE=widget_cdc",
	} {
		assert.Contains(t, out, want)
	}
}

// The build of Connect must not be part of the measured run: on a cold build
// cache it takes minutes, which would count against the scenario's maximum
// duration, and CORES would throttle it.
func TestSharedIncludeBuildsConnectBeforeMeasuring(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", filepath.FromSlash(sharedInclude)))
	require.NoError(t, err)
	_, connect, ok := strings.Cut(string(raw), "\n  bench:connect:\n")
	require.True(t, ok, "no bench:connect task in %s", sharedInclude)
	assert.Regexp(t, `(?s)task: bench:build-connect\n.*task: bench:measure\n`, connect)
	assert.NotContains(t, connect, "go run ")
}

func TestManifestRejectsUnknownKey(t *testing.T) {
	root := t.TempDir()
	// vars and task were scenario keys of an earlier draft of the contract.
	writeSuite(t, root, suiteDir, strings.Replace(validManifest, "  - name: snapshot\n", "  - name: snapshot\n    vars: {CORES: \"4\"}\n", 1), validTaskfile)
	assert.Contains(t, problemsOf(t, root), "field vars not found")
}

func TestValidateComparisonSuite(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, "name: widget_kc\nkind: comparison\nsummary: Kafka Connect widget source\n", "")
	suites, err := discover(root)
	require.NoError(t, err)
	require.Len(t, suites, 1)
	assert.Empty(t, suites[0].Problems)
	assert.True(t, suites[0].Conformant)

	// It still needs a summary and a README.
	root = t.TempDir()
	writeSuiteFiles(t, root, suiteDir, map[string]string{manifestFile: "name: widget_kc\nkind: comparison\n"})
	problems := problemsOf(t, root)
	assert.Contains(t, problems, "summary is required")
	assert.Contains(t, problems, "no README.md")
}

func TestValidateTaskfileName(t *testing.T) {
	root := t.TempDir()
	writeSuiteFiles(t, root, suiteDir, map[string]string{
		manifestFile: validManifest, "Taskfile.yml": validTaskfile, "README.md": "# Bench\n",
	})
	assert.Contains(t, problemsOf(t, root), "must be named Taskfile.yaml")
}

func TestValidateSharedInclude(t *testing.T) {
	tests := []struct {
		name     string
		includes string
	}{
		{"no include", ""},
		{"not flattened", "includes:\n  std:\n    taskfile: ../../../../taskfiles/bench-suite.yml\n"},
		{"short form", "includes:\n  std: ../../../../taskfiles/bench-suite.yml\n"},
		{"wrong depth", "includes:\n  std:\n    taskfile: ../../../taskfiles/bench-suite.yml\n    flatten: true\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			taskfile := "version: '3'\n" + test.includes + "vars:\n  SCENARIO: '{{.SCENARIO | default \"snapshot\"}}'\n" + taskfileTasks
			writeSuite(t, root, suiteDir, validManifest, taskfile)
			assert.Contains(t, problemsOf(t, root), "must include taskfiles/bench-suite.yml")
		})
	}
}

func TestValidateScenarioDefault(t *testing.T) {
	tests := []struct {
		name     string
		taskfile string
	}{
		{"default is not the first scenario", taskfileFor("streaming")},
		{"no SCENARIO variable", strings.Replace(validTaskfile, "vars:\n  SCENARIO: '{{.SCENARIO | default \"snapshot\"}}'\n", "", 1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			writeSuite(t, root, suiteDir, validManifest, test.taskfile)
			assert.Contains(t, problemsOf(t, root), `top-level variable SCENARIO with default "snapshot"`)
		})
	}
}

func TestValidateEnvAlternatives(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, strings.Replace(validManifest, "env: [WIDGET_DSN]", `env: ["LICENSE_FILEPATH|LICENSE"]`, 1), validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)
	assert.Empty(t, suites[0].Problems)

	root = t.TempDir()
	writeSuite(t, root, suiteDir, strings.Replace(validManifest, "env: [WIDGET_DSN]", `env: ["LICENSE|"]`, 1), validTaskfile)
	assert.Contains(t, problemsOf(t, root), `requires.env "LICENSE|"`)
}

func TestValidateArchAndPorts(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, strings.Replace(validManifest, "  env: [WIDGET_DSN]\n", "  arch: [arm64, amd64]\n  ports: [5432]\n", 1), validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)
	assert.Empty(t, suites[0].Problems)

	root = t.TempDir()
	writeSuite(t, root, suiteDir, strings.Replace(validManifest, "  env: [WIDGET_DSN]\n", "  arch: [x86]\n  ports: [0, 70000]\n", 1), validTaskfile)
	problems := problemsOf(t, root)
	assert.Contains(t, problems, `requires.arch "x86" must be one of arm64, amd64`)
	assert.Contains(t, problems, "requires.ports 0 must be between 1 and 65535")
	assert.Contains(t, problems, "requires.ports 70000 must be between 1 and 65535")
}

func TestFindSuiteLoadsADirectoryOutsideTheSuitesRoot(t *testing.T) {
	root := t.TempDir()
	// The end-to-end tests keep their fixture suite under target/.
	writeSuite(t, root, "target/fixture", validManifest, strings.Replace(validTaskfile, "../../../../", "../../", 1))

	s, err := findSuite(root, nil, filepath.Join(root, "target", "fixture"))
	require.NoError(t, err)
	assert.Equal(t, "target/fixture", s.Dir)
	assert.Empty(t, s.Problems)
	assert.True(t, s.Conformant)

	_, err = findSuite(root, nil, filepath.Join(root, "target", "nothing"))
	require.ErrorContains(t, err, "no suite")
}

func TestSuiteDirOf(t *testing.T) {
	root := t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)

	var buf bytes.Buffer
	require.NoError(t, writeSuiteDir(&buf, root, suites, "widget_cdc"))
	assert.Equal(t, suiteDir+"\n", buf.String())

	buf.Reset()
	err = writeSuiteDir(&buf, root, suites, "gadget")
	require.ErrorContains(t, err, "widget_cdc")
	assert.Empty(t, buf.String())
}

// TestRepositorySuites keeps every suite that declares a manifest honest: a
// manifest that drifts from its Taskfile fails here, without a CI job of its
// own.
func TestRepositorySuites(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	require.NoError(t, err)

	suites, err := discover(root)
	require.NoError(t, err)
	require.NotEmpty(t, suites, "no benchmark suite was found under %s", suitesRoot)

	for _, s := range suites {
		if s.Migrated {
			assert.Empty(t, s.Problems, "suite %s does not honour the contract in cmd/tools/bench/README.md", s.Dir)
		}
	}
}
