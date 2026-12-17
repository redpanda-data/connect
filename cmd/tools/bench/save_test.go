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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeRunResult stores a result the way a run does, under target/bench.
func writeRunResult(t *testing.T, root, stamp string, res Result) {
	t.Helper()
	dir := filepath.Join(root, "target", "bench", res.Suite, res.Scenario, stamp)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	res.ResultPath = "target/bench/" + res.Suite + "/" + res.Scenario + "/" + stamp + "/result.json"
	res.LogPath = "target/bench/" + res.Suite + "/" + res.Scenario + "/" + stamp + "/run.log"
	raw, err := json.Marshal(res)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o644))
}

func saveFixture(t *testing.T) (root string, s *Suite, res Result) {
	t.Helper()
	root = t.TempDir()
	writeSuite(t, root, suiteDir, validManifest, validTaskfile)
	suites, err := discover(root)
	require.NoError(t, err)
	return root, suites[0], Result{
		SchemaVersion: resultSchemaVersion,
		Suite:         "widget_cdc",
		Scenario:      "snapshot",
		Status:        statusOK,
		StartedAt:     time.Date(2026, 12, 2, 23, 30, 0, 0, time.UTC),
		Messages:      1000,
		Samples:       []Sample{{T: 0, MsgPerSec: 1000, MBPerSec: 2}},
	}
}

func readSaved(t *testing.T, root, rel string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(raw, &doc))
	return doc
}

func TestSavePicksLatestOK(t *testing.T) {
	root, s, res := saveFixture(t)
	res.Messages = 1
	writeRunResult(t, root, "20261202T100000Z", res)
	res.Messages = 2
	writeRunResult(t, root, "20261202T110000Z", res)
	// The newest run failed: it is not what gets recorded.
	failed := res
	failed.Status = statusFailed
	writeRunResult(t, root, "20261202T120000Z", failed)

	rel, err := saveResult(root, s, "snapshot", false)
	require.NoError(t, err)
	assert.Equal(t, "docs/benchmark-results/data/widget_cdc/2026-12-02-snapshot.json", rel)

	doc := readSaved(t, root, rel)
	assert.EqualValues(t, 2, doc["messages"])
	assert.NotContains(t, doc, "samples")
	assert.NotContains(t, doc, "result_path")
	assert.NotContains(t, doc, "log_path")
}

func TestSaveWithoutAResult(t *testing.T) {
	root, s, _ := saveFixture(t)
	_, err := saveResult(root, s, "snapshot", false)
	require.ErrorContains(t, err, "task bench:start SUITE=widget_cdc")
}

func TestSaveRefusesDirty(t *testing.T) {
	root, s, res := saveFixture(t)
	res.GitDirty = true
	writeRunResult(t, root, "20261202T100000Z", res)

	_, err := saveResult(root, s, "snapshot", false)
	require.ErrorContains(t, err, "uncommitted changes")

	rel, err := saveResult(root, s, "snapshot", true)
	require.NoError(t, err)
	assert.Equal(t, true, readSaved(t, root, rel)["git_dirty"])
}

func TestSaveRefusesAResultWithWarnings(t *testing.T) {
	root, s, res := saveFixture(t)
	res.Warnings = []string{"the pipeline processed 3000 messages but the run is labelled with 5000 rows"}
	writeRunResult(t, root, "20261202T100000Z", res)

	_, err := saveResult(root, s, "snapshot", false)
	require.ErrorContains(t, err, "labelled with 5000 rows")
	require.ErrorContains(t, err, "not recorded")
}

func TestSaveDoesNotOverwrite(t *testing.T) {
	root, s, res := saveFixture(t)
	writeRunResult(t, root, "20261202T100000Z", res)

	first, err := saveResult(root, s, "snapshot", false)
	require.NoError(t, err)
	second, err := saveResult(root, s, "snapshot", false)
	require.NoError(t, err)
	third, err := saveResult(root, s, "snapshot", false)
	require.NoError(t, err)
	assert.Equal(t, "docs/benchmark-results/data/widget_cdc/2026-12-02-snapshot.json", first)
	assert.Equal(t, "docs/benchmark-results/data/widget_cdc/2026-12-02-snapshot-2.json", second)
	assert.Equal(t, "docs/benchmark-results/data/widget_cdc/2026-12-02-snapshot-3.json", third)
}
