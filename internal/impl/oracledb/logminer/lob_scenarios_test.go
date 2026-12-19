// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/lobscenario"
)

// TestLOBScenarios replays the LogMiner rows recorded in
// testdata/lob_scenarios, without a database. For each scenario and each
// storage and logging combination it records, it checks that the miner
// publishes what messages.<combo>.jsonl holds, and that the LOB values
// delivered are the ones of want.json, or, for a combination marked known-bug,
// that they are not. ALL COLUMNS recordings are also replayed through a miner that
// does not know the table's logging, which must deliver the same values. A
// combination that the file also records with lob_enabled false is replayed
// without the LOB rows, as the miner's query returns them then, and must
// publish what nolob.<combo>.jsonl holds, with no LOB value. See the README there.
func TestLOBScenarios(t *testing.T) {
	for _, sc := range lobscenario.Load(t, lobScenarioDir) {
		t.Run(sc.Name, func(t *testing.T) {
			for _, combo := range sc.Combos {
				t.Run(combo.String(), func(t *testing.T) {
					body, ok := sc.Redo[combo]
					require.True(t, ok, "redo.%s.jsonl is missing, record the scenario with the integration test", combo)
					golden, ok := sc.Messages[combo]
					require.True(t, ok, "messages.%s.jsonl is missing, record the scenario", combo)
					msgs := replayLOBScenario(t, sc, lobscenario.DecodeRedo(t, body), combo, true)
					lobscenario.Assert(t, sc, combo, msgs, &golden)

					// The same redo through a miner that does not know the logging
					// of the table (as when the connector cannot find it out) must
					// still deliver want.json: such a miner treats the table as
					// key-only and matches rows by a subset of the columns.
					if combo.Logging == lobscenario.LoggingAllCols && sc.KnownBug[combo] == "" {
						unaware := replayLOBScenario(t, sc, lobscenario.DecodeRedo(t, body), lobscenario.Combo{Storage: combo.Storage, Logging: lobscenario.LoggingKeyOnly}, true)
						assert.Empty(t, lobscenario.CheckWant(t, sc, combo, unaware), "ALL COLUMNS redo replayed by a miner that does not know the logging")
					}
				})
			}
			for _, combo := range sc.NoLOB {
				t.Run("lob_enabled=false/"+combo.String(), func(t *testing.T) {
					body, ok := sc.Redo[combo]
					require.True(t, ok, "redo.%s.jsonl is missing, record the scenario with the integration test", combo)
					golden, ok := sc.NoLOBMessages[combo]
					require.True(t, ok, "nolob.%s.jsonl is missing, record the scenario", combo)
					msgs := replayLOBScenario(t, sc, lobscenario.WithoutLOBOps(lobscenario.DecodeRedo(t, body)), combo, false)
					lobscenario.AssertNoLOB(t, sc, combo, msgs, &golden)
				})
			}
		})
	}
}
