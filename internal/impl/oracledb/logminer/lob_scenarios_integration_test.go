// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/lobscenario"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// lobScenariosUpdateEnv, when set to a non-empty value, makes the test write the
// redo and messages sections of each scenario file instead of comparing with
// them. When set to lobScenariosUpdateNoLOB, it writes only the nolob sections,
// from the stored redo, and leaves the redo and messages sections as they are.
const (
	lobScenariosUpdateEnv   = "LOB_SCENARIOS_UPDATE"
	lobScenariosUpdateNoLOB = "nolob"
)

// TestIntegrationLOBScenarios runs the SQL of each scenario in
// testdata/lob_scenarios on a real Oracle database, once per storage and
// logging combination the file records, reads the redo of its transaction
// through the miner's own LogMiner query and row reader, and replays it through
// the miner. It makes the checks of TestLOBScenarios on that fresh recording,
// and checks that the values of want.json are the ones the database holds. For
// a combination that the file also records with lob_enabled false, it reads the
// redo a second time with the query of a miner that has lob_enabled false, and
// checks that it is the recording without its LOB rows, which is what
// TestLOBScenarios replays. The recording itself is not required to equal the
// stored one, as LOB chunks are not always written in the same order: a
// difference is only logged. With LOB_SCENARIOS_UPDATE=1 it stores the fresh
// recording and the messages it replays to. With LOB_SCENARIOS_UPDATE=nolob it
// stores only the messages that the stored redo replays to with lob_enabled
// false.
//
// LOB_SCENARIOS_ONLY, a comma separated list of substrings, selects the files
// whose name contains one of them.
func TestIntegrationLOBScenarios(t *testing.T) {
	integration.CheckSkip(t)

	// Not parallel: the scenarios share one database and update mode writes files.
	updateMode := os.Getenv(lobScenariosUpdateEnv)
	updateNoLOB := updateMode == lobScenariosUpdateNoLOB
	update := updateMode != "" && !updateNoLOB
	only := strings.Split(os.Getenv("LOB_SCENARIOS_ONLY"), ",")
	for _, sc := range lobscenario.Load(t, lobScenarioDir) {
		if os.Getenv("LOB_SCENARIOS_ONLY") != "" && !slices.ContainsFunc(only, func(s string) bool { return strings.Contains(sc.Name, s) }) {
			continue
		}
		t.Run(sc.Name, func(t *testing.T) {
			for _, combo := range sc.Combos {
				t.Run(combo.String(), func(t *testing.T) {
					events, version := recordLOBScenario(t, sc, combo)
					fresh := lobscenario.EncodeRedo(events)

					if stored, ok := sc.Redo[combo]; ok && !update {
						if diff := lobscenario.DescribeRedoDiff(lobscenario.DecodeRedo(t, stored), events); diff != "" {
							t.Logf("the fresh recording differs from redo.%s.jsonl (not a failure, LOB chunks are not always written in the same order): %s", combo, diff)
						}
					}

					redo := fresh
					if updateNoLOB {
						redo = sc.Redo[combo]
					}
					msgs := replayLOBScenario(t, sc, lobscenario.DecodeRedo(t, fresh), combo, true)
					var golden *string
					if update {
						sc.Redo[combo] = fresh
						sc.Messages[combo] = lobscenario.MessagesGolden(msgs)
						sc.RecordedOn = strings.Join(strings.Fields(version), " ")
					} else if g, ok := sc.Messages[combo]; ok {
						golden = &g
					} else {
						t.Logf("messages.%s.jsonl is not recorded yet, not comparing the messages", combo)
					}
					for _, p := range lobscenario.Assert(t, sc, combo, msgs, golden) {
						t.Logf("%s (%s): %s", sc.Name, combo, p)
					}

					if slices.Contains(sc.NoLOB, combo) {
						// The messages of lob_enabled false come from the redo that
						// its own query returns, which is the recording without
						// the LOB rows.
						noLOBEvents := lobscenario.WithoutLOBOps(lobscenario.DecodeRedo(t, redo))
						noLOBMsgs := replayLOBScenario(t, sc, noLOBEvents, combo, false)
						var noLOBGolden *string
						if update || updateNoLOB {
							sc.NoLOBMessages[combo] = lobscenario.MessagesGolden(noLOBMsgs)
						} else if g, ok := sc.NoLOBMessages[combo]; ok {
							noLOBGolden = &g
						} else {
							t.Logf("nolob.%s.jsonl is not recorded yet, not comparing the messages", combo)
						}
						for _, p := range lobscenario.AssertNoLOB(t, sc, combo, noLOBMsgs, noLOBGolden) {
							t.Logf("%s (%s, lob_enabled false): %s", sc.Name, combo, p)
						}
					}
					if update || updateNoLOB {
						require.NoError(t, os.WriteFile(sc.Path, sc.Format(), 0o644))
					}
				})
			}
		})
	}
}

// recordLOBScenario creates the scenario table in a new schema with the storage
// and logging of combo, runs setup and then the steps as one transaction, checks
// that the database holds the values of want.json, and returns the normalised
// redo of that transaction and the database version. When the file also records
// the combination with lob_enabled false, it fails unless the redo that the
// query of such a miner returns is the redo without its LOB rows.
func recordLOBScenario(t *testing.T, sc *lobscenario.Scenario, combo lobscenario.Combo) ([]*sqlredo.RedoEvent, string) {
	t.Helper()
	ctx := t.Context()
	_, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	for i, stmt := range lobscenario.SQL(t, sc.Setup, db.Schema, combo) {
		_, err := db.ExecContext(ctx, stmt.SQL, stmt.Args...)
		require.NoError(t, err, "setup.sql statement %d: %s", i+1, stmt.SQL)
	}

	var version string
	require.NoError(t, db.QueryRowContext(ctx, `SELECT BANNER_FULL FROM V$VERSION FETCH FIRST 1 ROW ONLY`).Scan(&version))

	// The transaction starts after startSCN: its changes can carry the SCN read
	// here, so the range starts one below.
	startSCN := currentSCN(t, db.DB) - 1

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	var xid sqlredo.TransactionID
	for i, stmt := range lobscenario.SQL(t, sc.Steps, db.Schema, combo) {
		_, err := tx.ExecContext(ctx, stmt.SQL, stmt.Args...)
		require.NoError(t, err, "steps.sql statement %d: %s", i+1, stmt.SQL)
		if i == 0 {
			// Oracle formats the ID as USN.SLOT.SEQ, as the miner reads XID.
			var id string
			require.NoError(t, tx.QueryRowContext(ctx, `SELECT DBMS_TRANSACTION.LOCAL_TRANSACTION_ID FROM DUAL`).Scan(&id))
			xid = sqlredo.TransactionID(id)
		}
	}
	require.NotEmpty(t, xid, "steps.sql has no statement")
	require.NoError(t, tx.Commit())
	endSCN := currentSCN(t, db.DB)

	checkLOBWantAgainstDB(t, sc, db)

	events := captureLOBRedo(t, db, startSCN, endSCN, true)
	require.NotEmpty(t, events, "no redo was read for SCN %d to %d", startSCN, endSCN)
	normalised := lobscenario.NormaliseRedo(events, db.Schema, xid)
	require.NotEmpty(t, normalised, "no redo of transaction %s among %d rows read", xid, len(events))
	require.Equal(t, sqlredo.OpStart, normalised[0].Operation, "the START of transaction %s was not read", xid)
	require.Equal(t, sqlredo.OpCommit, normalised[len(normalised)-1].Operation, "the COMMIT of transaction %s was not read", xid)

	if slices.Contains(sc.NoLOB, combo) {
		noLOB := lobscenario.NormaliseRedo(captureLOBRedo(t, db, startSCN, endSCN, false), db.Schema, xid)
		// The rs_id of a row is its rank among the values of the recording, which
		// the missing LOB rows shift, so the comparison leaves it out.
		assert.Equal(t, lobscenario.EncodeRedo(withoutRSID(lobscenario.WithoutLOBOps(normalised))), lobscenario.EncodeRedo(withoutRSID(noLOB)),
			"the redo that the query of lob_enabled false returns is not the redo without the LOB rows")
	}
	return normalised, version
}

// withoutRSID returns copies of events without their RSID.
func withoutRSID(events []*sqlredo.RedoEvent) []*sqlredo.RedoEvent {
	out := make([]*sqlredo.RedoEvent, len(events))
	for i, ev := range events {
		c := *ev
		c.RSID = sql.NullString{}
		out[i] = &c
	}
	return out
}

// checkLOBWantAgainstDB fails when the database holds other LOB values than
// want.json says, or a row that want.json says is deleted. It makes a wrong
// hand-written or generated want.json fail here, and not as a wrong delivery.
func checkLOBWantAgainstDB(t *testing.T, sc *lobscenario.Scenario, db *oracledbtest.TestDB) {
	t.Helper()
	ctx := t.Context()
	table := db.Schema + "." + lobscenario.Table
	want := lobscenario.ParseWant(t, sc)
	for _, id := range lobscenario.SortedKeys(want, strings.Compare) {
		w := want[id]
		if w.Deleted {
			var rows int
			require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE id = :1", id).Scan(&rows), "id %s", id)
			assert.Zerof(t, rows, "id %s: want.json says the row is deleted but the database holds it", id)
			continue
		}
		for _, cols := range []map[string]string{w.Final, w.FinalAllCols, w.FinalKeyOnly} {
			for _, col := range lobscenario.SortedKeys(cols, strings.Compare) {
				var held any
				require.NoError(t, db.QueryRowContext(ctx, "SELECT "+col+" FROM "+table+" WHERE id = :1", id).Scan(&held), "id %s column %s", id, col)
				assert.Equalf(t, cols[col], lobscenario.ColumnText(held), "id %s: the database holds another value of %s than want.json says", id, col)
			}
		}
		if !w.HasValue {
			continue
		}
		var (
			length sql.NullInt64
			held   []byte
		)
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT DBMS_LOB.GETLENGTH("+sc.LOBColumn+"), "+sc.LOBColumn+" FROM "+table+" WHERE id = :1", id).Scan(&length, &held), "id %s: the row is not in the database", id)
		var got string
		switch {
		case !length.Valid:
			assert.Truef(t, w.IsNull, "id %s: the database holds NULL, want.json says %q", id, w.Value)
			continue
		case sc.LOBType == "BLOB":
			got = lobscenario.CompactBLOB(held)
		default:
			got = lobscenario.CompactLOB(string(held))
		}
		assert.Falsef(t, w.IsNull, "id %s: the database holds a value, want.json says NULL", id)
		assert.Equalf(t, w.Value, got, "id %s: the database holds another value than want.json says", id)
	}
}

func currentSCN(t *testing.T, db *sql.DB) uint64 {
	t.Helper()
	var scn uint64
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&scn))
	return scn
}

// captureLOBRedo reads the rows of the scenario table, and the transaction
// control rows around them, for SCNs in (startSCN, endSCN] the way the miner
// does in a mining cycle (with the query of a miner whose lob_enabled is
// lobEnabled): it starts a LogMiner session and calls
// queryLogMinerContents, which merges continuation rows.
func captureLOBRedo(t *testing.T, db *oracledbtest.TestDB, startSCN, endSCN uint64, lobEnabled bool) []*sqlredo.RedoEvent {
	t.Helper()
	ctx := t.Context()

	cfg := NewDefaultConfig()
	cfg.LOBEnabled = lobEnabled
	lm := NewMiner(db.DB, []replication.UserTable{{Schema: db.Schema, Name: lobscenario.Table}},
		&publisherStub{}, cfg, nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		// t.Context() is cancelled before cleanup runs.
		bg := context.Background()
		if lm.sessionMgr.IsActive() {
			_ = lm.sessionMgr.EndSession(bg, conn)
		}
		_ = lm.Close()
		_ = conn.Close()
	})
	require.NoError(t, replication.ApplyNLSSettings(ctx, conn))
	require.NoError(t, lm.prepareLogsAndStartSession(ctx, conn, startSCN, endSCN, nil))

	var events []*sqlredo.RedoEvent
	_, err = lm.queryLogMinerContents(ctx, conn, startSCN, endSCN, 1, func(_ context.Context, ev *sqlredo.RedoEvent) error {
		events = append(events, ev)
		return nil
	})
	require.NoError(t, err)
	t.Logf("read %d rows for SCN %d to %d, of which %d are in the scenario transaction's table", len(events), startSCN, endSCN, countTable(events))
	return events
}

func countTable(events []*sqlredo.RedoEvent) int {
	n := 0
	for _, ev := range events {
		if strings.EqualFold(ev.TableName.String, lobscenario.Table) {
			n++
		}
	}
	return n
}
