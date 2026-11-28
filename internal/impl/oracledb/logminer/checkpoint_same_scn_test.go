// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"database/sql"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// TestCheckpointAtSharedCommitSCNDoesNotLoseNextTransaction checks that a
// restart after A is acked still reads transaction B, whose rows share A's
// commit SCN and follow A's COMMIT.
func TestCheckpointAtSharedCommitSCNDoesNotLoseNextTransaction(t *testing.T) {
	insert := func(scn uint64, txn sqlredo.TransactionID, id string) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{
			SCN:           scn,
			Operation:     sqlredo.OpInsert,
			TransactionID: txn,
			SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
			TableName:     sql.NullString{String: "T", Valid: true},
			SQLRedo:       sql.NullString{String: fmt.Sprintf(`insert into "TESTDB"."T" ("ID") values ('%s')`, id), Valid: true},
		}
	}
	ctl := func(scn uint64, op sqlredo.Operation, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{SCN: scn, Operation: op, TransactionID: txn}
	}

	aEvents := []*sqlredo.RedoEvent{
		ctl(100, sqlredo.OpStart, "A"),
		insert(105, "A", "a1"),
		ctl(110, sqlredo.OpCommit, "A"),
	}

	tests := []struct {
		name    string
		bEvents []*sqlredo.RedoEvent
		wantIDs []string // B's rows that must be published across both runs
	}{
		{
			name: "two row transaction",
			bEvents: []*sqlredo.RedoEvent{
				ctl(110, sqlredo.OpStart, "B"),
				insert(110, "B", "b1"),
				insert(120, "B", "b2"),
				ctl(130, sqlredo.OpCommit, "B"),
			},
			wantIDs: []string{"b1", "b2"},
		},
		{
			name: "single row transaction at the shared SCN",
			bEvents: []*sqlredo.RedoEvent{
				ctl(110, sqlredo.OpStart, "B"),
				insert(110, "B", "b1"),
				ctl(130, sqlredo.OpCommit, "B"),
			},
			wantIDs: []string{"b1"},
		},
	}

	newMiner := func(pub Publisher) *LogMiner {
		cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		return newLogMiner(pub, cache)
	}
	idsOf := func(msgs []*replication.MessageEvent) []string {
		var ids []string
		for _, m := range msgs {
			if d, ok := m.Data.(map[string]any); ok {
				ids = append(ids, fmt.Sprint(d["ID"]))
			}
		}
		return ids
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Run 1: mine up to A's COMMIT, then crash before B's events.
			pub1 := &publisherStub{}
			lm1 := newMiner(pub1)
			for _, ev := range aEvents {
				require.NoError(t, lm1.processRedoEvent(t.Context(), ev))
			}
			require.Len(t, pub1.messages, 1)
			checkpoint := uint64(pub1.messages[0].CheckpointSCN)
			// A is acked, so this checkpoint is durable.

			// Run 2: a fresh miner gets the rows above the checkpoint, as
			// logMinerRangeClause would return them.
			pub2 := &publisherStub{}
			lm2 := newMiner(pub2)
			for _, ev := range test.bEvents {
				if ev.SCN > checkpoint {
					require.NoError(t, lm2.processRedoEvent(t.Context(), ev))
				}
			}

			got := append(idsOf(pub1.messages), idsOf(pub2.messages)...)
			for _, id := range test.wantIDs {
				require.Contains(t, got, id, "row %s of transaction B was never published (checkpoint %d skipped its START/DML at the shared SCN)", id, checkpoint)
			}
		})
	}
}
