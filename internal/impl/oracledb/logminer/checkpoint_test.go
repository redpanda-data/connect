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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// TestPerRowCheckpointAtCommit checks that the last published row gets commit
// SCN - 1, capped below other open transactions, and that earlier rows also
// stay below their own transaction's start.
func TestPerRowCheckpointAtCommit(t *testing.T) {
	tests := []struct {
		name string
		// others are the start SCNs of transactions still open at the commit.
		others []uint64
		rows   int
		// noStart omits the OpStart, so the first DML (SCN 101) is the start.
		noStart bool
		want    []replication.SCN
	}{
		{
			name: "single row transaction",
			rows: 1,
			want: []replication.SCN{499},
		},
		{
			name: "multi row, no other transaction",
			rows: 3,
			want: []replication.SCN{99, 99, 499},
		},
		{
			name:   "other transaction started before this one",
			others: []uint64{50},
			rows:   3,
			want:   []replication.SCN{49, 49, 49},
		},
		{
			name:   "other transaction started between start and commit",
			others: []uint64{200},
			rows:   3,
			want:   []replication.SCN{99, 99, 199},
		},
		{
			name:   "several others, lowest wins",
			others: []uint64{300, 200},
			rows:   2,
			want:   []replication.SCN{99, 199},
		},
		{
			name:    "no start, first DML is the transaction start",
			rows:    3,
			noStart: true,
			want:    []replication.SCN{100, 100, 499},
		},
		{
			name:    "no start, other transaction started before the first DML",
			others:  []uint64{50},
			rows:    3,
			noStart: true,
			want:    []replication.SCN{49, 49, 49},
		},
		{
			name:    "no start, other transaction started after the first DML",
			others:  []uint64{200},
			rows:    3,
			noStart: true,
			want:    []replication.SCN{100, 100, 199},
		},
	}
	for _, cc := range ckptCaches() {
		t.Run(cc.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					lm := ckptMinerWith(cc.new(t))
					pub := lm.publisher.(*publisherStub)
					ctx := t.Context()

					for i, start := range test.others {
						id := sqlredo.TransactionID(fmt.Sprintf("other%d", i))
						require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(start, sqlredo.OpStart, id)))
						require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(start+1, id, "o")))
					}
					if !test.noStart {
						require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(100, sqlredo.OpStart, "A")))
					}
					for i := range test.rows {
						require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(uint64(101+i), "A", fmt.Sprintf("a%d", i))))
					}
					require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(500, sqlredo.OpCommit, "A")))

					require.Equal(t, test.want, ckptsOf(pub))
					for _, m := range pub.messages {
						assert.Equal(t, replication.SCN(500), m.SCN, "scn metadata stays the commit SCN")
					}
				})
			}
		})
	}
}

// TestPerRowCheckpointWithLOBRows checks that the final checkpoint is on the
// last published row when LOB handling suppresses or synthesizes rows.
func TestPerRowCheckpointWithLOBRows(t *testing.T) {
	newLOBMiner := func() (*LogMiner, *publisherStub) {
		lm := ckptMiner()
		lm.cfg.LOBEnabled = true
		lm.lobColTypes = map[string]string{"TESTDB.T.DESC": "CLOB", "TESTDB.T.DOC": "CLOB"}
		return lm, lm.publisher.(*publisherStub)
	}

	// No OpStart, so the first LOB event (SCN 110) is the start.
	for _, cc := range ckptCaches() {
		t.Run("no start, first event is a LOB event/"+cc.name, func(t *testing.T) {
			lm := ckptMinerWith(cc.new(t))
			lm.cfg.LOBEnabled = true
			lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}
			pub := lm.publisher.(*publisherStub)
			ctx := t.Context()

			require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{
				SCN:           110,
				Operation:     sqlredo.OpSelectLobLocator,
				TransactionID: "A",
				SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
				TableName:     sql.NullString{String: "T", Valid: true},
				SQLRedo:       sql.NullString{String: `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`, Valid: true},
			}))
			require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{
				SCN:           111,
				Operation:     sqlredo.OpLobWrite,
				TransactionID: "A",
				SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
				TableName:     sql.NullString{String: "T", Valid: true},
				SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
			}))
			require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(120, "A", "1")))
			require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(121, "A", "2")))
			require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(500, sqlredo.OpCommit, "A")))

			require.Len(t, pub.messages, 3, "two INSERTs plus the synthesized LOB UPDATE")
			assert.Equal(t, []replication.SCN{109, 109, 499}, ckptsOf(pub))
		})
	}

	t.Run("trailing suppressed LOB-only update", func(t *testing.T) {
		lm, pub := newLOBMiner()
		ctx := t.Context()
		require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(100, sqlredo.OpStart, "A")))
		require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(101, "A", "1")))
		require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(102, "A", "2")))
		require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{
			SCN:           103,
			Operation:     sqlredo.OpUpdate,
			TransactionID: "A",
			SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
			TableName:     sql.NullString{String: "T", Valid: true},
			SQLRedo:       sql.NullString{String: `update "TESTDB"."T" set "DESC" = 'row2 desc' where "ID" = '2'`, Valid: true},
		}))
		require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(500, sqlredo.OpCommit, "A")))

		require.Len(t, pub.messages, 2, "the trailing LOB-only UPDATE must be merged and suppressed")
		assert.Equal(t, "row2 desc", pub.messages[1].Data.(map[string]any)["DESC"])
		assert.Equal(t, []replication.SCN{99, 499}, ckptsOf(pub))
	})

	t.Run("trailing synthesized LOB update", func(t *testing.T) {
		lm, pub := newLOBMiner()
		ctx := t.Context()
		require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(100, sqlredo.OpStart, "A")))
		// The INSERT is on another table, so the LOB write becomes a
		// synthesized UPDATE at COMMIT.
		other := ckptInsert(101, "A", "1")
		other.TableName = sql.NullString{String: "U", Valid: true}
		other.SQLRedo = sql.NullString{String: `insert into "TESTDB"."U" ("ID") values ('1')`, Valid: true}
		require.NoError(t, lm.processRedoEvent(ctx, other))
		require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{
			SCN:           110,
			Operation:     sqlredo.OpSelectLobLocator,
			TransactionID: "A",
			SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
			TableName:     sql.NullString{String: "T", Valid: true},
			SQLRedo:       sql.NullString{String: `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`, Valid: true},
		}))
		require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{
			SCN:           111,
			Operation:     sqlredo.OpLobWrite,
			TransactionID: "A",
			SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
			TableName:     sql.NullString{String: "T", Valid: true},
			SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
		}))
		require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(500, sqlredo.OpCommit, "A")))

		require.Len(t, pub.messages, 2, "INSERT plus the synthesized LOB UPDATE")
		last := pub.messages[1].Data.(map[string]any)
		assert.Equal(t, "hello", last["DOC"], "the synthesized UPDATE must be the last row")
		assert.Equal(t, []replication.SCN{99, 499}, ckptsOf(pub))
	})
}

// TestPerRowCheckpointRestartAtEveryBatchBoundary acks the first k rows of a
// transaction, for every k, and restarts from row k's checkpoint. No row may
// be lost. Duplicates are allowed.
func TestPerRowCheckpointRestartAtEveryBatchBoundary(t *testing.T) {
	events := []*sqlredo.RedoEvent{
		ckptCtl(100, sqlredo.OpStart, "A"),
		ckptInsert(101, "A", "a1"),
		ckptInsert(102, "A", "a2"),
		ckptInsert(103, "A", "a3"),
		ckptCtl(500, sqlredo.OpCommit, "A"),
	}
	for _, cc := range ckptCaches() {
		t.Run(cc.name, func(t *testing.T) {
			run1 := ckptMinerWith(cc.new(t))
			for _, ev := range events {
				require.NoError(t, run1.processRedoEvent(t.Context(), ev))
			}
			all := run1.publisher.(*publisherStub).messages
			require.Len(t, all, 3)
			// Earlier rows use the cached transaction SCN.
			require.Equal(t, []replication.SCN{99, 99, 499}, ckptsOf(run1.publisher.(*publisherStub)))

			for acked := 0; acked <= len(all); acked++ {
				t.Run(fmt.Sprintf("acked_prefix_%d", acked), func(t *testing.T) {
					checkpoint := uint64(0)
					if acked > 0 {
						checkpoint = uint64(all[acked-1].CheckpointSCN)
					}
					// A restart begins with an empty cache.
					lm2 := ckptMinerWith(cc.new(t))
					for _, ev := range events {
						if ev.SCN > checkpoint {
							require.NoError(t, lm2.processRedoEvent(t.Context(), ev))
						}
					}
					got := append(ckptIDsOf(all[:acked]), ckptIDsOf(lm2.publisher.(*publisherStub).messages)...)
					for _, id := range []string{"a1", "a2", "a3"} {
						require.Contains(t, got, id, "row %s lost after acking %d rows (durable checkpoint %d)", id, acked, checkpoint)
					}
				})
			}
		})
	}
}

// TestCheckpointAtSharedCommitSCNDoesNotLoseNextTransaction checks that a
// restart after A is acked still reads transaction B, whose rows share A's
// commit SCN and follow A's COMMIT.
func TestCheckpointAtSharedCommitSCNDoesNotLoseNextTransaction(t *testing.T) {
	aEvents := []*sqlredo.RedoEvent{
		ckptCtl(100, sqlredo.OpStart, "A"),
		ckptInsert(105, "A", "a1"),
		ckptCtl(110, sqlredo.OpCommit, "A"),
	}

	tests := []struct {
		name    string
		bEvents []*sqlredo.RedoEvent
		wantIDs []string // B's rows that must be published across both runs
	}{
		{
			name: "two row transaction",
			bEvents: []*sqlredo.RedoEvent{
				ckptCtl(110, sqlredo.OpStart, "B"),
				ckptInsert(110, "B", "b1"),
				ckptInsert(120, "B", "b2"),
				ckptCtl(130, sqlredo.OpCommit, "B"),
			},
			wantIDs: []string{"b1", "b2"},
		},
		{
			name: "single row transaction at the shared SCN",
			bEvents: []*sqlredo.RedoEvent{
				ckptCtl(110, sqlredo.OpStart, "B"),
				ckptInsert(110, "B", "b1"),
				ckptCtl(130, sqlredo.OpCommit, "B"),
			},
			wantIDs: []string{"b1"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Run 1: mine up to A's COMMIT, then crash before B's events.
			lm1 := ckptMiner()
			pub1 := lm1.publisher.(*publisherStub)
			for _, ev := range aEvents {
				require.NoError(t, lm1.processRedoEvent(t.Context(), ev))
			}
			require.Len(t, pub1.messages, 1)
			checkpoint := uint64(pub1.messages[0].CheckpointSCN)
			// A is acked, so this checkpoint is durable.

			// Run 2: a fresh miner gets the rows above the checkpoint, as
			// logMinerRangeClause would return them.
			lm2 := ckptMiner()
			pub2 := lm2.publisher.(*publisherStub)
			for _, ev := range test.bEvents {
				if ev.SCN > checkpoint {
					require.NoError(t, lm2.processRedoEvent(t.Context(), ev))
				}
			}

			got := append(ckptIDsOf(pub1.messages), ckptIDsOf(pub2.messages)...)
			for _, id := range test.wantIDs {
				require.Contains(t, got, id, "row %s of transaction B was never published (checkpoint %d skipped its START/DML at the shared SCN)", id, checkpoint)
			}
		})
	}
}

func ckptInsert(scn uint64, txn sqlredo.TransactionID, id string) *sqlredo.RedoEvent {
	return &sqlredo.RedoEvent{
		SCN:           scn,
		Operation:     sqlredo.OpInsert,
		TransactionID: txn,
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: fmt.Sprintf(`insert into "TESTDB"."T" ("ID") values ('%s')`, id), Valid: true},
	}
}

func ckptCtl(scn uint64, op sqlredo.Operation, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
	return &sqlredo.RedoEvent{SCN: scn, Operation: op, TransactionID: txn}
}

func ckptMiner() *LogMiner {
	return ckptMinerWith(newCkptInMemoryCache(nil))
}

func ckptMinerWith(cache TransactionCache) *LogMiner {
	return newLogMiner(&publisherStub{}, cache)
}

func newCkptInMemoryCache(*testing.T) TransactionCache {
	return NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
}

func newCkptConnectCache(t *testing.T) TransactionCache {
	t.Helper()
	res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
	cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: 0}
	return NewConnectCacheResource(res, cfg, res.Metrics(), service.NewLoggerFromSlog(slog.Default()))
}

// ckptCaches returns a constructor of an empty cache per implementation.
func ckptCaches() []struct {
	name string
	new  func(*testing.T) TransactionCache
} {
	return []struct {
		name string
		new  func(*testing.T) TransactionCache
	}{
		{"in_memory", newCkptInMemoryCache},
		{"connect_cache_resource", newCkptConnectCache},
	}
}

func ckptsOf(pub *publisherStub) []replication.SCN {
	out := make([]replication.SCN, 0, len(pub.messages))
	for _, m := range pub.messages {
		out = append(out, m.CheckpointSCN)
	}
	return out
}

func ckptIDsOf(msgs []*replication.MessageEvent) []string {
	var ids []string
	for _, m := range msgs {
		if d, ok := m.Data.(map[string]any); ok {
			ids = append(ids, fmt.Sprint(d["ID"]))
		}
	}
	return ids
}
