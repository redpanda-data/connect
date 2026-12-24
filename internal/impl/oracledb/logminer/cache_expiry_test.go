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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// This file tests a transaction_cache that expires or evicts the metadata key
// of an open transaction. The rows of that transaction must never be dropped
// without an error.

// errTextLost is in the error for a transaction whose keys are gone.
const errTextLost = "is missing from the transaction cache"

// expireMeta removes the metadata key of an open transaction, as a TTL does.
func (e *faultEnv) expireMeta(t *testing.T, id sqlredo.TransactionID) {
	t.Helper()
	require.NoError(t, e.cache.Delete(t.Context(), metaKeyOf(e.newCache(0), id)))
}

// restart returns a rig that resumes from the checkpoint of r with a new
// miner over the same cache, as the input does after an error.
func (e *faultEnv) restart(t *testing.T, r *cycleRig) *cycleRig {
	t.Helper()
	next := e.rigOpts(0).newRig(t)
	next.lm.currentSCN = r.checkpoint()
	next.script(r.rows...)
	return next
}

func TestExpiredMetadataDuringReplay(t *testing.T) {
	env := newFaultEnv(t)
	r := env.rigOpts(0).newRig(t)
	r.script(
		rowStart(1001, xidT),
		rowInsert(1002, xidT, "1").withRS("0x1", 0),
		rowInsert(1003, xidT, "2").withRS("0x2", 0),
		rowCommit(1035, xidT),
	)
	// The second window builds the row index and the third one trusts it.
	r.mustCycle(1010)
	r.mustCycle(1020)
	r.mustCycle(1030)
	env.expireMeta(t, xidT)

	require.ErrorContains(t, r.cycle(1040), errTextLost)
	assert.Empty(t, r.ids())

	r = env.restart(t, r)
	r.mustCycle(1040)
	assert.Equal(t, []any{"1", "2"}, r.ids(), "the restart re-reads the transaction from its START")
}

func TestExpiredMetadataAtCommit(t *testing.T) {
	env := newFaultEnv(t)
	r := env.rigOpts(0).newRig(t)
	r.script(rowStart(1001, xidT), rowInsert(1002, xidT, "1").withRS("0x1", 0))
	r.mustCycle(1010)
	env.expireMeta(t, xidT)

	err := r.lm.processRedoEvent(t.Context(), commitEv(1011, xidT))
	require.ErrorContains(t, err, errTextLost)
}

func TestExpiredMetadataBeforeNextRow(t *testing.T) {
	ctx := t.Context()
	env := newFaultEnv(t)
	c := env.newCache(0)
	require.NoError(t, c.StartTransaction(ctx, xidT, 1001))
	require.NoError(t, c.AddEvent(ctx, xidT, 1002, testDML))
	env.expireMeta(t, xidT)

	require.ErrorContains(t, c.AddEvent(ctx, xidT, 1003, testDML), errTextLost)
}

// TestExpiredMetadataWithoutRows checks that an open transaction with no rows
// yet, as on tables that are not captured, does not cause a restart.
func TestExpiredMetadataWithoutRows(t *testing.T) {
	env := newFaultEnv(t)
	r := env.rigOpts(0).newRig(t)
	r.script(
		rowStart(1001, xidT),
		rowInsert(1033, xidT, "1").withRS("0x1", 0),
		rowCommit(1035, xidT),
	)
	r.mustCycle(1010)
	r.mustCycle(1020)
	r.mustCycle(1030)
	env.expireMeta(t, xidT)

	r.mustCycle(1040)
	assert.Equal(t, []any{"1"}, r.ids())
	assert.Zero(t, env.activeGauge())
	assert.Zero(t, env.eventsGauge())
	assert.Empty(t, env.cache.allKeys())
}

// TestExpiredMetadataLOBOnly covers a transaction whose only changes are LOB
// writes. They are not in the cache, so its COMMIT must still publish them.
func TestExpiredMetadataLOBOnly(t *testing.T) {
	ctx := t.Context()
	env := newFaultEnv(t)
	lm, pub, _ := newMinerWithCache(t, env.newCache(0), true)
	require.NoError(t, lm.processRedoEvent(ctx, startEv(1001, xidT)))
	require.NoError(t, lm.processRedoEvent(ctx, lobEv(1002, xidT, sqlredo.OpSelectLobLocator, lobLocatorSQL)))
	require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(1003, xidT, "hello", 1)))
	env.expireMeta(t, xidT)

	require.NoError(t, lm.processRedoEvent(ctx, commitEv(1005, xidT)))
	require.Len(t, pub.messages, 1)
	assert.Equal(t, map[string]any{"ID": "42", "DOC": "hello"}, pub.messages[0].Data)
	assert.Zero(t, env.activeGauge())
}

// TestExpiredMetadataRollbackAndDiscard checks that a transaction whose rows are not needed
// ends without an error, and that no key or gauge value is left.
func TestExpiredMetadataRollbackAndDiscard(t *testing.T) {
	ends := map[string]func(*ConnectCacheResource) error{
		"rollback": func(c *ConnectCacheResource) error { return c.RollbackTransaction(t.Context(), xidT) },
		"discard":  func(c *ConnectCacheResource) error { return c.DiscardTransaction(t.Context(), xidT) },
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			env := newFaultEnv(t)
			c := env.newCache(0)
			require.NoError(t, c.StartTransaction(t.Context(), xidT, 1001))
			require.NoError(t, c.AddEvent(t.Context(), xidT, 1002, testDML))
			require.NoError(t, c.AddEvent(t.Context(), xidT, 1003, testDML))
			env.expireMeta(t, xidT)

			require.NoError(t, end(c))
			assert.Zero(t, env.activeGauge())
			assert.Zero(t, env.eventsGauge())
			assert.Empty(t, env.cache.allKeys())
		})
	}
}

// TestMemoryCacheTTL uses the real memory cache, which expires keys by default.
func TestMemoryCacheTTL(t *testing.T) {
	ctx := t.Context()
	sb := service.NewStreamBuilder()
	require.NoError(t, sb.AddCacheYAML("label: txn_cache\nmemory:\n  default_ttl: 20ms\n  compaction_interval: 1ms\n"))
	stream, err := sb.Build()
	require.NoError(t, err)
	c := newConnectCacheOver(stream.Resources())
	require.NoError(t, c.StartTransaction(ctx, xidT, 1001))
	require.NoError(t, c.AddEvent(ctx, xidT, 1002, testDML))
	require.Eventually(t, func() bool {
		m, err := c.readMetadata(ctx, xidT)
		return err == nil && m == nil
	}, 5*time.Second, 5*time.Millisecond)

	_, err = c.GetTransaction(ctx, xidT)
	require.ErrorContains(t, err, errTextLost)
}
