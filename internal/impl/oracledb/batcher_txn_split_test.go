// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// txnSplitEvent is one row of a committed transaction, with the commit SCN
// and the row's own checkpoint.
func txnSplitEvent(scn, checkpoint replication.SCN, row int) *replication.MessageEvent {
	e := streamingEvent(scn)
	e.SCN = scn
	e.CheckpointSCN = checkpoint
	e.Data = map[string]any{"a": row}
	return e
}

// TestTxnSplitAcrossBatchesDoesNotPersistCommitSCN checks that acking the
// first batch of a split transaction persists nothing at or above its start
// SCN while later rows are unacked. TestPerRowCheckpointAtCommit covers the
// checkpoints that the miner emits.
func TestTxnSplitAcrossBatchesDoesNotPersistCommitSCN(t *testing.T) {
	const (
		startSCN  = replication.SCN(100)
		commitSCN = replication.SCN(500)
	)
	rowCheckpoints := []replication.SCN{startSCN - 1, startSCN - 1, commitSCN - 1}

	setup := func(t *testing.T) (*batchPublisher, func() []replication.SCN, asyncMessage) {
		t.Helper()
		ctx := t.Context()
		// Count=2 cuts the 3-row transaction into [r1 r2] and [r3].
		publisher, cachedSCNs := newTestBatchPublisherWithCount(t, 2)

		got := make(chan asyncMessage, 1)
		go func() { got <- <-publisher.msgs() }()
		for i, cp := range rowCheckpoints {
			require.NoError(t, publisher.Publish(ctx, txnSplitEvent(commitSCN, cp, i+1)))
		}

		var first asyncMessage
		select {
		case first = <-got:
			require.Len(t, first.msg, 2)
		case <-time.After(5 * time.Second):
			t.Fatal("first batch was never published")
		}
		return publisher, cachedSCNs, first
	}

	requireBelowStart := func(t *testing.T, scns []replication.SCN, state string) {
		t.Helper()
		for _, scn := range scns {
			require.Less(t, scn, startSCN, "persisted SCN %s although row 3 of the transaction is %s; a resume would skip it", scn, state)
		}
	}

	t.Run("remainder still buffered", func(t *testing.T) {
		publisher, cachedSCNs, first := setup(t)
		require.NoError(t, first.ackFn(t.Context(), nil))
		requireBelowStart(t, cachedSCNs(), "unacked (buffered)")

		got := make(chan asyncMessage, 1)
		go func() { got <- <-publisher.msgs() }()
		require.NoError(t, publisher.flushCurrent(t.Context()))
		select {
		case second := <-got:
			require.NoError(t, second.ackFn(t.Context(), nil))
		case <-time.After(5 * time.Second):
			t.Fatal("remainder batch was never published")
		}
		require.Contains(t, cachedSCNs(), commitSCN-1, "acking the whole transaction must persist commit SCN - 1")
	})

	t.Run("remainder flushed but unacked", func(t *testing.T) {
		publisher, cachedSCNs, first := setup(t)
		ctx := t.Context()

		got := make(chan asyncMessage, 1)
		go func() { got <- <-publisher.msgs() }()
		require.NoError(t, publisher.flushCurrent(ctx))
		var second asyncMessage
		select {
		case second = <-got:
			require.Len(t, second.msg, 1)
		case <-time.After(5 * time.Second):
			t.Fatal("remainder batch was never published")
		}

		require.NoError(t, first.ackFn(ctx, nil))
		requireBelowStart(t, cachedSCNs(), "delivered but unacked")

		require.NoError(t, second.ackFn(ctx, nil))
		require.Contains(t, cachedSCNs(), commitSCN-1, "acking the whole transaction must persist commit SCN - 1")
	})
}
