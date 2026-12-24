// Copyright 2025 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package mssqlserver_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/microsoft/go-mssqldb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/mssqlserver/mssqlservertest"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestIntegration_MicrosoftSQLServerCDC_SnapshotAndStreaming(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	t.Run("With Default SQL Server Cache", func(t *testing.T) {
		t.Parallel()

		// Create tables
		connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.foo", "CREATE TABLE test.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.foo", "CREATE TABLE dbo.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.bar", "CREATE TABLE dbo.bar (id INT IDENTITY(1,1) PRIMARY KEY);"))

		// Insert 3000 rows across tables for initial snapshot streaming
		want := 3000
		for range 1000 {
			db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
			db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
			db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
		}

		db.WaitForCDCChanges(t.Context(), 1000, "test.foo", "dbo.foo", "dbo.bar")

		var (
			outBatches   []string
			outBatchesMu sync.Mutex
			stream       *service.Stream
			err          error
		)
		t.Log("Launching component...")
		{
			cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  checkpoint_cache: ""
  snapshot_max_batch_size: 10
  include: ["test.foo", "dbo.foo", "dbo.bar"]
  exclude: ["dbo.doesnotexist"]`

			streamBuilder := service.NewStreamBuilder()
			require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))
			require.NoError(t, streamBuilder.SetLoggerYAML(`level: DEBUG`))

			require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
				msgBytes, err := mb[0].AsBytes()
				require.NoError(t, err)
				outBatchesMu.Lock()
				outBatches = append(outBatches, string(msgBytes))
				outBatchesMu.Unlock()
				return nil
			}))

			stream, err = streamBuilder.Build()
			require.NoError(t, err)
			license.InjectTestService(stream.Resources())

			go func() {
				if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()

			t.Log("Verifying snapshot changes...")
			assert.Eventually(t, func() bool {
				outBatchesMu.Lock()
				defer outBatchesMu.Unlock()

				got := len(outBatches)
				if got > want {
					t.Fatalf("Wanted %d snapshot messages but got %d", want, got)
				}
				return got == want
			}, time.Minute*5, time.Second*1)
		}

		t.Log("Verifying streaming changes...")
		{
			// Clear the snapshot messages before the inserts. The input reads the change tables all the time, so it can
			// send some streaming changes before WaitForCDCChanges returns. A clear after the wait loses them.
			outBatchesMu.Lock()
			outBatches = nil
			outBatchesMu.Unlock()

			// insert streaming changes (reduced count to avoid CDC agent timeout under emulation)
			streamingRowsPerTable := 10
			streamingWant := streamingRowsPerTable * 3
			for range streamingRowsPerTable {
				db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
				db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
				db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
			}

			db.WaitForCDCChanges(t.Context(), 1000+streamingRowsPerTable, "test.foo", "dbo.foo", "dbo.bar")
			assert.Eventually(t, func() bool {
				outBatchesMu.Lock()
				defer outBatchesMu.Unlock()

				got := len(outBatches)
				if got > streamingWant {
					t.Fatalf("Wanted %d streaming changes but got %d", streamingWant, got)
				}
				return got == streamingWant
			}, time.Minute*5, time.Second*1)

		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("With Remote Default SQL Server Cache", func(t *testing.T) {
		t.Parallel()

		// Create tables
		connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.foo", "CREATE TABLE test.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.foo", "CREATE TABLE dbo.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.bar", "CREATE TABLE dbo.bar (id INT IDENTITY(1,1) PRIMARY KEY);"))

		// Insert 3000 rows across tables for initial snapshot streaming
		want := 3000
		for range 1000 {
			db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
			db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
			db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
		}

		db.WaitForCDCChanges(t.Context(), 1000, "test.foo", "dbo.foo", "dbo.bar")

		var (
			outBatches   []string
			outBatchesMu sync.Mutex
			stream       *service.Stream
			err          error
		)
		t.Log("Launching component...")
		{
			cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  checkpoint_cache: ""
  checkpoint_cache_connection_string: %s
  snapshot_max_batch_size: 10
  include: ["test.foo", "dbo.foo", "dbo.bar"]
  exclude: ["dbo.doesnotexist"]`

			streamBuilder := service.NewStreamBuilder()
			require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr, connStr)))
			require.NoError(t, streamBuilder.SetLoggerYAML(`level: DEBUG`))

			require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
				msgBytes, err := mb[0].AsBytes()
				require.NoError(t, err)
				outBatchesMu.Lock()
				outBatches = append(outBatches, string(msgBytes))
				outBatchesMu.Unlock()
				return nil
			}))

			stream, err = streamBuilder.Build()
			require.NoError(t, err)
			license.InjectTestService(stream.Resources())

			go func() {
				if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()

			t.Log("Verifying snapshot changes...")
			assert.Eventually(t, func() bool {
				outBatchesMu.Lock()
				defer outBatchesMu.Unlock()

				got := len(outBatches)
				if got > want {
					t.Fatalf("Wanted %d snapshot messages but got %d", want, got)
				}
				return got == want
			}, time.Minute*5, time.Second*1)
		}

		t.Log("Verifying streaming changes...")
		{
			// Clear the snapshot messages before the inserts. The input reads the change tables all the time, so it can
			// send some streaming changes before WaitForCDCChanges returns. A clear after the wait loses them.
			outBatchesMu.Lock()
			outBatches = nil
			outBatchesMu.Unlock()

			// insert streaming changes (reduced count to avoid CDC agent timeout under emulation)
			streamingRowsPerTable := 10
			streamingWant := streamingRowsPerTable * 3
			for range streamingRowsPerTable {
				db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
				db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
				db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
			}

			db.WaitForCDCChanges(t.Context(), 1000+streamingRowsPerTable, "test.foo", "dbo.foo", "dbo.bar")
			assert.Eventually(t, func() bool {
				outBatchesMu.Lock()
				defer outBatchesMu.Unlock()

				got := len(outBatches)
				if got > streamingWant {
					t.Fatalf("Wanted %d streaming changes but got %d", streamingWant, got)
				}
				return got == streamingWant
			}, time.Minute*5, time.Second*1)

		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("With Cache Component", func(t *testing.T) {
		t.Parallel()

		// Create tables
		connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.foo", "CREATE TABLE test.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.foo", "CREATE TABLE dbo.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
		require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.bar", "CREATE TABLE dbo.bar (id INT IDENTITY(1,1) PRIMARY KEY);"))

		// Insert 3000 rows across tables for initial snapshot streaming
		want := 3000
		for range 1000 {
			db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
			db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
			db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
		}

		db.WaitForCDCChanges(t.Context(), 1000, "test.foo", "dbo.foo", "dbo.bar")

		var (
			outBatches   []string
			outBatchesMu sync.Mutex
			stream       *service.Stream
			err          error
		)
		t.Log("Launching component...")
		{
			cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  snapshot_max_batch_size: 10
  include: ["test.foo", "dbo.foo", "dbo.bar"]
  exclude: ["dbo.doesnotexist"]
  checkpoint_cache: "foocache"`

			cacheConf := fmt.Sprintf(`
label: foocache
file:
  directory: %s`, t.TempDir())

			streamBuilder := service.NewStreamBuilder()
			require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))
			require.NoError(t, streamBuilder.AddCacheYAML(cacheConf))
			require.NoError(t, streamBuilder.SetLoggerYAML(`level: DEBUG`))

			require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
				msgBytes, err := mb[0].AsBytes()
				require.NoError(t, err)
				outBatchesMu.Lock()
				outBatches = append(outBatches, string(msgBytes))
				outBatchesMu.Unlock()
				return nil
			}))

			stream, err = streamBuilder.Build()
			require.NoError(t, err)
			license.InjectTestService(stream.Resources())

			go func() {
				if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()

			t.Log("Verifying snapshot changes...")
			assert.Eventually(t, func() bool {
				outBatchesMu.Lock()
				defer outBatchesMu.Unlock()

				got := len(outBatches)
				if got > want {
					t.Fatalf("Wanted %d snapshot changes but got %d", want, got)
				}
				return got == want
			}, time.Minute*5, time.Second*1)
		}

		t.Log("Verifying streaming changes...")
		{
			// Clear the snapshot messages before the inserts. The input reads the change tables all the time, so it can
			// send some streaming changes before WaitForCDCChanges returns. A clear after the wait loses them.
			outBatchesMu.Lock()
			outBatches = nil
			outBatchesMu.Unlock()

			// insert streaming changes (reduced count to avoid CDC agent timeout under emulation)
			streamingRowsPerTable := 10
			streamingWant := streamingRowsPerTable * 3
			for range streamingRowsPerTable {
				db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
				db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
				db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
			}

			db.WaitForCDCChanges(t.Context(), 1000+streamingRowsPerTable, "test.foo", "dbo.foo", "dbo.bar")
			assert.Eventually(t, func() bool {
				outBatchesMu.Lock()
				defer outBatchesMu.Unlock()

				got := len(outBatches)
				if got > streamingWant {
					t.Fatalf("Wanted %d streaming changes but got %d", streamingWant, got)
				}
				return got == streamingWant
			}, time.Minute*5, time.Second*1)

		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})
}

func TestIntegration_MicrosoftSQLServerCDC_ConcurrentSnapshot(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	// Create tables
	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.foo", "CREATE TABLE test.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.foo", "CREATE TABLE dbo.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.bar", "CREATE TABLE dbo.bar (id INT IDENTITY(1,1) PRIMARY KEY);"))

	// Insert 3000 rows across tables for initial snapshot streaming
	want := 3000
	for range 1000 {
		db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
		db.MustExec("INSERT INTO dbo.foo DEFAULT VALUES")
		db.MustExec("INSERT INTO dbo.bar DEFAULT VALUES")
	}

	db.WaitForCDCChanges(t.Context(), 1000, "test.foo", "dbo.foo", "dbo.bar")

	var (
		outBatches   []string
		outBatchesMu sync.Mutex
		stream       *service.Stream
		err          error
	)
	t.Log("Launching component...")
	{
		cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  snapshot_max_batch_size: 10
  max_parallel_snapshot_tables: 3
  include: ["test.foo", "dbo.foo", "dbo.bar"]
  exclude: ["dbo.doesnotexist"]`

		streamBuilder := service.NewStreamBuilder()
		require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))
		require.NoError(t, streamBuilder.SetLoggerYAML(`level: DEBUG`))

		require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
			msgBytes, err := mb[0].AsBytes()
			require.NoError(t, err)
			outBatchesMu.Lock()
			outBatches = append(outBatches, string(msgBytes))
			outBatchesMu.Unlock()
			return nil
		}))

		stream, err = streamBuilder.Build()
		require.NoError(t, err)
		license.InjectTestService(stream.Resources())

		go func() {
			if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()

		t.Log("Verifying snapshot changes...")
		assert.Eventually(t, func() bool {
			outBatchesMu.Lock()
			defer outBatchesMu.Unlock()

			got := len(outBatches)
			if got > want {
				t.Fatalf("Wanted %d snapshot messages but got %d", want, got)
			}
			return got == want
		}, time.Minute*5, time.Second*1)
	}

	require.NoError(t, stream.StopWithin(time.Second*10))
}

// TestIntegration_MicrosoftSQLServerCDC_SnapshotAckBarrier verifies that a
// crash during the snapshot->streaming handoff (after snapshot rows are
// emitted but before they are acknowledged) does not lose data: because the
// post-snapshot LSN is only persisted once every snapshot batch is acked, the
// snapshot must re-run on restart. See CON-504.
func TestIntegration_MicrosoftSQLServerCDC_SnapshotAckBarrier(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.barrier", "CREATE TABLE dbo.barrier (id INT IDENTITY(1,1) PRIMARY KEY);"))

	const rowCount = 5
	for range rowCount {
		db.MustExec("INSERT INTO dbo.barrier DEFAULT VALUES")
	}
	db.WaitForCDCChanges(t.Context(), rowCount, "dbo.barrier")

	// batching.count == rowCount forces all snapshot rows into a single output
	// batch, so the run-1 consumer receives them all at once and can then block
	// without acking - reproducing the "emitted but not yet acked" handoff state.
	cfg := fmt.Sprintf(`
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  checkpoint_cache: ""
  include: ["dbo.barrier"]
  batching:
    count: %d
    period: 1h`, connStr, rowCount)

	// Run 1: receive the snapshot rows but never acknowledge them, then
	// simulate a crash by cancelling the run before the LSN can be persisted.
	t.Log("Launching run 1 (blocked consumer, simulated crash)...")
	received := make(chan struct{}, 1)
	run1Builder := service.NewStreamBuilder()
	require.NoError(t, run1Builder.AddInputYAML(cfg))
	require.NoError(t, run1Builder.SetLoggerYAML(`level: INFO`))
	require.NoError(t, run1Builder.AddBatchConsumerFunc(func(ctx context.Context, _ service.MessageBatch) error {
		select {
		case received <- struct{}{}:
		default:
		}
		// Block without acking until the simulated crash cancels our context.
		<-ctx.Done()
		return ctx.Err()
	}))
	run1, err := run1Builder.Build()
	require.NoError(t, err)
	license.InjectTestService(run1.Resources())

	run1Ctx, crash := context.WithCancel(t.Context())
	run1Done := make(chan struct{})
	go func() {
		defer close(run1Done)
		_ = run1.Run(run1Ctx)
	}()

	select {
	case <-received:
	case <-time.After(5 * time.Minute):
		t.Fatal("snapshot rows were never delivered to the run-1 output")
	}
	// Give the input time to reach the ack barrier (and, in the buggy version,
	// to persist the post-snapshot LSN) before we crash.
	time.Sleep(5 * time.Second)
	crash()
	select {
	case <-run1Done:
	case <-time.After(30 * time.Second):
		t.Fatal("run 1 did not stop after the simulated crash")
	}

	// The barrier must have prevented the post-snapshot LSN from being
	// persisted, since the snapshot rows were never acknowledged. Without it a
	// cached LSN would exist here and the snapshot would be skipped on
	// restart, silently losing the un-acked rows.
	var checkpoints int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM rpcn.CdcCheckpointCache").Scan(&checkpoints))
	require.Zero(t, checkpoints, "post-snapshot LSN must not be persisted before snapshot rows are acknowledged")

	// Run 2: restart against the same checkpoint cache. Since run 1 never
	// acked the snapshot, no LSN was cached, so the snapshot re-runs and every
	// row is delivered again.
	t.Log("Launching run 2 (verifying the snapshot re-runs)...")
	var (
		readsMu sync.Mutex
		reads   int
	)
	run2Builder := service.NewStreamBuilder()
	require.NoError(t, run2Builder.AddInputYAML(cfg))
	require.NoError(t, run2Builder.SetLoggerYAML(`level: INFO`))
	require.NoError(t, run2Builder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
		readsMu.Lock()
		defer readsMu.Unlock()
		for _, msg := range mb {
			if op, _ := msg.MetaGet("operation"); op == "read" {
				reads++
			}
		}
		return nil
	}))
	run2, err := run2Builder.Build()
	require.NoError(t, err)
	license.InjectTestService(run2.Resources())
	go func() {
		if err := run2.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		readsMu.Lock()
		defer readsMu.Unlock()
		assert.Equal(c, rowCount, reads, "snapshot should have re-run and re-delivered every row after the crash")
	}, 5*time.Minute, 500*time.Millisecond)
	require.NoError(t, run2.StopWithin(time.Second*30))
}

// TestIntegration_MicrosoftSQLServerCDC_TransactionSplitAcrossBatches verifies
// that acking a batch which ends mid-transaction never persists that
// transaction's own start LSN: all rows of a transaction share a start LSN and
// resume is exclusive (> lsn), so doing so would skip the transaction's
// remaining rows after a crash. The checkpoint may only advance to the last
// fully-published transaction boundary. See CON-504.
func TestIntegration_MicrosoftSQLServerCDC_TransactionSplitAcrossBatches(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.splittx", "CREATE TABLE dbo.splittx (id INT IDENTITY(1,1) PRIMARY KEY, val INT NOT NULL);"))

	// T1: a single-row transaction, establishing a prior transaction boundary.
	// T2: four rows committed in ONE transaction - they all share a start LSN.
	db.MustExec("INSERT INTO dbo.splittx (val) VALUES (101)")
	db.MustExec("BEGIN TRAN; INSERT INTO dbo.splittx (val) VALUES (102); INSERT INTO dbo.splittx (val) VALUES (103); INSERT INTO dbo.splittx (val) VALUES (104); INSERT INTO dbo.splittx (val) VALUES (105); COMMIT")
	db.WaitForCDCChanges(t.Context(), 5, "dbo.splittx")

	// batching.count = 2 splits T2 across batches: [T1r1, T2r1], [T2r2, T2r3], ...
	cfg := fmt.Sprintf(`
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: false
  checkpoint_cache: ""
  include: ["dbo.splittx"]
  batching:
    count: 2
    period: 1h`, connStr)

	// Run 1: ack ONLY the first batch (which ends on T2's first row), block on
	// everything after it, then crash once the ack's checkpoint write lands.
	t.Log("Launching run 1 (ack first batch only, simulated crash)...")
	var firstBatch atomic.Bool
	firstBatch.Store(true)
	run1Builder := service.NewStreamBuilder()
	require.NoError(t, run1Builder.AddInputYAML(cfg))
	require.NoError(t, run1Builder.SetLoggerYAML(`level: INFO`))
	require.NoError(t, run1Builder.AddBatchConsumerFunc(func(ctx context.Context, _ service.MessageBatch) error {
		if firstBatch.CompareAndSwap(true, false) {
			return nil // ack the first batch
		}
		<-ctx.Done()
		return ctx.Err()
	}))
	run1, err := run1Builder.Build()
	require.NoError(t, err)
	license.InjectTestService(run1.Resources())

	run1Ctx, crash := context.WithCancel(t.Context())
	run1Done := make(chan struct{})
	go func() {
		defer close(run1Done)
		_ = run1.Run(run1Ctx)
	}()

	// Wait for the first batch's ack to persist a checkpoint, then crash.
	require.Eventually(t, func() bool {
		var checkpoints int
		if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM rpcn.CdcCheckpointCache").Scan(&checkpoints); err != nil {
			return false
		}
		return checkpoints == 1
	}, 5*time.Minute, 500*time.Millisecond, "the first batch's ack never persisted a checkpoint")
	crash()
	select {
	case <-run1Done:
	case <-time.After(30 * time.Second):
		t.Fatal("run 1 did not stop after the simulated crash")
	}

	// Run 2: restart. The checkpoint must point at the T1/T2 boundary, so all
	// of T2 is redelivered - especially rows 102-105's tail (103, 104, 105),
	// which the pre-fix code skipped by persisting T2's own start LSN.
	t.Log("Launching run 2 (verifying the split transaction replays in full)...")
	var (
		seenMu sync.Mutex
		seen   = map[int]bool{}
	)
	run2Builder := service.NewStreamBuilder()
	require.NoError(t, run2Builder.AddInputYAML(cfg))
	require.NoError(t, run2Builder.SetLoggerYAML(`level: INFO`))
	require.NoError(t, run2Builder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
		seenMu.Lock()
		defer seenMu.Unlock()
		for _, msg := range mb {
			var row struct {
				Val int `json:"val"`
			}
			b, err := msg.AsBytes()
			if err != nil {
				return err
			}
			if err := json.Unmarshal(b, &row); err == nil && row.Val != 0 {
				seen[row.Val] = true
			}
		}
		return nil
	}))
	run2, err := run2Builder.Build()
	require.NoError(t, err)
	license.InjectTestService(run2.Resources())
	go func() {
		if err := run2.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		seenMu.Lock()
		defer seenMu.Unlock()
		for _, val := range []int{102, 103, 104, 105} {
			assert.Truef(c, seen[val], "row val=%d from the split transaction was never redelivered (checkpoint advanced past a partially-delivered transaction)", val)
		}
	}, 5*time.Minute, 500*time.Millisecond)
	require.NoError(t, run2.StopWithin(time.Second*30))
}

func TestIntegration_MicrosoftSQLServerCDC_ResumesFromCheckpoint(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	// Create table
	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.foo", "CREATE TABLE test.foo (id INT IDENTITY(1,1) PRIMARY KEY);"))

	cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: false
  include: ["test.foo"]
  checkpoint_cache_table_name: dbo.checkpoint_cache`

	streamBuilder := service.NewStreamBuilder()
	require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))

	var (
		outBatches   []string
		outBatchesMu sync.Mutex
	)

	rowsPerPhase := 100
	t.Log("Launching component to stream initial data...")
	{
		require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
			msgBytes, err := mb[0].AsBytes()
			require.NoError(t, err)
			outBatchesMu.Lock()
			outBatches = append(outBatches, string(msgBytes))
			outBatchesMu.Unlock()
			return nil
		}))

		stream, err := streamBuilder.Build()
		require.NoError(t, err)
		license.InjectTestService(stream.Resources())

		// --- insert initial rows and wait for CDC to process them
		for range rowsPerPhase {
			db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
		}
		db.WaitForCDCChanges(t.Context(), rowsPerPhase, "test.foo")

		go func() {
			if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()

		assert.Eventually(t, func() bool {
			outBatchesMu.Lock()
			defer outBatchesMu.Unlock()
			return len(outBatches) == rowsPerPhase
		}, time.Minute*5, time.Millisecond*100)
		require.NoError(t, stream.StopWithin(time.Second*10))
	}

	t.Log("Relaunching component to resume from checkpoint...")
	{
		// --- now stopped, insert more rows and wait for CDC
		for range rowsPerPhase {
			db.MustExec("INSERT INTO test.foo DEFAULT VALUES")
		}
		db.WaitForCDCChanges(t.Context(), rowsPerPhase*2, "test.foo")

		streamResume, err := streamBuilder.Build()
		require.NoError(t, err)
		license.InjectTestService(streamResume.Resources())
		go func() {
			if err := streamResume.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()

		totalWant := rowsPerPhase * 2
		assert.Eventually(t, func() bool {
			outBatchesMu.Lock()
			defer outBatchesMu.Unlock()
			return len(outBatches) == totalWant
		}, time.Minute*5, time.Millisecond*100)

		require.Contains(t, outBatches[len(outBatches)-1], fmt.Sprintf("%d", totalWant))
		require.NoError(t, streamResume.StopWithin(time.Second*10))
	}
}

// A first start without a snapshot must read every change table from its own
// start_lsn. The tables are streamed in schema and name order, so "test.early"
// (enabled second, with the higher capture instance start LSN) comes first and
// must not bound "test.late_sorted", whose changes were all captured before it.
// A restart then resumes both tables from the checkpoint without replaying.
func TestIntegration_MicrosoftSQLServerCDC_PerTableStartLSN(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)

	const olderRows = 5
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.late_sorted", `CREATE TABLE test.late_sorted (b INT PRIMARY KEY);`))
	for i := 1; i <= olderRows; i++ {
		db.MustExec("INSERT INTO test.late_sorted (b) VALUES (?)", i)
	}
	db.WaitForCDCChanges(t.Context(), olderRows, "test.late_sorted")

	// Enabled after the rows above were captured, so its capture instance
	// starts at a higher LSN than all of them.
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.early", `CREATE TABLE test.early (a INT PRIMARY KEY);`))
	db.MustExec("INSERT INTO test.early (a) VALUES (1)")
	db.WaitForCDCChanges(t.Context(), 1, "test.early")

	cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: false
  include: ["test.early", "test.late_sorted"]
  checkpoint_cache_table_name: dbo.checkpoint_cache`

	var (
		out   []string
		outMu sync.Mutex
	)
	runUntil := func(want int) {
		t.Helper()
		streamBuilder := service.NewStreamBuilder()
		require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))
		require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
			outMu.Lock()
			defer outMu.Unlock()
			for _, msg := range mb {
				msgBytes, err := msg.AsBytes()
				if err != nil {
					return err
				}
				out = append(out, string(msgBytes))
			}
			return nil
		}))

		stream, err := streamBuilder.Build()
		require.NoError(t, err)
		license.InjectTestService(stream.Resources())

		streamErr := make(chan error, 1)
		go func() {
			streamErr <- stream.Run(t.Context())
		}()

		assert.Eventually(t, func() bool {
			outMu.Lock()
			defer outMu.Unlock()
			return len(out) >= want
		}, time.Minute*5, time.Millisecond*100)

		require.NoError(t, stream.StopWithin(time.Second*10))
		if err := <-streamErr; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("stream.Run: %v", err)
		}
	}

	t.Log("First start: every table is read from its own start_lsn")
	runUntil(olderRows + 1)
	outMu.Lock()
	require.Equal(t, []string{`{"b":1}`, `{"b":2}`, `{"b":3}`, `{"b":4}`, `{"b":5}`, `{"a":1}`}, out)
	outMu.Unlock()

	t.Log("Restart: both tables resume from the checkpoint without replaying")
	db.MustExec("INSERT INTO test.late_sorted (b) VALUES (?)", olderRows+1)
	db.MustExec("INSERT INTO test.early (a) VALUES (2)")
	db.WaitForCDCChanges(t.Context(), olderRows+1, "test.late_sorted")
	db.WaitForCDCChanges(t.Context(), 2, "test.early")

	runUntil(olderRows + 3)
	outMu.Lock()
	defer outMu.Unlock()
	require.Equal(t, []string{`{"b":1}`, `{"b":2}`, `{"b":3}`, `{"b":4}`, `{"b":5}`, `{"a":1}`, `{"b":6}`, `{"a":2}`}, out)
}

func TestIntegration_MicrosoftSQLServerCDC_OrderingOfIterator(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	// Create table
	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.foo", `CREATE TABLE dbo.foo (a INT PRIMARY KEY);`))
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "boo.bar", `CREATE TABLE boo.bar (b INT PRIMARY KEY);`))

	// Data across change tables will have the same LSN but unique
	// command IDs (and in rare cases sequence values that are harder to test)
	_, err := db.Exec(`
	BEGIN TRANSACTION
	DECLARE @i INT = 1;
	WHILE @i <= 10
	BEGIN
		INSERT INTO dbo.foo (a) VALUES (@i);
		INSERT INTO boo.bar (b) VALUES (@i);
		SET @i += 1;
	END
	COMMIT TRANSACTION`)
	require.NoError(t, err)

	cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: false
  include: ["dbo.foo", "boo.bar"]`

	streamBuilder := service.NewStreamBuilder()
	require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))

	var outBatches []string
	var outBatchesMu sync.Mutex
	require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
		msgBytes, err := mb[0].AsBytes()
		require.NoError(t, err)
		outBatchesMu.Lock()
		outBatches = append(outBatches, string(msgBytes))
		outBatchesMu.Unlock()
		return nil
	}))

	stream, err := streamBuilder.Build()
	require.NoError(t, err)
	license.InjectTestService(stream.Resources())

	// Run the stream in a cleanup-synchronised goroutine so a t.Error from a
	// late Run error can't fire after the test function has returned.
	streamErr := make(chan error, 1)
	go func() {
		streamErr <- stream.Run(t.Context())
	}()
	t.Cleanup(func() {
		_ = stream.StopWithin(time.Second * 10)
		if err := <-streamErr; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("stream.Run: %v", err)
		}
	})

	assert.Eventually(t, func() bool {
		outBatchesMu.Lock()
		defer outBatchesMu.Unlock()
		return len(outBatches) == 20
	}, time.Minute*5, time.Millisecond*100)

	var want []string
	for i := 1; i <= 10; i++ {
		want = append(want, fmt.Sprintf(`{"a":%d}`, i))
		want = append(want, fmt.Sprintf(`{"b":%d}`, i))
	}
	require.Equal(t, want, outBatches, "Order of output does not match expected")
}

func TestIntegration_MicrosoftSQLServerCDC_SnapshotAndStreaming_AllTypes(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	q := `
	CREATE TABLE dbo.all_data_types (
		-- Numeric Data Types
		tinyint_col       TINYINT        PRIMARY KEY,   -- 0 to 255
		smallint_col      SMALLINT,                     -- -32,768 to 32,767
		int_col           INT,                          -- -2,147,483,648 to 2,147,483,647
		bigint_col        BIGINT,                       -- -9e18 to 9e18
		decimal_col       DECIMAL(38, 10),              -- arbitrary precision
		numeric_col       NUMERIC(20, 5),               -- alias of DECIMAL
		float_col         FLOAT(53),                    -- double precision
		real_col          REAL,                         -- single precision

		-- Date and Time Data Types
		date_col          DATE,
		datetime_col      DATETIME,                     -- 1753-01-01 through 9999-12-31
		datetime2_col     DATETIME2(7),                 -- 0001-01-01 through 9999-12-31
		smalldatetime_col SMALLDATETIME,                -- 1900-01-01 through 2079-06-06
		time_col          TIME(7),
		datetimeoffset_col DATETIMEOFFSET(7),           -- includes time zone offset

		-- Character Data Types
		char_col          CHAR(10),
		varchar_col       VARCHAR(255),
		nchar_col         NCHAR(10),                    -- Unicode fixed-length
		nvarchar_col      NVARCHAR(255),                -- Unicode variable-length

		-- Binary Data Types
		binary_col        BINARY(16),
		varbinary_col     VARBINARY(255),

		-- Large Object Data Types
		varcharmax_col    VARCHAR(MAX),
		nvarcharmax_col   NVARCHAR(MAX),
		varbinarymax_col  VARBINARY(MAX),

		-- Other Data Types
		bit_col           BIT,                          -- Boolean-like (0,1,NULL)
		xml_col           XML,
		json_col          NVARCHAR(MAX)                -- SQL Server has no native JSON, stored as NVARCHAR
	);`
	err := db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.all_data_types", q)
	require.NoError(t, err)

	// disable CDC before we insert snapshot data
	db.MustDisableCDC(t.Context(), "dbo.all_data_types")

	query := `
	INSERT INTO dbo.all_data_types (
		tinyint_col, smallint_col, int_col, bigint_col,
		decimal_col, numeric_col, float_col, real_col,
		date_col, datetime_col, datetime2_col, smalldatetime_col,
		time_col, datetimeoffset_col, char_col, varchar_col,
		nchar_col, nvarchar_col, binary_col, varbinary_col,
		varcharmax_col, nvarcharmax_col, varbinarymax_col,
		bit_col, xml_col, json_col
	) VALUES (
		?, ?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?, ?, ?, ?);`

	t.Log("Inserting snapshot data...")
	{
		// insert min
		db.MustExecContext(t.Context(), query,
			0,                    // tinyint min
			-32768,               // smallint min
			-2147483648,          // int min
			-9223372036854775808, // bigint min
			"-9999999999999999999999999999.9999999999", // decimal min as string
			"-999999999999999.99999",                   // numeric min as string
			-1.79e+308,                                 // float min
			-3.40e+38,                                  // real min
			"0001-01-01",                               // date min
			"1753-01-01 00:00:00.000",                  // datetime min
			"0001-01-01 00:00:00.0000000",              // datetime2 min
			"1900-01-01 00:00:00",                      // smalldatetime min
			"00:00:00.0000000",                         // time min
			"0001-01-01 00:00:00.0000000 -14:00",       // datetimeoffset min
			"AAAAAAAAAA",                               // char(10)
			"",                                         // varchar(255)
			"АААААААААА",                               // nchar(10)
			"",                                         // nvarchar(255)
			[]byte{0x00},                               // binary(1)
			[]byte{0x00},                               // varbinary(1)
			"",                                         // varchar(max)
			"",                                         // nvarchar(max)
			[]byte{0x00},                               // varbinary(max)
			false,                                      // bit
			"<root></root>",                            // xml
			"{}",
		)
	}

	db.MustEnableCDC(t.Context(), "dbo.all_data_types")

	var (
		outBatches   []string
		outBatchesMu sync.Mutex
		stream       *service.Stream
	)
	t.Log("Starting Component...")
	{
		cfg := `
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  snapshot_max_batch_size: 100
  include: ["all_data_types"]`

		streamBuilder := service.NewStreamBuilder()
		require.NoError(t, streamBuilder.AddInputYAML(fmt.Sprintf(cfg, connStr)))

		require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
			msgBytes, err := mb[0].AsBytes()
			require.NoError(t, err)
			outBatchesMu.Lock()
			outBatches = append(outBatches, string(msgBytes))
			outBatchesMu.Unlock()
			return nil
		}))

		stream, err = streamBuilder.Build()
		require.NoError(t, err)
		license.InjectTestService(stream.Resources())

		go func() {
			if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()

		// Wait for snapshot to complete (should have 1 batch with min values)
		assert.Eventually(t, func() bool {
			outBatchesMu.Lock()
			defer outBatchesMu.Unlock()
			return len(outBatches) == 1
		}, time.Second*30, time.Millisecond*100)
	}

	t.Log("Snapshot record(s) received, testing streaming...")
	{
		// insert max
		db.MustExecContext(t.Context(), query,
			255,                 // tinyint max
			32767,               // smallint max
			2147483647,          // int max
			9223372036854775807, // bigint max
			"9999999999999999999999999999.9999999999", // decimal max as string
			"999999999999999.99999",                   // numeric max as string
			1.79e+308,                                 // float max
			3.40e+38,                                  // real max
			"9999-12-31",                              // date max
			"9999-12-31 23:59:59.997",                 // datetime max
			"9999-12-31 23:59:59.9999999",             // datetime2 max
			"2079-06-06 23:59:00",                     // smalldatetime max
			"23:59:59.9999999",                        // time max
			"9999-12-31 23:59:59.9999999 +14:00",      // datetimeoffset max
			"ZZZZZZZZZZ",                              // char(10)
			"Max varchar value",                       // varchar(255)
			"ZZZZZZZZZZ",                              // nchar(10)
			"Max nvarchar value",                      // nvarchar(255)
			make([]byte, 16),                          // binary(16) filled with zeros (max size is fixed)
			make([]byte, 255),                         // varbinary(255) max
			"Max varchar(max)",                        // varchar(max)
			"Max nvarchar(max)",                       // nvarchar(max)
			make([]byte, 255),                         // varbinary(max) (big buffer for testing)
			true,                                      // bit max
			"<root>max</root>",                        // xml
			`{"max": true}`,                           // json
		)

		// verify sum of records
		want := 2
		assert.Eventually(t, func() bool {
			outBatchesMu.Lock()
			defer outBatchesMu.Unlock()
			return len(outBatches) == want
		}, time.Second*30, time.Millisecond*100)
		require.NoError(t, stream.StopWithin(time.Second*10))
		require.Lenf(t, outBatches, want, "Expected %d batches but got %d", want, len(outBatches))

		// assert min
		require.JSONEq(t, `{
		"bigint_col": -9223372036854775808,
		"binary_col": "AAAAAAAAAAAAAAAAAAAAAA==",
		"bit_col": "false",
		"char_col": "AAAAAAAAAA",
		"date_col": "0001-01-01T00:00:00Z",
		"datetime2_col": "0001-01-01T00:00:00Z",
		"datetime_col": "1753-01-01T00:00:00Z",
		"datetimeoffset_col": "0001-01-01T00:00:00-14:00",
		"decimal_col": "-9999999999999999999999999999.9999999999",
		"float_col": -1.79e+308,
		"int_col": -2147483648,
		"json_col": "{}",
		"nchar_col": "АААААААААА",
		"numeric_col": "-999999999999999.99999",
		"nvarchar_col": "",
		"nvarcharmax_col": "",
		"real_col": "-3.3999999521443642e+38",
		"smalldatetime_col": "1900-01-01T00:00:00Z",
		"smallint_col": -32768,
		"time_col": "0001-01-01T00:00:00Z",
		"tinyint_col": 0,
		"varbinary_col": "AA==",
		"varbinarymax_col": "AA==",
		"varchar_col": "",
		"varcharmax_col": "",
		"xml_col": "\u003croot/\u003e"
		}`, outBatches[0], "Failed to assert min result")

		// assert max
		require.JSONEq(t, `{
		"bigint_col": 9223372036854775807,
		"binary_col": "AAAAAAAAAAAAAAAAAAAAAA==",
		"bit_col": true,
		"char_col": "ZZZZZZZZZZ",
		"date_col": "9999-12-31T00:00:00Z",
		"datetime2_col": "9999-12-31T23:59:59.9999999Z",
		"datetime_col": "9999-12-31T23:59:59.997Z",
		"datetimeoffset_col": "9999-12-31T23:59:59.9999999+14:00",
		"decimal_col": "9999999999999999999999999999.9999999999",
		"float_col": 1.79e+308,
		"int_col": 2147483647,
		"json_col": "{\"max\": true}",
		"nchar_col": "ZZZZZZZZZZ",
		"numeric_col": "999999999999999.99999",
		"nvarchar_col": "Max nvarchar value",
		"nvarcharmax_col": "Max nvarchar(max)",
		"real_col": 3.3999999521443642e+38,
		"smalldatetime_col": "2079-06-06T23:59:00Z",
		"smallint_col": 32767,
		"time_col": "0001-01-01T23:59:59.9999999Z",
		"tinyint_col": 255,
		"varbinary_col": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"varbinarymax_col": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"varchar_col": "Max varchar value",
		"varcharmax_col": "Max varchar(max)",
		"xml_col": "\u003croot\u003emax\u003c/root\u003e"
		}`, outBatches[1], "Failed to assert max result")
	}
}

// TestIntegration_MicrosoftSQLServerCDC_MessageMetadata checks the `schema` metadata on
// every message, and the `lsn`, `seqval` and `command_id` metadata on change messages
// and their absence on snapshot messages. One transaction updates two rows, so four
// change rows share one commit LSN.
func TestIntegration_MicrosoftSQLServerCDC_MessageMetadata(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := mssqlservertest.SetupTestWithMicrosoftSQLServerVersion(t)
	require.NoError(t, db.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.schema_meta_test", `
		CREATE TABLE dbo.schema_meta_test (
			id      INT          PRIMARY KEY,
			label   NVARCHAR(50) NOT NULL,
			active  BIT          NOT NULL,
			score   FLOAT        NOT NULL,
			created DATETIME2    NOT NULL
		);`))

	// Disable CDC so the seed rows become snapshot rows, then re-enable CDC.
	db.MustDisableCDC(t.Context(), "dbo.schema_meta_test")
	db.MustExecContext(t.Context(), `INSERT INTO dbo.schema_meta_test VALUES
		(1, N'snapshot', 1, 3.14, SYSDATETIME()),
		(2, N'snapshot', 0, 2.71, SYSDATETIME())`)
	db.MustEnableCDC(t.Context(), "dbo.schema_meta_test")

	type msgMeta struct {
		schema    any
		op        string
		lsn       string
		seqval    string
		commandID string
		hasLSN    bool
		hasSeqval bool
		hasCmdID  bool
	}
	var received []msgMeta
	var receivedMu sync.Mutex

	cfg := fmt.Sprintf(`
microsoft_sql_server_cdc:
  connection_string: %s
  stream_snapshot: true
  include: ["schema_meta_test"]`, connStr)

	streamBuilder := service.NewStreamBuilder()
	require.NoError(t, streamBuilder.AddInputYAML(cfg))
	require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
		for _, msg := range mb {
			var m msgMeta
			m.schema, _ = msg.MetaGetMut("schema")
			m.op, _ = msg.MetaGet("operation")
			m.lsn, m.hasLSN = msg.MetaGet("lsn")
			m.seqval, m.hasSeqval = msg.MetaGet("seqval")
			m.commandID, m.hasCmdID = msg.MetaGet("command_id")
			receivedMu.Lock()
			received = append(received, m)
			receivedMu.Unlock()
		}
		return nil
	}))

	stream, err := streamBuilder.Build()
	require.NoError(t, err)
	license.InjectTestService(stream.Resources())

	go func() {
		if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	countOp := func(op string) int {
		receivedMu.Lock()
		defer receivedMu.Unlock()
		n := 0
		for _, m := range received {
			if m.op == op {
				n++
			}
		}
		return n
	}

	// Wait for both snapshot rows.
	assert.Eventually(t, func() bool { return countOp("read") == 2 }, time.Second*30, time.Millisecond*100)

	// One transaction, two updates: four change rows with one commit LSN.
	db.MustExecContext(t.Context(), `
		BEGIN TRANSACTION;
		UPDATE dbo.schema_meta_test SET label = N'cdc' WHERE id = 1;
		UPDATE dbo.schema_meta_test SET label = N'cdc' WHERE id = 2;
		COMMIT TRANSACTION;`)
	assert.Eventually(t, func() bool { return countOp("update_after") == 2 }, time.Second*30, time.Millisecond*100)

	require.NoError(t, stream.StopWithin(time.Second*10))

	receivedMu.Lock()
	defer receivedMu.Unlock()

	require.Len(t, received, 6, "expected 2 snapshot messages and 4 change messages")

	// Expected column name → benthos common type string for dbo.schema_meta_test.
	expectedCols := map[string]string{
		"id":      "INT64",
		"label":   "STRING",
		"active":  "BOOLEAN",
		"score":   "FLOAT64",
		"created": "TIMESTAMP",
	}

	for i, m := range received {
		require.NotNilf(t, m.schema, "message %d (op=%q) is missing schema metadata", i, m.op)

		schemaMap, ok := m.schema.(map[string]any)
		require.Truef(t, ok, "message %d schema is not map[string]any, got %T", i, m.schema)

		assert.Equalf(t, "OBJECT", schemaMap["type"], "message %d schema type", i)
		assert.Equalf(t, "schema_meta_test", schemaMap["name"], "message %d schema name", i)

		children, ok := schemaMap["children"].([]any)
		require.Truef(t, ok, "message %d schema children is not []any", i)
		assert.Lenf(t, children, len(expectedCols), "message %d schema children count", i)

		for _, child := range children {
			childMap, ok := child.(map[string]any)
			require.Truef(t, ok, "message %d child schema is not map[string]any", i)

			name, _ := childMap["name"].(string)
			typ, _ := childMap["type"].(string)
			optional, _ := childMap["optional"].(bool)

			expectedType, exists := expectedCols[name]
			assert.Truef(t, exists, "message %d: unexpected column %q in schema", i, name)
			assert.Equalf(t, expectedType, typ, "message %d column %q type mismatch", i, name)
			assert.Truef(t, optional, "message %d column %q should be optional", i, name)
		}
	}

	var changes []msgMeta
	for _, m := range received {
		if m.op == "read" {
			assert.False(t, m.hasLSN, "snapshot message must not carry lsn")
			assert.False(t, m.hasSeqval, "snapshot message must not carry seqval")
			assert.False(t, m.hasCmdID, "snapshot message must not carry command_id")
			continue
		}
		changes = append(changes, m)
	}
	require.Len(t, changes, 4)

	for i, m := range changes {
		require.True(t, m.hasLSN && m.hasSeqval && m.hasCmdID, "change %d is missing ordering metadata", i)
		assert.Equal(t, changes[0].lsn, m.lsn, "all rows of one transaction share the commit lsn")
	}
	// Each UPDATE is one command that produces an update_before and an update_after row.
	// Both rows share (__$start_lsn, __$seqval, __$command_id).
	for i := 0; i < 4; i += 2 {
		assert.Equal(t, "update_before", changes[i].op)
		assert.Equal(t, "update_after", changes[i+1].op)
		assert.Equal(t, changes[i].commandID, changes[i+1].commandID, "both rows of one update share a command_id")
		assert.Equal(t, changes[i].seqval, changes[i+1].seqval, "both rows of one update share a seqval")
	}
	assert.NotEqual(t, changes[0].commandID, changes[2].commandID, "two statements give two distinct command_id values")
}

// Test_ManualTesting_AddTestDataWithUniqueLSN adds data to an existing table and ensures each change has its own LSN
func Test_ManualTesting_AddTestDataWithUniqueLSN(t *testing.T) {
	t.Skip("This test requires a remote database to run. Aimed to seed initial data in a remote test databases")

	// --- create database as master
	port := "1433"
	connectionString := fmt.Sprintf("sqlserver://sa:YourStrong!Passw0rd@localhost:%s?database=%s&encrypt=disable", port, "master")
	var db *sql.DB
	var err error
	db, err = sql.Open("mssql", connectionString)
	require.NoError(t, err)

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(time.Minute * 5)

	err = db.Ping()
	require.NoError(t, err)

	t.Log("Creating test database...")
	_, err = db.Exec(`
			IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = N'testdb')
			BEGIN
				CREATE DATABASE testdb;
				ALTER DATABASE testdb SET ALLOW_SNAPSHOT_ISOLATION ON;
			END;`)
	require.NoError(t, err)
	db.Close()

	// --- connect to database and enable CDC
	connectionString = fmt.Sprintf("sqlserver://sa:YourStrong!Passw0rd@localhost:%s?database=%s&encrypt=disable", port, "testdb")
	db, err = sql.Open("mssql", connectionString)
	require.NoError(t, err)

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(time.Minute * 5)

	err = db.Ping()
	require.NoError(t, err)

	// enable CDC on database
	t.Log("Enabling CDC on server...")
	_, err = db.Exec("EXEC sys.sp_cdc_enable_db;")
	require.NoError(t, err)

	// --- create tables and enable CDC on them
	t.Log("Creating test tables 'test.users'...")
	testDB := &mssqlservertest.TestDB{DB: db, T: t}
	err = testDB.CreateTableWithCDCEnabledIfNotExists(t.Context(), "test.users", `
		CREATE TABLE test.users (
			id INT IDENTITY(1,1) PRIMARY KEY,
			name NVARCHAR(100) NOT NULL,
			surname NVARCHAR(100) NOT NULL,
			about NVARCHAR(255) NOT NULL,
			email NVARCHAR(255) NOT NULL,
			date_of_birth DATE NULL,
			join_date DATE NULL,
			created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
			is_active BIT NOT NULL DEFAULT 1,
			login_count INT NOT NULL DEFAULT 0,
			balance DECIMAL(10,2) NOT NULL DEFAULT 0.00
		);`)
	require.NoError(t, err)

	t.Log("Creating test tables 'dbo.products'...")
	err = testDB.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.products", `
	CREATE TABLE dbo.products (
		id INT IDENTITY(1,1) PRIMARY KEY,
		name NVARCHAR(100),
		created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
		balance DECIMAL(10,2) NOT NULL DEFAULT 0.00
	);`)
	require.NoError(t, err)

	t.Log("Creating test tables 'dbo.cart'...")
	err = testDB.CreateTableWithCDCEnabledIfNotExists(t.Context(), "dbo.cart", `
		CREATE TABLE dbo.cart (
			id INT IDENTITY(1,1) PRIMARY KEY,
			name NVARCHAR(100) NOT NULL,
			email NVARCHAR(255) NOT NULL,
			date_of_birth DATE NULL,
			created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
			is_active BIT NOT NULL DEFAULT 1,
			login_count INT NOT NULL DEFAULT 0,
			balance DECIMAL(10,2) NOT NULL DEFAULT 0.00
		);`)
	require.NoError(t, err)

	// --- insert test data
	// t.Log("Inserting test data into products table...")
	// _, err = testDB.Exec(`
	// DECLARE @i INT = 1;
	// WHILE @i <= 50000
	// BEGIN
	// 	INSERT INTO products (id, name)
	// 	VALUES (@i, CONCAT('product-', @i));
	// 	SET @i += 1;
	// END`)
	// require.NoError(t, err)

	// t.Log("Inserting test data into users table...")
	// _, err = testDB.Exec(`
	// DECLARE @i INT = 1;
	// WHILE @i <= 50000
	// BEGIN
	// 	INSERT INTO users (id, name)
	// 	VALUES (@i, CONCAT('user-', @i));
	// 	SET @i += 1;
	// END`)
	// require.NoError(t, err)

	// Note: use this rather than above for much larger data sets, though they result in the same LSN
	_, err = db.Exec(`
	WITH Numbers AS (
		SELECT TOP (1000000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
		FROM sys.all_objects a
		CROSS JOIN sys.all_objects b
	)
	INSERT INTO test.users (name, surname, about, email, date_of_birth, join_date, created_at, is_active, login_count, balance)
	SELECT
		CONCAT('user-', n),                                -- name
		CONCAT('surname-', n),                             -- surname
		CONCAT('about-', n),							   -- about
		CONCAT('user', n, '@example.com'),                 -- email
		DATEADD(DAY, -n % 10000, GETDATE()),               -- date_of_birth, spread over ~27 years
		SYSUTCDATETIME(),                                  -- join_date
		SYSUTCDATETIME(),                                  -- created_at
		CASE WHEN n % 2 = 0 THEN 1 ELSE 0 END,             -- is_active alternating 1/0
		n % 100,                                           -- login_count between 0-99
		CAST((n % 1000) + RAND(CHECKSUM(NEWID())) * 100 AS DECIMAL(10,2)) -- balance
	FROM Numbers;
	`)

	require.NoError(t, err)
	_, err = db.Exec(`
	WITH Numbers AS (
		SELECT TOP (1000000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
		FROM sys.all_objects a
		CROSS JOIN sys.all_objects b
	)
	INSERT INTO dbo.products (name, created_at, balance)
		SELECT
		CONCAT('product-', n),                             -- name
		SYSUTCDATETIME(),                                  -- created_at
		CAST((n % 1000) + RAND(CHECKSUM(NEWID())) * 100 AS DECIMAL(10,2)) -- balance
	FROM Numbers;
	`)
	require.NoError(t, err)

	_, err = db.Exec(`
	WITH Numbers AS (
		SELECT TOP (1000000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
		FROM sys.all_objects a
		CROSS JOIN sys.all_objects b
	)
	INSERT INTO dbo.cart (name, email, date_of_birth, created_at, is_active, login_count, balance)
	SELECT
		CONCAT('cart-', n),                                -- name
		CONCAT('cart', n, '@example.com'),                 -- email
		DATEADD(DAY, -n % 10000, GETDATE()),               -- date_of_birth, spread over ~27 years
		SYSUTCDATETIME(),                                  -- created_at
		CASE WHEN n % 2 = 0 THEN 1 ELSE 0 END,             -- is_active alternating 1/0
		n % 100,                                           -- login_count between 0-99
		CAST((n % 1000) + RAND(CHECKSUM(NEWID())) * 100 AS DECIMAL(10,2)) -- balance
	FROM Numbers;
	`)
	require.NoError(t, err)
}
