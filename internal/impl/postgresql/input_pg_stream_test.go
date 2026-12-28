// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package pgstream

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jeffail/shutdown"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/postgresql/pglogicalstream"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestNewPgStreamInputSignalTableName(t *testing.T) {
	env := service.NewEnvironment()
	spec := newPostgresCDCConfig()

	tests := []struct {
		name        string
		conf        string
		errContains string
	}{
		{
			name: "no signal table configured",
			conf: `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
`,
		},
		{
			name: "signal table distinct from tables",
			conf: `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
signal_table_name: rpcn_signal_table
`,
		},
		{
			name: "signal table also listed in tables",
			conf: `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
  - rpcn_signal_table
signal_table_name: rpcn_signal_table
`,
			errContains: `signal_table_name "rpcn_signal_table" must not also appear in tables`,
		},
		{
			name: "signal table matches tables entry under different case-folding",
			conf: `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
  - RPCN_SIGNAL_TABLE
signal_table_name: rpcn_signal_table
`,
			errContains: `signal_table_name "rpcn_signal_table" must not also appear in tables`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pConf, err := spec.ParseYAML(test.conf, env)
			require.NoError(t, err)

			mgr := service.MockResources()
			license.InjectTestService(mgr)

			_, err = newPgStreamInput(pConf, mgr)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestNewPgStreamInputIncSnapshotHeartbeat(t *testing.T) {
	env := service.NewEnvironment()
	spec := newPostgresCDCConfig()

	const base = `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
signal_table_name: dbz_signal
tables:
  - events
`

	const pastHeartbeatCheck = "checkpoint_cache is required"

	tests := []struct {
		name        string
		conf        string
		errContains string
	}{
		{
			name: "both snapshot modes enabled",
			conf: base + `
stream_snapshot: true
heartbeat_interval: 5s
incremental_snapshot:
  enabled: true
`,
			errContains: "mutually exclusive",
		},
		{
			name: "blocking snapshot alone",
			conf: base + `
stream_snapshot: true
`,
		},
		{
			name: "incremental snapshot enabled with no signal table",
			conf: `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
heartbeat_interval: 5s
tables:
  - events
incremental_snapshot:
  enabled: true
`,
			errContains: "signal_table_name is not set",
		},
		{
			name: "incremental snapshot enabled with heartbeats disabled",
			conf: base + `
heartbeat_interval: 0s
incremental_snapshot:
  enabled: true
`,
			errContains: "heartbeat_interval is disabled",
		},
		{
			name: "incremental snapshot enabled with a heartbeat interval",
			conf: base + `
heartbeat_interval: 5s
incremental_snapshot:
  enabled: true
`,
			errContains: pastHeartbeatCheck,
		},
		{
			name: "incremental snapshot enabled at the default heartbeat interval",
			conf: base + `
incremental_snapshot:
  enabled: true
`,
			errContains: pastHeartbeatCheck,
		},
		{
			name: "heartbeats disabled with incremental snapshot disabled",
			conf: base + `
heartbeat_interval: 0s
`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pConf, err := spec.ParseYAML(test.conf, env)
			require.NoError(t, err)

			mgr := service.MockResources()
			license.InjectTestService(mgr)

			_, err = newPgStreamInput(pConf, mgr)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestIncSnapshotHeartbeatIntervalRejectsZero(t *testing.T) {
	// The snapshot cannot advance without commits to compare against.
	pConf, err := newPostgresCDCConfig().ParseYAML(`
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
incremental_snapshot:
  enabled: true
  heartbeat_interval: 0s
`, service.NewEnvironment())
	require.NoError(t, err)

	_, err = parseIncrementalSnapshotCfg(pConf, time.Hour, "dbz_signal", false)
	require.ErrorContains(t, err, "incremental_snapshot.heartbeat_interval must be > 0")
}

// TestResolveBatchingPolicy pins how the batching policy and
// batch_transactions resolve: no policy forces count 1 (one message per batch
// by default), an explicit policy including count: 1 is honoured per message,
// and batch_transactions is rejected alongside any policy. It rests on the
// field defaulting to count 0 and on IsNoop treating count <= 1 as no policy.
func TestResolveBatchingPolicy(t *testing.T) {
	env := service.NewEnvironment()
	spec := newPostgresCDCConfig()

	base := `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
`
	tests := []struct {
		name              string
		batching          string
		batchTransactions bool
		configured        bool
		count             int
		errContains       string
	}{
		{name: "no batching block", configured: false, count: 1},
		{name: "no batching block, batch_transactions", batchTransactions: true, configured: false, count: 1},
		{name: "explicit count 1", batching: "batching:\n  count: 1\n", configured: true, count: 1},
		{name: "count 3", batching: "batching:\n  count: 3\n", configured: true, count: 3},
		// A configured policy is left as written: count stays 0 and the
		// period or byte size alone drives the batcher.
		{name: "period only", batching: "batching:\n  period: 1s\n", configured: true, count: 0},
		{name: "byte size only", batching: "batching:\n  byte_size: 1024\n", configured: true, count: 0},
		{name: "processors only", batching: "batching:\n  processors:\n    - mapping: root = this\n", configured: true, count: 0},
		{name: "count 3 with batch_transactions", batching: "batching:\n  count: 3\n", batchTransactions: true, errContains: "batch_transactions cannot be combined with a batching policy: it bypasses the policy, including its processors"},
		{name: "count 1 with batch_transactions", batching: "batching:\n  count: 1\n", batchTransactions: true, errContains: "batch_transactions cannot be combined with a batching policy: it bypasses the policy, including its processors"},
		{name: "period with batch_transactions", batching: "batching:\n  period: 1s\n", batchTransactions: true, errContains: "batch_transactions cannot be combined with a batching policy: it bypasses the policy, including its processors"},
		// Processors alone make a policy too: the pass-through never touches
		// the batcher, so they would silently never run.
		{name: "processors only with batch_transactions", batching: "batching:\n  processors:\n    - mapping: root = this\n", batchTransactions: true, errContains: "it bypasses the policy, including its processors"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pConf, err := spec.ParseYAML(base+test.batching, env)
			require.NoError(t, err)
			batching, err := pConf.FieldBatchPolicy(fieldBatching)
			require.NoError(t, err)

			policy, configured, err := resolveBatchingPolicy(batching, test.batchTransactions)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.configured, configured)
			require.Equal(t, test.count, policy.Count)
		})
	}
}

// TestBatchTransactionsRejectedWithPolicy checks the combination is refused
// at construction, through the public spec, so a misconfiguration fails the
// config rather than quietly picking one behaviour.
func TestBatchTransactionsRejectedWithPolicy(t *testing.T) {
	pConf, err := newPostgresCDCConfig().ParseYAML(`
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
batch_transactions: true
batching:
  count: 10
`, service.NewEnvironment())
	require.NoError(t, err)
	res := service.MockResources()
	license.InjectTestService(res)
	_, err = newPgStreamInput(pConf, res)
	require.ErrorContains(t, err, "batch_transactions cannot be combined with a batching policy: it bypasses the policy, including its processors")
}

// TestPassesThrough pins which reader batches are handed on whole: snapshot
// pages always (as before this option existed), streaming batches only with
// batch_transactions, and nothing once a batching policy is configured.
func TestPassesThrough(t *testing.T) {
	lsn := "0/10"
	snapshotPage := []pglogicalstream.StreamMessage{{Operation: pglogicalstream.ReadOpType}, {Operation: pglogicalstream.ReadOpType}}
	txn := []pglogicalstream.StreamMessage{{Operation: pglogicalstream.InsertOpType, LSN: &lsn}, {Operation: pglogicalstream.UpdateOpType, LSN: &lsn}}

	tests := []struct {
		name              string
		configured        bool
		batchTransactions bool
		batch             []pglogicalstream.StreamMessage
		want              bool
	}{
		{name: "default, snapshot page", batch: snapshotPage, want: true},
		{name: "default, transaction", batch: txn, want: false},
		{name: "batch_transactions, snapshot page", batchTransactions: true, batch: snapshotPage, want: true},
		{name: "batch_transactions, transaction", batchTransactions: true, batch: txn, want: true},
		{name: "policy configured, snapshot page", configured: true, batch: snapshotPage, want: false},
		{name: "policy configured, transaction", configured: true, batch: txn, want: false},
		{name: "empty batch", batchTransactions: true, batch: nil, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := &pgStreamInput{batchingConfigured: test.configured, batchTransactions: test.batchTransactions}
			require.Equal(t, test.want, p.passesThrough(test.batch))
		})
	}
}

func TestStreamBatchMaxRowsFor(t *testing.T) {
	require.Equal(t, 512, streamBatchMaxRowsFor(1024), "default checkpoint_limit")
	require.Equal(t, 5, streamBatchMaxRowsFor(10))
	require.Equal(t, 1, streamBatchMaxRowsFor(1), "never zero, or the reader could not batch at all")
	require.Equal(t, 1, streamBatchMaxRowsFor(0))
	require.Equal(t, 50000, streamBatchMaxRowsFor(100000), "the reader clamps this to its own default")
}

type failingBatchProcessor struct{}

func (failingBatchProcessor) ProcessBatch(context.Context, service.MessageBatch) ([]service.MessageBatch, error) {
	return nil, errors.New("processor exploded")
}

func (failingBatchProcessor) Close(context.Context) error { return nil }

// registerFailingProcessor registers the test processor once, globally: the
// batcher builds its processors from the resources it is given, which come
// from the global environment, not from the environment the config was parsed
// with.
var registerFailingProcessor = sync.OnceValue(func() error {
	return service.RegisterBatchProcessor("pgstream_test_failing_processor", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.BatchProcessor, error) {
			return failingBatchProcessor{}, nil
		})
})

func newFailingProcessorBatcher(t *testing.T) *service.Batcher {
	t.Helper()
	require.NoError(t, registerFailingProcessor())
	env := service.NewEnvironment()
	pConf, err := newPostgresCDCConfig().ParseYAML(`
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
batching:
  count: 2
  processors:
    - pgstream_test_failing_processor: {}
`, env)
	require.NoError(t, err)
	policy, err := pConf.FieldBatchPolicy(fieldBatching)
	require.NoError(t, err)
	batcher, err := policy.NewBatcher(service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = batcher.Close(context.Background()) })
	return batcher
}

// TestFlushBatcherPublishesRowsWhenProcessorsFail: the batcher gives its rows
// up when batching.processors fail. Dropping them is silent loss, and a
// restart re-reads the same rows and fails the same way for good, so the
// input publishes them unprocessed with the error set instead.
func TestFlushBatcherPublishesRowsWhenProcessorsFail(t *testing.T) {
	batcher := newFailingProcessorBatcher(t)
	p := &pgStreamInput{
		msgChan: make(chan asyncMessage, 1),
		logger:  service.MockResources().Logger(),
		stopSig: shutdown.NewSignaller(),
	}
	cp := newCheckpointTracker(10, &p.checkpointSeq)

	st := &flushState{}
	for _, lsn := range []string{"0/1", "0/2"} {
		msg := service.NewMessage([]byte(`{}`))
		msg.MetaSet("lsn", lsn)
		st.pending.add(msg, &lsn)
		batcher.Add(msg)
	}

	require.True(t, p.flushBatcher(t.Context(), nil, cp, batcher, st), "the stream keeps running")
	require.Equal(t, pendingRows{}, st.pending, "the mirror is cleared with the batcher")
	require.False(t, p.stopSig.IsSoftStopSignalled())

	select {
	case got := <-p.msgChan:
		require.Len(t, got.msg, 2)
		for _, msg := range got.msg {
			require.ErrorContains(t, msg.GetError(), "processor exploded")
		}
		lsn, _ := got.msg[1].MetaGet("lsn")
		require.Equal(t, "0/2", lsn, "the rows keep their position so the ack still advances the slot")
	default:
		require.Fail(t, "the rows were not published")
	}
}

// TestFlushBatcherCleanShutdownIsSilent: a flush that fails only because the
// input is stopping must neither log a restart nor soft-stop again.
func TestFlushBatcherCleanShutdownIsSilent(t *testing.T) {
	batcher := newFailingProcessorBatcher(t)
	p := &pgStreamInput{
		msgChan: make(chan asyncMessage),
		logger:  service.MockResources().Logger(),
		stopSig: shutdown.NewSignaller(),
	}
	cp := newCheckpointTracker(10, &p.checkpointSeq)

	msg := service.NewMessage([]byte(`{}`))
	st := &flushState{pending: pendingRows{msgs: service.MessageBatch{msg}}}
	batcher.Add(msg)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.False(t, p.flushBatcher(ctx, nil, cp, batcher, st))
	require.False(t, p.stopSig.IsSoftStopSignalled(), "shutdown was already in progress")
}

// ackRecorder stands in for the replication stream and records what the
// input acknowledges to Postgres.
type ackRecorder struct {
	mu   sync.Mutex
	lsns []string
}

func (a *ackRecorder) AckLSN(_ context.Context, lsn string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lsns = append(a.lsns, lsn)
	return nil
}

func (a *ackRecorder) acked() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.lsns...)
}

func newTestInput(t *testing.T, chanDepth int) *pgStreamInput {
	t.Helper()
	return &pgStreamInput{
		msgChan: make(chan asyncMessage, chanDepth),
		logger:  service.MockResources().Logger(),
		stopSig: shutdown.NewSignaller(),
	}
}

// streamRow builds a message the way processStream does for a streaming
// row, together with the stamp the reader gave it.
func streamRow(lsn, ackLSN string) (*service.Message, *string) {
	msg := service.NewMessage([]byte(`{}`))
	msg.MetaSet("lsn", lsn)
	return msg, &ackLSN
}

func newCountBatcher(t *testing.T, count int) *service.Batcher {
	t.Helper()
	batcher, err := (service.BatchPolicy{Count: count}).NewBatcher(service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = batcher.Close(context.Background()) })
	return batcher
}

// TestFlushBatchAcksTheStampNotTheRowLSN: the checkpoint payload is the
// reader's stamp for the last row of the batch, which is the commit record
// when that row closed its transaction. Confirming the row's own LSN would
// make Postgres replay the transaction on restart.
func TestFlushBatchAcksTheStampNotTheRowLSN(t *testing.T) {
	p := newTestInput(t, 1)
	cp := newCheckpointTracker(10, &p.checkpointSeq)
	acker := &ackRecorder{}

	msg, stamp := streamRow("0/10", "0/15")
	require.NoError(t, p.flushBatch(t.Context(), acker, cp, service.MessageBatch{msg}, stamp, nil, false))

	got := <-p.msgChan
	require.NoError(t, got.ackFn(t.Context(), nil))
	require.Equal(t, []string{"0/15"}, acker.acked(), "the commit record is confirmed, not the row below it")
}

// TestFlushBatchAcksCanReachTheStreamOutOfOrder: two acknowledgements run at
// the same time. The first resolves 0/10 but is held before it calls AckLSN.
// The second then resolves 0/20 and calls AckLSN first. The input does not
// order these calls, so the stream gets 0/20 and then 0/10, and it must not
// go back. FuzzConfirmedLSN in pglogicalstream depends on this: its ack
// schedule delivers positions to AckLSN in any order.
func TestFlushBatchAcksCanReachTheStreamOutOfOrder(t *testing.T) {
	p := newTestInput(t, 2)
	cp := newCheckpointTracker(10, &p.checkpointSeq)
	acker := newFirstAckHeldBack()

	for _, lsn := range []string{"0/10", "0/20"} {
		msg, stamp := streamRow(lsn, lsn)
		require.NoError(t, p.flushBatch(t.Context(), acker, cp, service.MessageBatch{msg}, stamp, nil, false))
	}
	first, second := <-p.msgChan, <-p.msgChan

	firstDone := make(chan error, 1)
	go func() { firstDone <- first.ackFn(t.Context(), nil) }()
	select {
	case <-acker.held:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the first acknowledgement did not reach AckLSN")
	}
	// If AckLSN calls were ordered, the second call would wait for the held
	// first one, so it runs on its own goroutine with a timeout.
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.ackFn(t.Context(), nil) }()
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(acker.release)
		require.FailNow(t, "the second acknowledgement waited for the held first one")
	}
	close(acker.release)
	select {
	case err := <-firstDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the first acknowledgement did not return")
	}

	require.Equal(t, []string{"0/20", "0/10"}, acker.acked(), "the lower position reaches the stream last")
}

// firstAckHeldBack is an lsnAcker that holds the first AckLSN call before it
// records the position, until the test closes release. It closes held when
// that call arrives. Later calls are recorded at once. It stands for a
// goroutine that resolved its checkpoint and then was descheduled before it
// reached the stream.
type firstAckHeldBack struct {
	ackRecorder
	held    chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func newFirstAckHeldBack() *firstAckHeldBack {
	return &firstAckHeldBack{held: make(chan struct{}), release: make(chan struct{})}
}

func (a *firstAckHeldBack) AckLSN(ctx context.Context, lsn string) error {
	if a.calls.Add(1) == 1 {
		close(a.held)
		select {
		case <-a.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return a.ackRecorder.AckLSN(ctx, lsn)
}

// TestFlushBatcherAcksTheLastRowAddedUnderABatchingPolicy: the reviewer's
// scenario. With a batching policy the batcher holds rows before they are
// tracked, so an output batch can be acked long after the reader has moved
// on by any number of transactions. The ack target travels with the pending
// rows, so nothing has to be looked up when the ack finally arrives: the
// position confirmed is the commit of the last transaction in that batch.
func TestFlushBatcherAcksTheLastRowAddedUnderABatchingPolicy(t *testing.T) {
	const (
		checkpointLimit = 1024
		batchCount      = 10000
	)
	p := newTestInput(t, 4)
	cp := newCheckpointTracker(checkpointLimit, &p.checkpointSeq)
	acker := &ackRecorder{}
	batcher := newCountBatcher(t, batchCount)

	// One-row transactions: row at i*10, commit at i*10+5. Each is stamped
	// with its commit, as the reader does at a commit-triggered flush.
	next := pglogicalstream.LSN(10)
	st := &flushState{}
	add := func() (flushed bool) {
		rowLSN, commitLSN := next, next+5
		next += 10
		msg, stamp := streamRow(rowLSN.String(), commitLSN.String())
		st.pending.add(msg, stamp)
		if !batcher.Add(msg) {
			return false
		}
		require.True(t, p.flushBatcher(t.Context(), acker, cp, batcher, st))
		return true
	}

	// Fill and flush output batch X. Its ack is now outstanding downstream.
	var flushes int
	for range batchCount {
		if add() {
			flushes++
		}
	}
	require.Equal(t, 1, flushes, "the batcher flushed once at count")
	commitX := (next - 10 + 5).String()

	// Before X is acked, the reader keeps going and the batcher keeps
	// swallowing rows. None of them is tracked, so checkpoint_limit does not
	// slow the reader down; far more than checkpoint_limit transactions pass.
	for range batchCount - 1 {
		require.False(t, add(), "the batcher is still filling")
	}

	// X is acked. The position confirmed is the commit of X's last
	// transaction, however many transactions have gone by since.
	got := <-p.msgChan
	require.Len(t, got.msg, batchCount)
	require.NoError(t, got.ackFn(t.Context(), nil))
	require.Equal(t, []string{commitX}, acker.acked())
}

// TestFlushBatcherAcksSnapshotBatchesAsSnapshot: snapshot rows carry no
// position, so a batch of them is tracked under nil and never confirmed to
// Postgres; it only counts towards the snapshot ack barrier.
func TestFlushBatcherAcksSnapshotBatchesAsSnapshot(t *testing.T) {
	p := newTestInput(t, 1)
	cp := newCheckpointTracker(10, &p.checkpointSeq)
	acker := &ackRecorder{}
	batcher := newCountBatcher(t, 2)

	st := &flushState{}
	for range 2 {
		msg := service.NewMessage([]byte(`{}`))
		st.pending.add(msg, nil)
		batcher.Add(msg)
	}
	require.True(t, p.flushBatcher(t.Context(), acker, cp, batcher, st))

	got := <-p.msgChan
	require.NoError(t, got.ackFn(t.Context(), nil))
	require.Empty(t, acker.acked(), "nothing is confirmed for a snapshot batch")
	p.snapshotAckWG.Wait()
}

type dropAllProcessor struct{}

func (dropAllProcessor) ProcessBatch(context.Context, service.MessageBatch) ([]service.MessageBatch, error) {
	return nil, nil
}

func (dropAllProcessor) Close(context.Context) error { return nil }

var registerDropAllProcessor = sync.OnceValue(func() error {
	return service.RegisterBatchProcessor("pgstream_test_drop_all_processor", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.BatchProcessor, error) {
			return dropAllProcessor{}, nil
		})
})

// TestFlushBatcherAcksAFullyFilteredBatch: when batching.processors drop
// every row of a flush nothing reaches the pipeline, so nothing downstream
// would ever acknowledge the position those rows reached. The input
// checkpoints it itself, behind any earlier batch still in flight, so a
// stretch of filtered-only rows cannot stall the slot.
func TestFlushBatcherAcksAFullyFilteredBatch(t *testing.T) {
	require.NoError(t, registerDropAllProcessor())
	pConf, err := newPostgresCDCConfig().ParseYAML(`
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
batching:
  count: 1
  processors:
    - pgstream_test_drop_all_processor: {}
`, service.NewEnvironment())
	require.NoError(t, err)
	policy, err := pConf.FieldBatchPolicy(fieldBatching)
	require.NoError(t, err)
	batcher, err := policy.NewBatcher(service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = batcher.Close(context.Background()) })

	p := newTestInput(t, 4)
	cp := newCheckpointTracker(10, &p.checkpointSeq)
	acker := &ackRecorder{}
	st := &flushState{blockingSnapshotComplete: true}

	// An earlier batch is still in flight downstream: the filtered position
	// must queue behind it rather than overtake it.
	earlier, earlierStamp := streamRow("0/10", "0/15")
	require.NoError(t, p.flushBatch(t.Context(), acker, cp, service.MessageBatch{earlier}, earlierStamp, nil, true))
	inFlight := <-p.msgChan

	filtered, filteredStamp := streamRow("0/20", "0/25")
	st.pending.add(filtered, filteredStamp)
	require.True(t, batcher.Add(filtered))
	require.True(t, p.flushBatcher(t.Context(), acker, cp, batcher, st))
	require.Empty(t, acker.acked(), "the filtered position waits behind the unacknowledged earlier batch")
	select {
	case got := <-p.msgChan:
		require.Fail(t, "a fully filtered batch must not reach the pipeline", "got %d message(s)", len(got.msg))
	default:
	}

	require.NoError(t, inFlight.ackFn(t.Context(), nil))
	require.Equal(t, []string{"0/25"}, acker.acked(), "acknowledging the earlier batch confirms through the filtered position")
}

func TestSelfManagePublicationField(t *testing.T) {
	base := `
dsn: postgres://user:pass@localhost:5432/db
slot_name: my_slot
schema: dbo
tables:
  - events
`
	env := service.NewEnvironment()

	pConf, err := newPostgresCDCConfig().ParseYAML(base, env)
	require.NoError(t, err)
	managed, err := pConf.FieldBool(fieldSelfManagePublication)
	require.NoError(t, err)
	require.True(t, managed, "the connector keeps managing the publication unless told otherwise")

	pConf, err = newPostgresCDCConfig().ParseYAML(base+"self_manage_publication: false\n", env)
	require.NoError(t, err)
	managed, err = pConf.FieldBool(fieldSelfManagePublication)
	require.NoError(t, err)
	require.False(t, managed)

	mgr := service.MockResources()
	license.InjectTestService(mgr)
	in, err := newPgStreamInputUnwrapped(pConf, mgr)
	require.NoError(t, err)
	require.True(t, in.streamConfig.ExternallyManagedPublication, "self_manage_publication: false must reach the stream")

	pConf, err = newPostgresCDCConfig().ParseYAML(base, env)
	require.NoError(t, err)
	in, err = newPgStreamInputUnwrapped(pConf, mgr)
	require.NoError(t, err)
	require.False(t, in.streamConfig.ExternallyManagedPublication)

	_, err = newPgStreamInput(pConf, mgr)
	require.NoError(t, err)
}

func TestMapInfiniteTimes(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		name string
		mode string
		row  any
		want any
	}{
		{
			name: "null",
			mode: "as_null",
			row: map[string]any{
				"id":       1,
				"valid_to": pglogicalstream.PositiveInfinity,
				"valid_on": pglogicalstream.NegativeInfinity,
			},
			want: map[string]any{
				"id":       1,
				"valid_to": nil,
				"valid_on": nil,
			},
		},
		{
			name: "string",
			mode: "as_string",
			row: map[string]any{
				"valid_to": pglogicalstream.PositiveInfinity,
				"valid_on": pglogicalstream.NegativeInfinity,
			},
			want: map[string]any{
				"valid_to": "infinity",
				"valid_on": "-infinity",
			},
		},
		{
			name: "sentinel",
			mode: "as_sentinel",
			row: map[string]any{
				"valid_to": pglogicalstream.PositiveInfinity,
				"valid_on": pglogicalstream.NegativeInfinity,
			},
			want: map[string]any{
				"valid_to": time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
				"valid_on": time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
			},
		},
		{
			name: "finite values and strings are kept",
			mode: "as_sentinel",
			row: map[string]any{
				"valid_to": ts,
				"note":     "infinity",
			},
			want: map[string]any{
				"valid_to": ts,
				"note":     "infinity",
			},
		},
		{
			name: "nil row is kept",
			mode: "as_null",
			row:  nil,
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			to, err := infiniteTimeMapper(tt.mode)
			require.NoError(t, err)
			require.Equal(t, tt.want, mapInfiniteTimes(tt.row, to))
		})
	}

	t.Run("the input row is not changed", func(t *testing.T) {
		to, err := infiniteTimeMapper("as_string")
		require.NoError(t, err)
		row := map[string]any{"valid_to": pglogicalstream.PositiveInfinity}
		mapInfiniteTimes(row, to)
		require.Equal(t, map[string]any{"valid_to": pglogicalstream.PositiveInfinity}, row)
	})

	t.Run("sentinels marshal to JSON", func(t *testing.T) {
		to, err := infiniteTimeMapper("as_sentinel")
		require.NoError(t, err)
		b, err := json.Marshal(mapInfiniteTimes(map[string]any{
			"valid_to": pglogicalstream.PositiveInfinity,
			"valid_on": pglogicalstream.NegativeInfinity,
		}, to))
		require.NoError(t, err)
		require.JSONEq(t, `{"valid_to":"9999-12-31T23:59:59.999999Z","valid_on":"0001-01-01T00:00:00Z"}`, string(b))
	})
}
