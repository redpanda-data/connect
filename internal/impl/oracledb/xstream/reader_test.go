// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package xstream

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

type fakePublisher struct {
	events  []*replication.MessageEvent
	windows []replication.SCN
}

func (p *fakePublisher) Publish(_ context.Context, m *replication.MessageEvent) error {
	p.events = append(p.events, m)
	return nil
}

func (p *fakePublisher) CheckpointWindow(_ context.Context, scn replication.SCN) error {
	p.windows = append(p.windows, scn)
	return nil
}

func (*fakePublisher) Close() {}

type fakeSession struct {
	batches     [][]*lcr
	fetched     []replication.SCN
	afterBatch  func(n int)
	attachErrs  []error
	attachedAt  replication.SCN
	watermarks  []replication.SCN
	closed      bool
	closeDetach bool
}

func (s *fakeSession) Attach(_ string, start replication.SCN) error {
	if len(s.attachErrs) > 0 {
		err := s.attachErrs[0]
		s.attachErrs = s.attachErrs[1:]
		return err
	}
	s.attachedAt = start
	return nil
}

func (s *fakeSession) ReceiveBatch(handle func(*lcr) error) (replication.SCN, error) {
	if len(s.batches) == 0 {
		return 0, errors.New("no more batches")
	}
	batch, fetched := s.batches[0], s.fetched[0]
	s.batches, s.fetched = s.batches[1:], s.fetched[1:]
	for _, l := range batch {
		if err := handle(l); err != nil {
			return 0, err
		}
	}
	if s.afterBatch != nil {
		s.afterBatch(len(s.batches))
	}
	return fetched, nil
}

func (s *fakeSession) SetProcessedLowWatermark(scn replication.SCN) error {
	s.watermarks = append(s.watermarks, scn)
	return nil
}

func (s *fakeSession) Close(detach bool) {
	s.closed, s.closeDetach = true, detach
}

func newTestReader(pub Publisher, persisted func() replication.SCN, start replication.SCN) *Reader {
	if persisted == nil {
		persisted = func() replication.SCN { return 0 }
	}
	r := NewReader(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, pub,
		&Config{OutboundServerName: "xout"}, persisted, service.MockResources().Logger())
	r.start, r.completed = start, start
	r.zone = time.FixedZone("", 5*3600+30*60)
	return r
}

func row(cmd string, commit replication.SCN, oldValues, newValues map[string]any) *lcr {
	return &lcr{
		Row: true, Command: cmd, Owner: "S", Object: "T", TxID: "1.2.3", Username: "APP",
		SCN: commit - 1, CommitSCN: commit, Old: oldValues, New: newValues,
		SourceTime: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
	}
}

func commit(scn replication.SCN) *lcr {
	return &lcr{
		Row: true, Command: cmdCommit, TxID: "1.2.3", SCN: scn, CommitSCN: scn,
		SourceTime: time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC),
	}
}

func TestReaderHandleCheckpointsAtTransactionBoundaries(t *testing.T) {
	pub := &fakePublisher{}
	r := newTestReader(pub, nil, 100)

	for _, l := range []*lcr{
		// Committed at the start position: already delivered, so skipped.
		row(cmdInsert, 100, nil, map[string]any{"ID": int64(0)}),
		commit(100),
		// First transaction: two rows.
		row(cmdInsert, 110, nil, map[string]any{"ID": int64(1)}),
		row(cmdInsert, 110, nil, map[string]any{"ID": int64(2)}),
		commit(110),
		// A transaction with no rows of a monitored table still moves the checkpoint.
		{Row: true, Command: cmdInsert, Owner: "S", Object: "OTHER", CommitSCN: 115, New: map[string]any{"ID": int64(9)}},
		commit(115),
		// Second transaction: an update and a delete.
		row(cmdUpdate, 120, map[string]any{"ID": int64(1), "V": "a"}, map[string]any{"V": "b"}),
		row(cmdDelete, 120, map[string]any{"ID": int64(2), "V": "x"}, nil),
		commit(120),
	} {
		require.NoError(t, r.handle(t.Context(), l))
	}

	require.Len(t, pub.events, 4)
	assert.Empty(t, r.txn, "a commit publishes the buffered rows")
	assert.Equal(t, replication.SCN(120), r.completed)

	type want struct {
		op      replication.OpType
		scn, cp replication.SCN
		data    map[string]any
	}
	for i, w := range []want{
		// Not the last row of its transaction: resume from the start position.
		{replication.MessageOperationInsert, 110, 100, map[string]any{"ID": int64(1)}},
		// The last row of its transaction: resume after its commit.
		{replication.MessageOperationInsert, 110, 110, map[string]any{"ID": int64(2)}},
		// Resume after the row-less transaction that completed before it.
		{replication.MessageOperationUpdate, 120, 115, map[string]any{"ID": int64(1), "V": "b"}},
		{replication.MessageOperationDelete, 120, 120, map[string]any{"ID": int64(2), "V": "x"}},
	} {
		ev := pub.events[i]
		assert.Equal(t, w.op, ev.Operation, "event %d", i)
		assert.Equal(t, w.scn, ev.SCN, "event %d scn", i)
		assert.Equal(t, w.cp, ev.CheckpointSCN, "event %d checkpoint", i)
		assert.Equal(t, w.data, ev.Data, "event %d", i)
		assert.Equal(t, "S", ev.Schema)
		assert.Equal(t, "T", ev.Table)
		assert.Equal(t, "1.2.3", ev.TransactionID)
		assert.Equal(t, "APP", ev.Username)
		// 10:00 on a host at +05:30 is 04:30 UTC.
		assert.Equal(t, time.Date(2026, 12, 1, 4, 30, 0, 0, time.UTC), ev.Timestamp.UTC())
		assert.Equal(t, time.Date(2026, 12, 1, 4, 30, 5, 0, time.UTC), ev.CommitTimestamp.UTC(), "the time of the COMMIT")
	}
}

func TestReaderHandleIgnoresUnsupportedLCRs(t *testing.T) {
	pub := &fakePublisher{}
	r := newTestReader(pub, nil, 100)
	for _, l := range []*lcr{
		{Row: false, Command: "ALTER TABLE", Owner: "S", Object: "T", CommitSCN: 110},
		row(cmdLOBWrite, 110, nil, map[string]any{"C": "x"}),
		row("START_TX", 110, nil, nil),
		commit(110),
	} {
		require.NoError(t, r.handle(t.Context(), l))
	}
	assert.Empty(t, pub.events)
	assert.Equal(t, replication.SCN(110), r.completed)
}

func TestReaderStream(t *testing.T) {
	prev := openSession
	t.Cleanup(func() { openSession = prev })

	ctx, cancel := context.WithCancel(t.Context())
	var persisted replication.SCN
	sess := &fakeSession{
		batches: [][]*lcr{
			{row(cmdInsert, 110, nil, map[string]any{"ID": int64(1)}), commit(110)},
			{}, // idle: the fetch low watermark still moves
			{},
		},
		fetched:    []replication.SCN{110, 130, 130},
		attachErrs: []error{&ociError{op: "attach", code: 26812, msg: "ORA-26812"}},
	}
	sess.afterBatch = func(remaining int) {
		switch remaining {
		case 2:
			persisted = 110
		case 0:
			cancel()
		}
	}
	opened := 0
	openSession = func(*Config) (session, error) {
		opened++
		return sess, nil
	}

	pub := &fakePublisher{}
	r := newTestReader(pub, func() replication.SCN { return persisted }, 100)
	// Skip the backoff of the retried attach.
	start := time.Now()
	err := r.stream(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.GreaterOrEqual(t, time.Since(start), attachBackoff)

	assert.Equal(t, 2, opened, "the attach is retried on a new session")
	assert.Equal(t, replication.SCN(100), sess.attachedAt)
	require.Len(t, pub.events, 1)
	assert.Equal(t, replication.SCN(110), pub.events[0].CheckpointSCN)
	assert.Equal(t, []replication.SCN{110, 130}, pub.windows, "one marker per advance of the received position")
	assert.Equal(t, []replication.SCN{110}, sess.watermarks, "the watermark follows the durable checkpoint")
	assert.True(t, sess.closed)
	assert.True(t, sess.closeDetach, "between batches the session detaches")
}

func TestReaderStreamShutdownDrainsTheBatch(t *testing.T) {
	prev := openSession
	t.Cleanup(func() { openSession = prev })

	ctx, cancel := context.WithCancel(t.Context())
	sess := &fakeSession{
		batches: [][]*lcr{{
			row(cmdInsert, 110, nil, map[string]any{"ID": int64(1)}),
			row(cmdInsert, 110, nil, map[string]any{"ID": int64(2)}),
			commit(110),
			row(cmdInsert, 120, nil, map[string]any{"ID": int64(3)}),
			commit(120),
		}},
		fetched: []replication.SCN{110},
	}
	openSession = func(*Config) (session, error) { return sess, nil }
	pub := &cancellingPublisher{cancel: cancel}
	r := newTestReader(pub, nil, 100)

	require.ErrorIs(t, r.stream(ctx), context.Canceled)
	assert.Equal(t, 1, pub.calls, "rows after the shutdown are discarded")
	assert.Empty(t, pub.windows, "a drained batch is not checkpointed")
	assert.True(t, sess.closed)
	assert.True(t, sess.closeDetach, "the batch ended, so the session detaches")
}

func TestReaderStreamFailureAbandonsTheBatch(t *testing.T) {
	prev := openSession
	t.Cleanup(func() { openSession = prev })

	sess := &fakeSession{
		batches: [][]*lcr{{row(cmdInsert, 110, nil, map[string]any{"ID": int64(1)}), commit(110)}},
		fetched: []replication.SCN{0},
	}
	openSession = func(*Config) (session, error) { return sess, nil }
	r := newTestReader(&failingPublisher{}, nil, 100)

	require.ErrorContains(t, r.stream(t.Context()), "boom")
	assert.True(t, sess.closed)
	assert.False(t, sess.closeDetach, "a batch that is still open cannot detach")
}

type failingPublisher struct{ fakePublisher }

func (*failingPublisher) Publish(context.Context, *replication.MessageEvent) error {
	return errors.New("boom")
}

type cancellingPublisher struct {
	fakePublisher
	cancel context.CancelFunc
	calls  int
}

func (p *cancellingPublisher) Publish(ctx context.Context, _ *replication.MessageEvent) error {
	p.calls++
	p.cancel()
	return ctx.Err()
}

func TestNumberValue(t *testing.T) {
	for text, want := range map[string]any{
		"42":                   int64(42),
		"-7":                   int64(-7),
		".15":                  json.Number("0.15"),
		"-.5":                  json.Number("-0.5"),
		"12345678901234567890": json.Number("12345678901234567890"),
		"1.50":                 json.Number("1.50"),
	} {
		assert.Equal(t, want, numberValue(text), text)
	}
}

func TestBinaryFloatValue(t *testing.T) {
	assert.Equal(t, 3.3999999e+37, binaryFloatValue(3.4e37))
	assert.Equal(t, 1.5, binaryFloatValue(1.5))
	assert.Equal(t, -0.100000001, binaryFloatValue(-0.1), "9 significant digits, as LogMiner writes it")
	assert.Equal(t, "NaN", binaryFloatValue(float32(math.NaN())))
	assert.Equal(t, 1.79e+100, binaryDoubleValue(1.79e+100))
	assert.Equal(t, "-Inf", binaryDoubleValue(math.Inf(-1)))
}

func TestDecodeUTF16(t *testing.T) {
	assert.Equal(t, "hé😀", decodeUTF16([]byte{0x00, 'h', 0x00, 0xE9, 0xD8, 0x3D, 0xDE, 0x00}, false))
	assert.Equal(t, "hé", decodeUTF16([]byte{'h', 0x00, 0xE9, 0x00}, true))
}

func TestOracleDate(t *testing.T) {
	got, err := oracleDate([]byte{120, 126, 12, 1, 11, 31, 46})
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 12, 1, 10, 30, 45, 0, time.UTC), got)
	_, err = oracleDate([]byte{1, 2})
	require.Error(t, err)
}

func TestParseTarget(t *testing.T) {
	got, err := ParseTarget("oracle://system:p%40ss@db.example.com:1522/FREEPDB1?prefetch_rows=5000")
	require.NoError(t, err)
	assert.Equal(t, Target{Username: "system", Password: "p@ss", ConnectString: "//db.example.com:1522/FREEPDB1"}, got)

	got, err = ParseTarget("oracle://u:p@host/svc")
	require.NoError(t, err)
	assert.Equal(t, "//host:1521/svc", got.ConnectString)

	for _, bad := range []string{"postgres://u:p@host/svc", "oracle://host/svc", "oracle://u:p@host", "oracle://u:p@/svc"} {
		_, err := ParseTarget(bad)
		require.Error(t, err, bad)
		assert.NotContains(t, err.Error(), "u:p", "the error must not echo credentials")
	}
}

func TestConfigValidate(t *testing.T) {
	require.NoError(t, (&Config{OutboundServerName: "rpcn_xout"}).Validate())
	assert.Equal(t, "RPCN_XOUT", (&Config{OutboundServerName: "rpcn_xout"}).ServerName())
	for _, bad := range []string{"", "1abc", "has space", "x'; DROP", "a23456789012345678901234567890b"} {
		require.Error(t, (&Config{OutboundServerName: bad}).Validate(), bad)
	}
}

func TestCreateOutboundSQL(t *testing.T) {
	tables := []replication.UserTable{{Schema: "S", Name: "FOO"}, {Schema: "S2", Name: `it's"odd`}}
	assert.Equal(t, `DECLARE
  tables DBMS_UTILITY.UNCL_ARRAY;
  schemas DBMS_UTILITY.UNCL_ARRAY;
BEGIN
  tables(1) := '"S"."FOO"';
  tables(2) := '"S2"."it''s""odd"';
  tables(3) := NULL;
  schemas(1) := NULL;
  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(
    server_name => 'XOUT',
    source_container_name => 'FREEPDB1',
    table_names => tables,
    schema_names => schemas);
END;`, createOutboundSQL("XOUT", "freepdb1", tables))
	assert.NotContains(t, createOutboundSQL("XOUT", "", tables), "source_container_name")
}
