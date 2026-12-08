// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

type noopPublisher struct{}

func (noopPublisher) Publish(context.Context, MessageEvent) error { return nil }

func (noopPublisher) CheckpointWindow(context.Context, LSN) error { return nil }

func TestChangeTableQuery(t *testing.T) {
	tbl := UserDefinedTable{Schema: "dbo", Name: "foo", startLSN: LSN{0x01}}
	to := LSN{0x05}

	t.Run("no position read yet starts at the table's own start_lsn", func(t *testing.T) {
		q, args := changeTableQuery(tbl, nil, to)
		require.Equal(t, "SELECT * FROM cdc.dbo_foo_CT WITH (NOLOCK) WHERE [__$start_lsn] >= ? AND (? IS NULL OR [__$start_lsn] <= ?) ORDER BY [__$start_lsn] ASC, [__$command_id] ASC, [__$operation] ASC", q)
		require.Equal(t, []any{tbl.startLSN, to, to}, args)
	})

	t.Run("position read is an exclusive lower bound", func(t *testing.T) {
		from := LSN{0x03}
		q, args := changeTableQuery(tbl, from, to)
		require.Equal(t, "SELECT * FROM cdc.dbo_foo_CT WITH (NOLOCK) WHERE [__$start_lsn] > ? AND (? IS NULL OR [__$start_lsn] <= ?) ORDER BY [__$start_lsn] ASC, [__$command_id] ASC, [__$operation] ASC", q)
		require.Equal(t, []any{from, to, to}, args)
	})
}

type recordingPublisher struct {
	published   []MessageEvent
	checkpoints []LSN
}

func (p *recordingPublisher) Publish(_ context.Context, m MessageEvent) error {
	p.published = append(p.published, m)
	return nil
}

func (p *recordingPublisher) CheckpointWindow(_ context.Context, lsn LSN) error {
	p.checkpoints = append(p.checkpoints, lsn)
	return nil
}

func changeRows(lsns ...LSN) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"__$start_lsn", "__$seqval", "__$operation", "__$command_id"})
	for _, lsn := range lsns {
		rows.AddRow([]byte(lsn), []byte{0x00}, int64(MessageOperationInsert), int64(1))
	}
	return rows
}

// With no recorded position every change table must be read from its own
// start_lsn, even when an earlier table in the same window returned rows: no
// table's lower bound may come from another table. Once a window is drained,
// every table resumes after the last LSN read.
func TestReadChangeTablesFirstStartHasNoSharedLowerBound(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	var (
		lateStart  = LSN{0x05}
		earlyStart = LSN{0x01}
		maxLSN     = LSN{0x09}
		rowLSN     = LSN{0x06}
	)
	// Sorted first, but enabled for CDC after enabled_early.
	late := UserDefinedTable{Schema: "dbo", Name: "enabled_late", startLSN: lateStart}
	early := UserDefinedTable{Schema: "dbo", Name: "enabled_early", startLSN: earlyStart}
	tables := []UserDefinedTable{late, early}

	firstWindow := func(tbl UserDefinedTable) string {
		q, _ := changeTableQuery(tbl, nil, maxLSN)
		return q
	}
	nextWindow := func(tbl UserDefinedTable) string {
		q, _ := changeTableQuery(tbl, rowLSN, maxLSN)
		return q
	}

	// First window: enabled_late returns a row, and enabled_early is still
	// bounded by its own start_lsn rather than enabled_late's or the row's.
	mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn()").
		WillReturnRows(sqlmock.NewRows([]string{"lsn"}).AddRow([]byte(maxLSN)))
	mock.ExpectQuery(firstWindow(late)).
		WithArgs(lateStart, maxLSN, maxLSN).
		WillReturnRows(changeRows(rowLSN))
	mock.ExpectQuery(firstWindow(early)).
		WithArgs(earlyStart, maxLSN, maxLSN).
		WillReturnRows(changeRows())

	// Second window: both tables resume after the last LSN read.
	mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn()").
		WillReturnRows(sqlmock.NewRows([]string{"lsn"}).AddRow([]byte(maxLSN)))
	mock.ExpectQuery(nextWindow(late)).
		WithArgs(rowLSN, maxLSN, maxLSN).
		WillReturnRows(changeRows())
	mock.ExpectQuery(nextWindow(early)).
		WithArgs(rowLSN, maxLSN, maxLSN).
		WillReturnRows(changeRows())

	errStop := errors.New("stop")
	mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn()").WillReturnError(errStop)

	pub := &recordingPublisher{}
	stream := NewChangeTableStream(tables, pub, time.Millisecond, service.MockResources().Logger())
	require.ErrorIs(t, stream.ReadChangeTables(t.Context(), db, nil), errStop)
	require.NoError(t, mock.ExpectationsWereMet())

	require.Len(t, pub.published, 1)
	require.Equal(t, "enabled_late", pub.published[0].Table)
	require.Equal(t, []LSN{rowLSN}, pub.checkpoints)
}

// An idle poll waits for the backoff interval between windows and returns as
// soon as the context is cancelled, rather than spinning or finishing a sleep.
func TestReadChangeTablesIdleBackoffReturnsOnCancel(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	maxLSN := LSN{0x09}
	tbl := UserDefinedTable{Schema: "dbo", Name: "foo", startLSN: LSN{0x01}}
	q, _ := changeTableQuery(tbl, nil, maxLSN)

	// Exactly one window: a second fn_cdc_get_max_lsn call would be unexpected
	// and fail the test, so this also proves the loop does not spin.
	mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn()").
		WillReturnRows(sqlmock.NewRows([]string{"lsn"}).AddRow([]byte(maxLSN)))
	mock.ExpectQuery(q).
		WithArgs(tbl.startLSN, maxLSN, maxLSN).
		WillReturnRows(changeRows())

	ctx, cancel := context.WithCancel(t.Context())
	stream := NewChangeTableStream([]UserDefinedTable{tbl}, noopPublisher{}, time.Hour, service.MockResources().Logger())

	errCh := make(chan error, 1)
	go func() { errCh <- stream.ReadChangeTables(ctx, db, nil) }()

	// Let the first window drain, so the loop is parked in its backoff.
	require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, 5*time.Second, time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("ReadChangeTables did not return after the context was cancelled")
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTxnBoundaryObserve(t *testing.T) {
	var b txnBoundary

	// Sequence AAABBC: the last complete transaction only advances when the
	// LSN changes, and always lags one transaction behind the current row.
	observations := []struct {
		lsn          string
		lastComplete string // "" = no complete transaction yet
	}{
		{"A", ""},
		{"A", ""},
		{"A", ""},
		{"B", "A"},
		{"B", "A"},
		{"C", "B"},
	}
	for i, o := range observations {
		got := b.Observe(LSN(o.lsn))
		if o.lastComplete == "" {
			require.Emptyf(t, got, "observation %d (lsn %s)", i, o.lsn)
		} else {
			require.Equalf(t, o.lastComplete, string(got), "observation %d (lsn %s)", i, o.lsn)
		}
	}
}
