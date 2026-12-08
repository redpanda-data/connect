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
	tbl := UserDefinedTable{Schema: "dbo", Name: "foo"}
	to := LSN{0x02}

	t.Run("no start position reads from the first change", func(t *testing.T) {
		q, args := changeTableQuery(tbl, nil, to)
		require.Equal(t, "SELECT * FROM cdc.dbo_foo_CT WITH (NOLOCK) WHERE (? IS NULL OR [__$start_lsn] <= ?) ORDER BY [__$start_lsn] ASC, [__$command_id] ASC, [__$operation] ASC", q)
		require.Equal(t, []any{to, to}, args)
	})

	t.Run("start position is an exclusive lower bound", func(t *testing.T) {
		from := LSN{0x01}
		q, args := changeTableQuery(tbl, from, to)
		require.Equal(t, "SELECT * FROM cdc.dbo_foo_CT WITH (NOLOCK) WHERE [__$start_lsn] > ? AND (? IS NULL OR [__$start_lsn] <= ?) ORDER BY [__$start_lsn] ASC, [__$command_id] ASC, [__$operation] ASC", q)
		require.Equal(t, []any{from, to, to}, args)
	})
}

// With no recorded position every change table must be read from its own
// first row: no table's lower bound may come from another table.
func TestReadChangeTablesFirstStartHasNoSharedLowerBound(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	maxLSN := []byte{0x09}
	tables := []UserDefinedTable{{Schema: "dbo", Name: "enabled_late"}, {Schema: "dbo", Name: "enabled_early"}}

	mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn()").
		WillReturnRows(sqlmock.NewRows([]string{"lsn"}).AddRow(maxLSN))
	for _, tbl := range tables {
		q, _ := changeTableQuery(tbl, nil, maxLSN)
		mock.ExpectQuery(q).
			WithArgs(maxLSN, maxLSN).
			WillReturnRows(sqlmock.NewRows([]string{"__$start_lsn"}))
	}
	errStop := errors.New("stop")
	mock.ExpectQuery("SELECT sys.fn_cdc_get_max_lsn()").WillReturnError(errStop)

	stream := NewChangeTableStream(tables, noopPublisher{}, time.Millisecond, service.MockResources().Logger())
	require.ErrorIs(t, stream.ReadChangeTables(t.Context(), db, nil), errStop)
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
