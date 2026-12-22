// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"errors"
	"log/slog"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	tabColumnsQuery = `FROM ALL_TAB_COLUMNS`
	allLobsQuery    = `SELECT COUNT(*) FROM ALL_LOBS WHERE OWNER = :1 AND TABLE_NAME = :2`
)

type lobCall struct {
	table  replication.UserTable
	reason string
}

// TestSchemaRefreshLOBColumnCallback checks when a catalog refresh reports a
// LOB-backed column to the onLOBColumn callback.
func TestSchemaRefreshLOBColumnCallback(t *testing.T) {
	table := replication.UserTable{Schema: "S", Name: "T"}
	cols := func(types ...string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE", "DATA_PRECISION", "DATA_SCALE"})
		for i, typ := range types {
			rows.AddRow("C"+string(rune('A'+i)), typ, nil, nil)
		}
		return rows
	}

	tests := []struct {
		name       string
		expect     func(m sqlmock.Sqlmock)
		wantCalls  int
		wantReason string
	}{
		{
			name: "plain table with no LOB storage does not fire",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("NUMBER", "VARCHAR2"))
				m.ExpectQuery(regexp.QuoteMeta(allLobsQuery)).WithArgs("S", "T").
					WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow(0))
			},
		},
		{
			// No ALL_LOBS expectation: the type alone fires, and an unexpected
			// query would fail the expectations check.
			name: "CLOB column fires",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("NUMBER", "CLOB"))
			},
			wantCalls: 1, wantReason: "has a LOB or XML column",
		},
		{
			name: "BLOB column fires",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("BLOB"))
			},
			wantCalls: 1, wantReason: "has a LOB or XML column",
		},
		{
			name: "XMLTYPE column fires",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("XMLTYPE"))
			},
			wantCalls: 1, wantReason: "has a LOB or XML column",
		},
		{
			name: "type with a size suffix is normalised before the check",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("nclob"))
			},
			wantCalls: 1, wantReason: "has a LOB or XML column",
		},
		{
			name: "LOB storage reported by ALL_LOBS fires",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("NUMBER", "VARCHAR2"))
				m.ExpectQuery(regexp.QuoteMeta(allLobsQuery)).WithArgs("S", "T").
					WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow(1))
			},
			wantCalls: 1, wantReason: "has LOB storage",
		},
		{
			name: "failed ALL_LOBS check fires, to stay safe",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(cols("NUMBER"))
				m.ExpectQuery(regexp.QuoteMeta(allLobsQuery)).WithArgs("S", "T").
					WillReturnError(errors.New("ORA-01031: insufficient privileges"))
			},
			wantCalls: 1, wantReason: "could not be checked",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			test.expect(mock)

			sc := newSchemaCache(db, "", replication.UnboundedNumberPrecise, service.NewLoggerFromSlog(slog.Default()))
			var calls []lobCall
			sc.setOnLOBColumn(func(tbl replication.UserTable, reason string) { calls = append(calls, lobCall{tbl, reason}) })

			s, _, err := sc.schemaForEvent(t.Context(), table, nil)
			require.NoError(t, err)
			assert.NotNil(t, s)
			require.NoError(t, mock.ExpectationsWereMet())

			require.Len(t, calls, test.wantCalls)
			if test.wantCalls > 0 {
				assert.Equal(t, table, calls[0].table)
				assert.Contains(t, calls[0].reason, "S.T")
				assert.Contains(t, calls[0].reason, test.wantReason)
			}
		})
	}
}

// TestSchemaRefreshLOBColumnNilCallback checks that a refresh without a
// callback does not panic and does not query ALL_LOBS.
func TestSchemaRefreshLOBColumnNilCallback(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	// Only the column query is expected: with no callback there is nobody to
	// tell, so the ALL_LOBS query is skipped.
	mock.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(
		sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE", "DATA_PRECISION", "DATA_SCALE"}).AddRow("DOC", "CLOB", nil, nil))

	sc := newSchemaCache(db, "", replication.UnboundedNumberPrecise, service.NewLoggerFromSlog(slog.Default()))
	require.Nil(t, sc.onLOBColumn)
	assert.NotPanics(t, func() {
		_, _, err = sc.schemaForEvent(t.Context(), replication.UserTable{Schema: "S", Name: "T"}, nil)
	})
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestSchemaCacheHitDoesNotCheckLOB checks that only a refresh checks the
// catalog: a cache hit and a failed refresh do not call the callback.
func TestSchemaCacheHitDoesNotCheckLOB(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	table := replication.UserTable{Schema: "S", Name: "T"}
	mock.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(
		sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE", "DATA_PRECISION", "DATA_SCALE"}).AddRow("ID", "NUMBER", nil, nil))
	mock.ExpectQuery(regexp.QuoteMeta(allLobsQuery)).WithArgs("S", "T").
		WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow(0))
	// The refresh for an unknown column fails: no ALL_LOBS query follows it.
	mock.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnError(errors.New("boom"))

	sc := newSchemaCache(db, "", replication.UnboundedNumberPrecise, service.NewLoggerFromSlog(slog.Default()))
	var calls int
	sc.setOnLOBColumn(func(replication.UserTable, string) { calls++ })

	_, _, err = sc.schemaForEvent(t.Context(), table, nil)
	require.NoError(t, err)
	_, _, err = sc.schemaForEvent(t.Context(), table, []string{"ID"}) // hit
	require.NoError(t, err)
	_, _, err = sc.schemaForEvent(t.Context(), table, []string{"NEW"}) // refresh fails
	require.ErrorContains(t, err, "boom")
	assert.Zero(t, calls)
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestSchemaRefreshLOBColumnCDB checks the check runs on the PDB-scoped
// connection in CDB mode.
func TestSchemaRefreshLOBColumnCDB(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectExec(regexp.QuoteMeta("ALTER SESSION SET CONTAINER = MYPDB")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(tabColumnsQuery)).WillReturnRows(
		sqlmock.NewRows([]string{"COLUMN_NAME", "DATA_TYPE", "DATA_PRECISION", "DATA_SCALE"}).AddRow("ID", "NUMBER", nil, nil))
	mock.ExpectQuery(regexp.QuoteMeta(allLobsQuery)).WithArgs("S", "T").
		WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow(1))
	mock.ExpectExec(regexp.QuoteMeta("ALTER SESSION SET CONTAINER = CDB$ROOT")).WillReturnResult(sqlmock.NewResult(0, 0))

	sc := newSchemaCache(db, "MYPDB", replication.UnboundedNumberPrecise, service.NewLoggerFromSlog(slog.Default()))
	var calls []lobCall
	sc.setOnLOBColumn(func(tbl replication.UserTable, reason string) { calls = append(calls, lobCall{tbl, reason}) })

	_, _, err = sc.schemaForEvent(t.Context(), replication.UserTable{Schema: "S", Name: "T"}, nil)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].reason, "has LOB storage")
}
