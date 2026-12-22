// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsLOBBackedType(t *testing.T) {
	tests := []struct {
		dataType string
		want     bool
	}{
		{"CLOB", true},
		{"NCLOB", true},
		{"BLOB", true},
		{"XMLTYPE", true},
		{"VARCHAR2", false},
		{"NUMBER", false},
		{"RAW", false},
		{"LONG", false},
		{"BFILE", false},
		{"JSON", false},
		{"TIMESTAMP(6)", false},
		{"clob", false}, // callers pass normalised (upper case) names
		{"Xmltype", false},
		{" CLOB", false},
		{"", false},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%q", test.dataType), func(t *testing.T) {
			assert.Equal(t, test.want, IsLOBBackedType(test.dataType))
		})
	}
}

const lobTablesQueryPrefix = `SELECT OWNER, TABLE_NAME FROM ALL_LOBS WHERE OWNER IN`

func lobRows(tables ...UserTable) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"OWNER", "TABLE_NAME"})
	for _, tbl := range tables {
		rows.AddRow(tbl.Schema, tbl.Name)
	}
	return rows
}

func TestDetectLOBColumnTables(t *testing.T) {
	tests := []struct {
		name        string
		tables      []UserTable
		expect      func(m sqlmock.Sqlmock)
		want        LOBColumnTables
		errContains string
	}{
		{
			name:   "empty table list does not query",
			tables: nil,
			expect: func(sqlmock.Sqlmock) {},
		},
		{
			name:   "no LOB tables",
			tables: []UserTable{{Schema: "S", Name: "A"}},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WithArgs("S", "S").WillReturnRows(lobRows())
			},
		},
		{
			name:   "unmonitored tables of a monitored owner are ignored",
			tables: []UserTable{{Schema: "S", Name: "PLAIN"}},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WithArgs("S", "S").
					WillReturnRows(lobRows(UserTable{Schema: "S", Name: "OTHER"}, UserTable{Schema: "T", Name: "PLAIN"}))
			},
		},
		{
			name: "counts monitored tables and picks the smallest full name",
			tables: []UserTable{
				{Schema: "S", Name: "Z"},
				{Schema: "S", Name: "B"},
				{Schema: "S", Name: "PLAIN"},
				{Schema: "A", Name: "M"},
			},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WithArgs("A", "S", "A", "S").
					WillReturnRows(lobRows(
						UserTable{Schema: "S", Name: "Z"},
						UserTable{Schema: "S", Name: "B"},
						UserTable{Schema: "S", Name: "UNMONITORED"},
						UserTable{Schema: "A", Name: "M"},
						UserTable{Schema: "S", Name: "B"}, // a duplicate row counts once
					))
			},
			want: LOBColumnTables{Count: 3, Example: "A.M"},
		},
		{
			name:   "query error is wrapped",
			tables: []UserTable{{Schema: "S", Name: "A"}},
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WillReturnError(errors.New("ORA-00942: table or view does not exist"))
			},
			errContains: "querying LOB columns: ORA-00942",
		},
		{
			name:   "scan error is wrapped",
			tables: []UserTable{{Schema: "S", Name: "A"}},
			expect: func(m sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"OWNER"}).AddRow("S")
				m.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WillReturnRows(rows)
			},
			errContains: "scanning LOB column tables",
		},
		{
			name:   "iteration error is wrapped",
			tables: []UserTable{{Schema: "S", Name: "A"}},
			expect: func(m sqlmock.Sqlmock) {
				rows := lobRows(UserTable{Schema: "S", Name: "A"}, UserTable{Schema: "S", Name: "B"}).
					RowError(1, errors.New("connection reset"))
				m.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WillReturnRows(rows)
			},
			errContains: "iterating LOB column tables: connection reset",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			test.expect(mock)

			got, err := DetectLOBColumnTables(t.Context(), db, test.tables)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				assert.Zero(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.want, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// TestDetectLOBColumnTablesChunksOwners checks that more distinct owners than
// fit in one IN list are queried in chunks, each with matching bind args.
func TestDetectLOBColumnTablesChunksOwners(t *testing.T) {
	const owners = maxOwnersPerLOBQuery*2 + 1 // three queries: 400, 400, 1
	var tables []UserTable
	for i := range owners {
		o := fmt.Sprintf("OWNER%04d", i) // sorts in index order
		tables = append(tables, UserTable{Schema: o, Name: "T1"}, UserTable{Schema: o, Name: "T2"})
	}

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	chunkArgs := func(from, to int) []driver.Value {
		var args []driver.Value
		for range 2 { // the owners are bound for ALL_LOBS and for ALL_TAB_COLUMNS
			for i := from; i < to; i++ {
				args = append(args, fmt.Sprintf("OWNER%04d", i))
			}
		}
		return args
	}
	expectChunk := func(from, to int, rows *sqlmock.Rows) {
		mock.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WithArgs(chunkArgs(from, to)...).WillReturnRows(rows)
	}
	expectChunk(0, 400, lobRows(
		UserTable{Schema: "OWNER0399", Name: "T2"},
		UserTable{Schema: "OWNER0399", Name: "NOT_MONITORED"},
	))
	expectChunk(400, 800, lobRows(UserTable{Schema: "OWNER0400", Name: "T1"}))
	expectChunk(800, 801, lobRows(UserTable{Schema: "OWNER0800", Name: "T2"}))

	got, err := DetectLOBColumnTables(t.Context(), db, tables)
	require.NoError(t, err)
	assert.Equal(t, LOBColumnTables{Count: 3, Example: "OWNER0399.T2"}, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestDetectLOBColumnTablesChunkError checks that a failing later chunk fails
// the whole detection.
func TestDetectLOBColumnTablesChunkError(t *testing.T) {
	var tables []UserTable
	for i := range maxOwnersPerLOBQuery + 1 {
		tables = append(tables, UserTable{Schema: fmt.Sprintf("OWNER%04d", i), Name: "T"})
	}
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mock.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WillReturnRows(lobRows(tables[0]))
	mock.ExpectQuery(regexp.QuoteMeta(lobTablesQueryPrefix)).WillReturnError(errors.New("ORA-03113"))

	got, err := DetectLOBColumnTables(t.Context(), db, tables)
	require.ErrorContains(t, err, "querying LOB columns: ORA-03113")
	assert.Zero(t, got, "a partial result is not returned")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTableHasLOBStorage(t *testing.T) {
	table := UserTable{Schema: "S", Name: "T"}
	const query = `SELECT COUNT(*) FROM ALL_LOBS WHERE OWNER = :1 AND TABLE_NAME = :2`
	run := func(t *testing.T, setup func(q *sqlmock.ExpectedQuery)) (bool, error) {
		t.Helper()
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		setup(mock.ExpectQuery(regexp.QuoteMeta(query)).WithArgs("S", "T"))
		got, err := TableHasLOBStorage(t.Context(), db, table)
		require.NoError(t, mock.ExpectationsWereMet())
		return got, err
	}

	t.Run("true when ALL_LOBS has rows", func(t *testing.T) {
		got, err := run(t, func(q *sqlmock.ExpectedQuery) {
			q.WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow(2))
		})
		require.NoError(t, err)
		assert.True(t, got)
	})
	t.Run("false when ALL_LOBS has none", func(t *testing.T) {
		got, err := run(t, func(q *sqlmock.ExpectedQuery) {
			q.WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow(0))
		})
		require.NoError(t, err)
		assert.False(t, got)
	})
	t.Run("query error is wrapped", func(t *testing.T) {
		got, err := run(t, func(q *sqlmock.ExpectedQuery) {
			q.WillReturnError(errors.New("ORA-01031: insufficient privileges"))
		})
		require.ErrorContains(t, err, "checking LOB storage of S.T: ORA-01031")
		assert.False(t, got)
	})
	t.Run("scan error is wrapped", func(t *testing.T) {
		got, err := run(t, func(q *sqlmock.ExpectedQuery) {
			q.WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow("not a number"))
		})
		require.ErrorContains(t, err, "checking LOB storage of S.T")
		assert.False(t, got)
	})
}
