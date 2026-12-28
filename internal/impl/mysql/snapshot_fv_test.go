// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package mysql

import (
	"database/sql/driver"
	"math"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvSnapshotQuery returns the SQL text that querySnapshotTable sends.
func fvSnapshotQuery(t *testing.T, table string, last *map[string]any) string {
	t.Helper()
	var got string
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(_, actual string) error {
		got = actual
		return nil
	})))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("").WillReturnRows(sqlmock.NewRows([]string{"x"}))
	tx, err := db.Begin()
	require.NoError(t, err)
	s := NewSnapshot(service.MockResources().Logger(), db)
	rows, err := s.querySnapshotTable(t.Context(), tx, table, []string{"id"}, last, 10)
	require.NoError(t, err)
	_ = rows.Close()
	require.NoError(t, rows.Err())
	return got
}

// TestFV_Finding_C14: validateTableName accepts a reserved word such as
// `order`, but the snapshot puts the name in its SQL with no quotes, so
// `SELECT * FROM order ...` is a syntax error and the snapshot of that table
// fails.
func TestFV_Finding_C14(t *testing.T) {
	require.NoError(t, validateTableName("order"))
	assert.Contains(t, fvSnapshotQuery(t, "order", nil), "FROM `order`")
	assert.Contains(t, fvSnapshotQuery(t, "order", &map[string]any{"id": 1}), "FROM `order`")
}

// fvSnapshotValue maps one snapshot value of a column of type typ, as
// snapshotTable does: the scan target and mapper of
// prepSnapshotScannerAndMappers. v is what the driver returns. declared gives
// the declared type of the column, named "c", when it is a DECIMAL.
func fvSnapshotValue(t *testing.T, typ string, v driver.Value, declared map[string]string) (any, error) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT").WillReturnRows(sqlmock.NewRowsWithColumnDefinition(sqlmock.NewColumn("c").OfType(typ, v)).AddRow(v))
	rows, err := db.Query("SELECT c")
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.ColumnTypes()
	require.NoError(t, err)
	vals, mappers, err := prepSnapshotScannerAndMappers(cols, declared, time.UTC)
	if err != nil {
		require.NoError(t, rows.Err())
		return nil, err
	}
	require.True(t, rows.Next())
	require.NoError(t, rows.Err())
	if err := rows.Scan(vals...); err != nil {
		return nil, err
	}
	return mappers[0](vals[0])
}

// TestFV_Finding_C202: an UNSIGNED BIGINT above math.MaxInt64 is a valid
// value. The binlog gives it as a uint64; the snapshot scans it into
// sql.NullInt64, which fails, so the snapshot of the table stops.
func TestFV_Finding_C202(t *testing.T) {
	snap, err := fvSnapshotValue(t, "UNSIGNED BIGINT", []byte("18446744073709551615"), nil)
	require.NoError(t, err)
	stream, err := mapMessageColumn(uint64(18446744073709551615), schema.TableColumn{Name: "c", Type: schema.TYPE_NUMBER})
	require.NoError(t, err)
	assert.Equal(t, stream, snap)
}

// TestC202_UnsignedBigintFits: an UNSIGNED BIGINT that fits an int64 keeps
// the int64 type, as the text and as the int64 of the driver.
func TestC202_UnsignedBigintFits(t *testing.T) {
	for _, v := range []driver.Value{int64(42), []byte("42")} {
		got, err := fvSnapshotValue(t, "UNSIGNED BIGINT", v, nil)
		require.NoError(t, err)
		assert.Equal(t, int64(42), got, "%T", v)
	}
	got, err := fvSnapshotValue(t, "UNSIGNED BIGINT", []byte("9223372036854775807"), nil)
	require.NoError(t, err)
	assert.Equal(t, int64(math.MaxInt64), got)
}

// TestC202_UnsignedBigintNull: a NULL UNSIGNED BIGINT maps to nil.
func TestC202_UnsignedBigintNull(t *testing.T) {
	got, err := fvSnapshotValue(t, "UNSIGNED BIGINT", nil, nil)
	require.NoError(t, err)
	assert.Nil(t, got)
}

// TestSnapshotDecimalDeclaredType: the snapshot takes DECIMAL precision and
// scale from the declared column type. A DECIMAL column with no declared type
// fails before any row is read, so a snapshot that cannot go on gives no rows
// (CON-714).
func TestSnapshotDecimalDeclaredType(t *testing.T) {
	t.Run("no declared type", func(t *testing.T) {
		for _, declared := range []map[string]string{nil, {"other": "decimal(3,1)"}} {
			// The value is NULL: the error does not wait for a value.
			_, err := fvSnapshotValue(t, "DECIMAL", nil, declared)
			require.ErrorContains(t, err, `no declared type for decimal column "c"`)
		}
	})

	t.Run("unsigned full width", func(t *testing.T) {
		got, err := fvSnapshotValue(t, "DECIMAL", []byte("15.0"), map[string]string{"c": "decimal(3,1) unsigned"})
		require.NoError(t, err)
		assert.Equal(t, "15.0", got)
	})

	t.Run("null", func(t *testing.T) {
		got, err := fvSnapshotValue(t, "DECIMAL", nil, map[string]string{"c": "decimal(3,1) unsigned"})
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("value over declared precision names the column", func(t *testing.T) {
		_, err := fvSnapshotValue(t, "DECIMAL", []byte("15.0"), map[string]string{"c": "decimal(2,1)"})
		require.ErrorContains(t, err, `normalising decimal column "c"`)
	})

	t.Run("unparsed declared type gives the text", func(t *testing.T) {
		got, err := fvSnapshotValue(t, "DECIMAL", []byte("15.0"), map[string]string{"c": "decimal(3,1) other"})
		require.NoError(t, err)
		assert.Equal(t, "15.0", got)
	})
}
