// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication_test

import (
	"database/sql"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/schema"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

func TestNumberToCommonUnboundedNumberMode(t *testing.T) {
	tests := []struct {
		name      string
		precision int64
		scale     int64
		hasInfo   bool
		// unbounded is true when the column has no lossless bounded
		// representation, so its type depends on the mode.
		unbounded   bool
		wantBounded schema.CommonType // type in both modes when !unbounded
	}{
		{name: "no decimal info", unbounded: true},
		{name: "negative scale", precision: 5, scale: -2, hasInfo: true, unbounded: true},
		{name: "scale greater than precision", precision: 2, scale: 5, hasInfo: true, unbounded: true},
		{name: "driver sentinel scale 255", precision: 38, scale: 255, hasInfo: true, unbounded: true},
		{name: "precision above bounded cap", precision: 100, scale: 2, hasInfo: true, unbounded: true},
		{name: "NUMBER(0)", precision: 0, scale: 0, hasInfo: true, unbounded: true},
		{name: "int64", precision: 10, scale: 0, hasInfo: true, wantBounded: schema.Int64},
		{name: "int64 boundary", precision: 18, scale: 0, hasInfo: true, wantBounded: schema.Int64},
		{name: "bounded decimal integer", precision: 38, scale: 0, hasInfo: true, wantBounded: schema.Decimal},
		{name: "bounded decimal fractional", precision: 10, scale: 2, hasInfo: true, wantBounded: schema.Decimal},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			precise := replication.NumberToCommon("COL", test.precision, test.scale, test.hasInfo, replication.UnboundedNumberPrecise)
			float := replication.NumberToCommon("COL", test.precision, test.scale, test.hasInfo, replication.UnboundedNumberFloat64)

			if test.unbounded {
				assert.Equal(t, schema.NewBigDecimal("COL", true), precise)
				assert.Equal(t, schema.Float64, float.Type)
				assert.Equal(t, "COL", float.Name)
				assert.True(t, float.Optional)
				assert.Nil(t, float.Logical)
				return
			}
			assert.Equal(t, test.wantBounded, precise.Type)
			assert.Equal(t, precise, float, "bounded columns must be identical in both modes")
		})
	}

	t.Run("zero value mode is precise", func(t *testing.T) {
		got := replication.NumberToCommon("COL", 0, 0, false, "")
		assert.Equal(t, schema.BigDecimal, got.Type)
	})
}

func TestSnapshotScanDestUnboundedNumberMode(t *testing.T) {
	scan := func(t *testing.T, mode replication.UnboundedNumberMode, precision, scale int64, hasInfo bool, text sql.NullString) any {
		t.Helper()
		dest, mapper := replication.SnapshotScanDest("NUMBER", "COL", precision, scale, hasInfo, mode)
		ns, ok := dest.(*sql.NullString)
		require.True(t, ok, "scan destination %T", dest)
		*ns = text
		out, err := mapper(dest)
		require.NoError(t, err)
		return out
	}
	str := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

	unbounded := []struct {
		name      string
		precision int64
		scale     int64
		hasInfo   bool
	}{
		{"no decimal info", 0, 0, false},
		{"driver sentinel", 38, 255, true},
		{"negative scale wrapped", 5, 254, true},
		{"scale greater than precision", 2, 5, true},
		{"precision above cap", 100, 2, true},
	}
	for _, col := range unbounded {
		t.Run("float64 "+col.name, func(t *testing.T) {
			tests := []struct {
				in   string
				want float64
			}{
				{"123.45", 123.45},
				{"1E+10", 1e10},
				{".5", 0.5},
				{"-0.001", -0.001},
				{"0", 0},
				{"-7", -7},
				{"1.7976931348623157E+308", math.MaxFloat64},
				// A 30-digit integer is not representable exactly; it must
				// round to the nearest float64.
				{"123456789012345678901234567890", 1.2345678901234568e29},
			}
			for _, test := range tests {
				got := scan(t, replication.UnboundedNumberFloat64, col.precision, col.scale, col.hasInfo, str(test.in))
				assert.Equal(t, test.want, got, "input %q", test.in)
			}
			assert.Nil(t, scan(t, replication.UnboundedNumberFloat64, col.precision, col.scale, col.hasInfo, sql.NullString{}))
		})
	}

	t.Run("float64 rejects non-finite and garbage text", func(t *testing.T) {
		for _, in := range []string{"NaN", "Inf", "-Infinity", "abc", ""} {
			dest, mapper := replication.SnapshotScanDest("NUMBER", "COL", 0, 0, false, replication.UnboundedNumberFloat64)
			*dest.(*sql.NullString) = str(in)
			out, err := mapper(dest)
			require.Error(t, err, "input %q", in)
			assert.Nil(t, out)
		}
	})

	t.Run("precise canonical strings", func(t *testing.T) {
		tests := []struct {
			in, want string
		}{
			{"123.45", "123.45"},
			{"-0.001", "-0.001"},
			{"123456789012345678901234567890", "123456789012345678901234567890"},
		}
		for _, test := range tests {
			got := scan(t, replication.UnboundedNumberPrecise, 0, 0, false, str(test.in))
			assert.Equal(t, test.want, got, "input %q", test.in)
		}
		assert.Nil(t, scan(t, replication.UnboundedNumberPrecise, 0, 0, false, sql.NullString{}))
	})

	t.Run("int64 unaffected by mode", func(t *testing.T) {
		for _, mode := range []replication.UnboundedNumberMode{replication.UnboundedNumberPrecise, replication.UnboundedNumberFloat64} {
			dest, mapper := replication.SnapshotScanDest("NUMBER", "COL", 10, 0, true, mode)
			n, ok := dest.(*sql.Null[int64])
			require.True(t, ok, "mode %s: %T", mode, dest)
			*n = sql.Null[int64]{V: 42, Valid: true}
			out, err := mapper(dest)
			require.NoError(t, err)
			assert.Equal(t, int64(42), out)
		}
	})

	t.Run("bounded decimal unaffected by mode", func(t *testing.T) {
		for _, mode := range []replication.UnboundedNumberMode{replication.UnboundedNumberPrecise, replication.UnboundedNumberFloat64} {
			got := scan(t, mode, 10, 2, true, str("12.5"))
			assert.Equal(t, "12.50", got, "mode %s", mode)
		}
	})

	t.Run("FLOAT and INTEGER spellings follow the mode", func(t *testing.T) {
		for _, spelling := range []string{"FLOAT", "INTEGER", "INT", "SMALLINT"} {
			dest, mapper := replication.SnapshotScanDest(spelling, "COL", 38, 255, true, replication.UnboundedNumberFloat64)
			*dest.(*sql.NullString) = str("2.5")
			out, err := mapper(dest)
			require.NoError(t, err, spelling)
			assert.Equal(t, 2.5, out, spelling)
		}
	})
}
