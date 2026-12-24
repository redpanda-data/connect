// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fvNumericTypmod is the atttypmod that PostgreSQL stores for
// numeric(precision, scale): ((precision << 16) | (scale & 0x7ff)) + 4. A
// negative scale (PostgreSQL 15 and later) is 11-bit two's complement.
func fvNumericTypmod(precision, scale int32) int32 {
	return ((precision << 16) | (scale & 0x7ff)) + 4
}

// TestFV_Finding_C101 decodes a numeric(5,-2) value from the stream.
// PostgreSQL 15 accepts a negative scale: the column rounds to hundreds and
// the value 12300 is valid. The decoder read the scale as 2046, so the value
// failed to normalise, the stream stopped with a decode error, and it
// stopped again at the same row after each restart.
func TestFV_Finding_C101(t *testing.T) {
	v, err := decodeTextColumnData(pgtype.NewMap(), []byte("12300"), pgtype.NumericOID, fvNumericTypmod(5, -2))
	require.NoError(t, err)
	assert.Equal(t, "12300", v)
}

// TestFV_Finding_C101_TypmodBoundaries checks the scale decode at the limits
// PostgreSQL accepts (-1000 to 1000) and that a scale of zero or more keeps
// its precision and scale.
func TestFV_Finding_C101_TypmodBoundaries(t *testing.T) {
	cases := []struct {
		name             string
		precision, scale int32
		ok               bool
	}{
		{name: "numeric(5,0)", precision: 5, scale: 0, ok: true},
		{name: "numeric(1000,1000) max scale", precision: 1000, scale: 1000, ok: true},
		{name: "numeric(5,-1) first negative scale", precision: 5, scale: -1},
		{name: "numeric(5,-2)", precision: 5, scale: -2},
		{name: "numeric(1000,-1000) min scale", precision: 1000, scale: -1000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, s, ok := pgNumericModFromAtttypmod(fvNumericTypmod(tc.precision, tc.scale))
			require.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, tc.precision, p, "precision")
				assert.Equal(t, tc.scale, s, "scale")
			} else {
				assert.Zero(t, p, "precision")
				assert.Zero(t, s, "scale")
			}
		})
	}
}
