// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication

import "github.com/redpanda-data/benthos/v4/public/schema"

// UnboundedNumberMode selects how NUMBER-family columns that would otherwise
// map to BigDecimal are typed and emitted. The zero value is
// UnboundedNumberPrecise.
type UnboundedNumberMode string

const (
	// UnboundedNumberPrecise types such columns as BigDecimal and emits
	// canonical decimal strings, which is lossless.
	UnboundedNumberPrecise UnboundedNumberMode = "precise"
	// UnboundedNumberFloat64 types such columns as Float64 and emits float64
	// values, which loses precision beyond roughly 15-17 significant digits.
	UnboundedNumberFloat64 UnboundedNumberMode = "float64"
)

// unboundedNumber returns the common type for a column that has no lossless
// bounded representation, according to mode.
func unboundedNumber(name string, mode UnboundedNumberMode) schema.Common {
	if mode == UnboundedNumberFloat64 {
		return schema.Common{Name: name, Type: schema.Float64, Optional: true}
	}
	return schema.NewBigDecimal(name, true)
}

// NumberToCommon builds the schema.Common entry for an Oracle NUMBER-family
// column from its precision and scale. It is the single source of truth for
// NUMBER → common-type derivation, shared by the snapshot path (which reads
// precision/scale from go-ora's sql.ColumnType) and the streaming schema cache
// (which reads them from ALL_TAB_COLUMNS), so both modes agree on whether a
// column is an Int64, a bounded Decimal, or an arbitrary-precision BigDecimal.
//
// The mapping picks the most specific lossless representation:
//   - !hasDecimalInfo: BigDecimal — Oracle's "floating decimal" with no
//     declared precision/scale.
//   - scale > precision (driver sentinel for undeclared scale, e.g. go-ora's
//     (38, 255) for bare NUMBER): BigDecimal.
//   - scale == 0 && 0 < precision <= 18: Int64 (scale-0 NUMBER fits losslessly
//     in int64).
//   - scale < 0 (NUMBER(p,-s), only ever reported by the catalog): BigDecimal.
//     The driver can't represent a negative scale — its uint8 scale wraps
//     (e.g. -2 → 254) and trips the scale-greater-than-precision sentinel
//     below — so the catalog side must land on BigDecimal too or the two
//     schema sources disagree on the same column.
//   - otherwise: Decimal(precision, scale), falling back to BigDecimal when the
//     precision exceeds the bounded Decimal cap.
func NumberToCommon(name string, precision, scale int64, hasDecimalInfo bool, mode UnboundedNumberMode) schema.Common {
	if !hasDecimalInfo {
		return unboundedNumber(name, mode)
	}
	if scale < 0 {
		return unboundedNumber(name, mode)
	}
	// Scale greater than precision covers both the driver's undeclared-scale
	// sentinel (e.g. go-ora's (38, 255) for bare NUMBER) and Oracle's legal
	// declared form NUMBER(p, s>p) (e.g. NUMBER(2,5)); neither fits a bounded
	// Decimal, so both map to BigDecimal.
	if scale > precision {
		return unboundedNumber(name, mode)
	}
	if scale == 0 && precision > 0 && precision <= MaxInt64DecimalPrecision {
		return schema.Common{Name: name, Type: schema.Int64, Optional: true}
	}
	if c, err := schema.NewDecimal(name, int32(precision), int32(scale), true); err == nil {
		return c
	}
	// Precision out of bounds for the bounded Decimal type — fall back to
	// BigDecimal so the source remains lossless (or Float64 when mode asks for it).
	return unboundedNumber(name, mode)
}
