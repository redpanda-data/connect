// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package streaming

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_K410: a message key that is one double quote must not
// panic in normalizeColumnName.
func TestFV_Finding_K410(t *testing.T) {
	assert.NotPanics(t, func() { assert.Equal(t, `"`, normalizeColumnName(`"`)) })
}

// TestFV_Finding_K411: the column that schema evolution adds for a key must
// be the column that the key maps to, else the batch never finds its column
// and fails after each migration.
func TestFV_Finding_K411(t *testing.T) {
	for _, k := range []string{`"foo"`, `"Foo"`, `a\ b`, `foo`} {
		col := NewMissingColumnError(nil, k, 1).ColumnName()
		assert.Equal(t, normalizeColumnName(k), normalizeColumnName(col), "key %q, column %s", k, col)
	}
}

// TestMissingColumnNameUnchangedForPlainKeys: a key that is not a quoted
// identifier and has no escaped space, also one with malformed quotes, gets
// the upper-cased quoted column that it got before the fix.
func TestMissingColumnNameUnchangedForPlainKeys(t *testing.T) {
	for key, want := range map[string]string{
		`foo`:   `"FOO"`,
		`Foo_1`: `"FOO_1"`,
		`a"b`:   `"A""B"`,
		`"a"b"`: `"""A""B"""`,
		`"abc`:  `"""ABC"`,
		`"`:     `""""`,
		`a\b`:   `"A\B"`,
		`é`:     `"É"`,
	} {
		col := NewMissingColumnError(nil, key, 1).ColumnName()
		assert.Equal(t, want, col, "key %q", key)
		assert.Equal(t, quoteColumnName(key), col, "key %q", key)
	}
}

// TestMissingColumnNameQuotedKeyWithDoubledQuotes: a quoted key with a
// doubled quote inside adds the column that the key maps to.
func TestMissingColumnNameQuotedKeyWithDoubledQuotes(t *testing.T) {
	col := NewMissingColumnError(nil, `"a""b"`, 1).ColumnName()
	assert.Equal(t, `"a""b"`, col)
	assert.Equal(t, normalizeColumnName(`"a""b"`), normalizeColumnName(col))
}

// TestNonNullColumnNameIsQuoted: the column that schema evolution drops the
// NOT NULL constraint of must be the column that the name reported by
// Snowflake maps to, written as a valid identifier.
func TestNonNullColumnNameIsQuoted(t *testing.T) {
	for reported, want := range map[string]string{
		`FOO`:        `"FOO"`,
		`"foo"`:      `"foo"`,
		`"my col"`:   `"my col"`,
		`MY\ COL`:    `"MY COL"`,
		`"a""b"`:     `"a""b"`,
		`"select"`:   `"select"`,
		`ORDER`:      `"ORDER"`,
		`"x; DROP"`:  `"x; DROP"`,
		`A"; DROP--`: `"A""; DROP--"`,
	} {
		col := NewNonNullColumnError(nil, reported).ColumnName()
		assert.Equal(t, want, col, "reported name %q", reported)
		assert.Equal(t, normalizeColumnName(reported), normalizeColumnName(col), "reported name %q", reported)
	}
}
