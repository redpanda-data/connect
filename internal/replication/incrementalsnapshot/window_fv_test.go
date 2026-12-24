// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package incrementalsnapshot

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_C105 buffers the snapshot row of a table with a two-column
// text key and streams a change of another row. The window key joins the key
// values with "\x1f", which a text value can hold, so the keys ("x\x1fy",
// "z") and ("x", "y\x1fz") were one window key: the change of the second
// row removed the buffered first row, which was never emitted. A client that
// can write rows can drop the backfill of another row this way. The same
// holds for a schema or table name with a ".".
func TestFV_Finding_C105(t *testing.T) {
	table := TableID{Schema: "public", Table: "t"}
	w := NewWindowBuffer()
	w.Add(Row{Table: table, PK: PrimaryKey{"x\x1fy", "z"}})
	assert.False(t, w.Remove(table, PrimaryKey{"x", "y\x1fz"}), "a change of another row removed a buffered row")
	assert.Len(t, w.Flush(), 1)

	w.Add(Row{Table: TableID{Schema: "a.b", Table: "c"}, PK: PrimaryKey{1}})
	assert.False(t, w.Remove(TableID{Schema: "a", Table: "b.c"}, PrimaryKey{1}), "a change of another table removed a buffered row")
}
