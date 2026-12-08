// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package mysql

import (
	"testing"

	"github.com/Jeffail/shutdown"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_C18: canal reads the table metadata from the live database,
// so after a DROP COLUMN a binlog row from before the DDL has more values
// than the cached table has columns. onMessage must return an error, not
// panic the process.
func TestFV_Finding_C18(t *testing.T) {
	i := &mysqlStreamInput{
		rawMessageEvents: make(chan MessageEvent, 4),
		shutSig:          shutdown.NewSignaller(),
	}
	e := &canal.RowsEvent{
		Table:  &schema.Table{Name: "t", Columns: []schema.TableColumn{{Name: "a", Type: schema.TYPE_NUMBER}}},
		Action: canal.InsertAction,
		Rows:   [][]any{{int32(1), int32(2)}},
		Header: &replication.EventHeader{LogPos: 100},
	}
	var err error
	assert.NotPanics(t, func() { err = i.onMessage(e, 0, 1) })
	assert.Error(t, err)
}
