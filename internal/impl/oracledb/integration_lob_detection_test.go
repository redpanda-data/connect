// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// TestIntegrationOracleDBLOBColumnDetection checks the catalog queries that
// decide whether open transactions need re-mining, against a real database.
// XMLTYPE is not covered: the lite Oracle image has no XDB, so it can't create
// such a column.
func TestIntegrationOracleDBLOBColumnDetection(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	_, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	ctx := t.Context()

	db.MustExecContext(ctx, "CREATE TABLE "+db.Schema+".PLAIN_T (id NUMBER PRIMARY KEY, name VARCHAR2(50))")
	db.MustExecContext(ctx, "CREATE TABLE "+db.Schema+".CLOB_T (id NUMBER PRIMARY KEY, doc CLOB)")
	db.MustExecContext(ctx, "CREATE TABLE "+db.Schema+".BLOB_T (id NUMBER PRIMARY KEY, bin BLOB)")
	db.MustExecContext(ctx, "CREATE TABLE "+db.Schema2+".OTHER_PLAIN (id NUMBER PRIMARY KEY)")

	var (
		plain = replication.UserTable{Schema: db.Schema, Name: "PLAIN_T"}
		clob  = replication.UserTable{Schema: db.Schema, Name: "CLOB_T"}
		blob  = replication.UserTable{Schema: db.Schema, Name: "BLOB_T"}
		other = replication.UserTable{Schema: db.Schema2, Name: "OTHER_PLAIN"}
	)

	t.Run("DetectLOBColumnTables", func(t *testing.T) {
		tests := []struct {
			name   string
			tables []replication.UserTable
			want   replication.LOBColumnTables
		}{
			{name: "plain tables only", tables: []replication.UserTable{plain, other}},
			{name: "clob table", tables: []replication.UserTable{plain, clob, other}, want: replication.LOBColumnTables{Count: 1, Example: clob.FullName()}},
			{name: "blob table", tables: []replication.UserTable{blob, other}, want: replication.LOBColumnTables{Count: 1, Example: blob.FullName()}},
			{name: "both, example is the smallest name", tables: []replication.UserTable{blob, clob, plain}, want: replication.LOBColumnTables{Count: 2, Example: blob.FullName()}},
			{name: "unmonitored LOB tables of the owner are ignored", tables: []replication.UserTable{plain}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				got, err := replication.DetectLOBColumnTables(t.Context(), db.DB, test.tables)
				require.NoError(t, err)
				assert.Equal(t, test.want, got)
			})
		}
	})

	t.Run("TableHasLOBStorage", func(t *testing.T) {
		for _, test := range []struct {
			table replication.UserTable
			want  bool
		}{{plain, false}, {other, false}, {clob, true}, {blob, true}} {
			got, err := replication.TableHasLOBStorage(t.Context(), db.DB, test.table)
			require.NoError(t, err, test.table.FullName())
			assert.Equal(t, test.want, got, test.table.FullName())
		}
	})
}
