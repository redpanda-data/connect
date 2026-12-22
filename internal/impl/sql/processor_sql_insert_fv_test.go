// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sql

import (
	"database/sql"
	"testing"

	"github.com/Masterminds/squirrel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_K24: the per-row statement mode of the sql_insert
// processor (clickhouse, oracle, hana) must end its transaction when the
// statement of a message fails. Else the transaction keeps its connection
// forever.
func TestFV_Finding_K24(t *testing.T) {
	// An in-memory SQLite database with one connection and the table t (a INT).
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec("CREATE TABLE t (a INT)")
	require.NoError(t, err)

	argsMapping, err := bloblang.Parse(`root = [{"x": 1}]`)
	require.NoError(t, err)

	s := &sqlInsertProcessor{
		db:            db,
		useTxStmt:     true,
		builder:       squirrel.Insert("t").Columns("a").Values("a"),
		argsMapping:   argsMapping,
		argsConverter: func(v []any) []any { return v },
		logger:        service.MockResources().Logger(),
	}
	_, err = s.ProcessBatch(t.Context(), service.MessageBatch{service.NewMessage([]byte(`{}`))})
	require.Error(t, err)
	assert.Equal(t, 0, db.Stats().InUse)
}
