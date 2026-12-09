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
	"context"
	"testing"

	"github.com/Masterminds/squirrel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// TestFV_Finding_K25: the sql cache with the pgx driver must use the dollar
// placeholders of PostgreSQL, as the other SQL components do for pgx.
func TestFV_Finding_K25(t *testing.T) {
	conf, err := sqlCacheConfig().ParseYAML(`
driver: pgx
dsn: postgres://u:p@localhost:1/db
table: c
key_column: k
value_column: v
`, nil)
	require.NoError(t, err)
	s, err := newSQLCacheFromConfig(conf, service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	q, _, err := s.selectBuilder.Where(squirrel.Eq{s.keyColumn: "x"}).ToSql()
	require.NoError(t, err)
	assert.Equal(t, "SELECT v FROM c WHERE k = $1", q)
}

// TestFV_Finding_K25_AllBuilders checks that the insert, upsert and delete
// queries of a pgx cache use dollar placeholders, as the select query does.
func TestFV_Finding_K25_AllBuilders(t *testing.T) {
	conf, err := sqlCacheConfig().ParseYAML(`
driver: pgx
dsn: postgres://u:p@localhost:1/db
table: c
key_column: k
value_column: v
set_suffix: ON CONFLICT (k) DO UPDATE SET v=excluded.v
`, nil)
	require.NoError(t, err)
	s, err := newSQLCacheFromConfig(conf, service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	tests := []struct {
		name  string
		toSQL func() (string, []any, error)
		want  string
	}{
		{
			name:  "insert",
			toSQL: s.insertBuilder.Values("x", []byte("y")).ToSql,
			want:  "INSERT INTO c (k,v) VALUES ($1,$2)",
		},
		{
			name:  "upsert",
			toSQL: s.upsertBuilder.Values("x", []byte("y")).ToSql,
			want:  "INSERT INTO c (k,v) VALUES ($1,$2) ON CONFLICT (k) DO UPDATE SET v=excluded.v",
		},
		{
			name:  "delete",
			toSQL: s.deleteBuilder.Where(squirrel.Eq{s.keyColumn: "x"}).ToSql,
			want:  "DELETE FROM c WHERE k = $1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			q, args, err := test.toSQL()
			require.NoError(t, err)
			assert.Equal(t, test.want, q)
			assert.NotEmpty(t, args)
		})
	}
}
