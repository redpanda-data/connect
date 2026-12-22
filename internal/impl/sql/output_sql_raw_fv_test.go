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

	"github.com/pgvector/pgvector-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_K26: the sql_raw output and processor with the pgx driver
// must give a vector() argument to the driver as a pgvector.Vector, as
// sql_insert does for pgx.
func TestFV_Finding_K26(t *testing.T) {
	out := rawArgsConverter("pgx")([]any{vector{value: []float32{1, 2}}})
	assert.IsType(t, pgvector.Vector{}, out[0])
}

// TestK26_ProcessorWiring: a sql_raw processor built from config with the
// pgx driver converts a vector() argument to a pgvector.Vector.
func TestK26_ProcessorWiring(t *testing.T) {
	conf, err := RawProcessorConfig().ParseYAML(`
driver: pgx
dsn: postgres://user:pass@localhost:1/db
query: "INSERT INTO t (v) VALUES ($1)"
args_mapping: 'root = [ this.v.vector() ]'
`, service.NewEnvironment())
	require.NoError(t, err)

	proc, err := NewSQLRawProcessorFromConfig(conf, service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = proc.Close(context.Background()) })

	out := proc.argsConverter([]any{vector{value: []float32{1, 2}}})
	assert.IsType(t, pgvector.Vector{}, out[0])
}

// TestK26_OutputWiring: a sql_raw output built from config with the pgx
// driver converts a vector() argument to a pgvector.Vector.
func TestK26_OutputWiring(t *testing.T) {
	conf, err := sqlRawOutputConfig().ParseYAML(`
driver: pgx
dsn: postgres://user:pass@localhost:1/db
query: "INSERT INTO t (v) VALUES ($1)"
args_mapping: 'root = [ this.v.vector() ]'
`, service.NewEnvironment())
	require.NoError(t, err)

	out, err := newSQLRawOutputFromConfig(conf, service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = out.Close(context.Background()) })

	args := out.argsConverter([]any{vector{value: []float32{1, 2}}})
	assert.IsType(t, pgvector.Vector{}, args[0])
}
