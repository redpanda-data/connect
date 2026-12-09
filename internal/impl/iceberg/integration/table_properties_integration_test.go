// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"context"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	icebergimpl "github.com/redpanda-data/connect/v4/internal/impl/iceberg"
)

// TestTablePropertiesIntegration: a REST catalog accepts the configured
// table properties when the output creates a table, and keeps them.
func TestTablePropertiesIntegration(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	ctx := context.Background()
	infra := setupTestInfra(t)

	const (
		namespace = "table_props_ns"
		tableName = "table_props_table"
	)
	infra.EnsureNamespaceAbsent(t, namespace)
	router := infra.NewRouter(t, namespace, tableName,
		WithSchemaEvolution(icebergimpl.SchemaEvolutionConfig{Enabled: true}),
		WithCommitConfig(icebergimpl.CommitConfig{
			MaxRetries: 3,
			TableProperties: iceberg.Properties{
				"write.metadata.delete-after-commit.enabled": "true",
				"write.metadata.previous-versions-max":       "2",
				"write.parquet.compression-codec":            "snappy",
			},
		}),
	)

	produce(t, ctx, router, `{"id": 1, "name": "row-1"}`)

	tbl, err := infra.NewCatalogClient(t, namespace).LoadTable(ctx, tableName)
	require.NoError(t, err)
	props := tbl.Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.Equal(t, "2", props["write.metadata.previous-versions-max"])
	assert.Equal(t, "snappy", props["write.parquet.compression-codec"],
		"a configured codec must replace the zstd default of the catalog")
}
