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
	"fmt"
	"slices"
	"testing"
	"time"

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

// TestTablePropertiesExistingTableIntegration: on an existing table, the
// output writes the configured metadata-cleanup keys, and iceberg-go then
// deletes the old metadata.json objects on each commit. With
// previous-versions-max at 2, the metadata log keeps 2 entries, and storage
// keeps those 2 objects plus the current one.
func TestTablePropertiesExistingTableIntegration(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	ctx := context.Background()
	infra := setupTestInfra(t)

	const (
		namespace = "table_props_existing_ns"
		tableName = "table_props_existing_table"
	)
	infra.EnsureNamespaceAbsent(t, namespace)
	infra.CreateNamespace(t, namespace)
	client := infra.NewCatalogClient(t, namespace)
	_, err := client.CreateTable(ctx, tableName, iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
	))
	require.NoError(t, err)

	router := infra.NewRouter(t, namespace, tableName,
		WithCommitConfig(icebergimpl.CommitConfig{
			MaxRetries: 3,
			// Every commit runs the maintenance pass.
			MaintenanceInterval: time.Millisecond,
			TableProperties: iceberg.Properties{
				"write.metadata.delete-after-commit.enabled": "true",
				"write.metadata.previous-versions-max":       "2",
			},
		}),
	)

	const commits = 6
	for i := range commits {
		produce(t, ctx, router, fmt.Sprintf(`{"id": %d}`, i+1))
	}

	tbl, err := client.LoadTable(ctx, tableName)
	require.NoError(t, err)
	assert.Equal(t, "true", tbl.Properties()["write.metadata.delete-after-commit.enabled"])
	assert.Equal(t, "2", tbl.Properties()["write.metadata.previous-versions-max"])
	assert.Len(t, slices.Collect(tbl.Metadata().PreviousFiles()), 2, "the metadata log keeps previous-versions-max entries")

	files := querySQL[countResult](t, ctx, infra,
		fmt.Sprintf(`SELECT COUNT(*) AS count FROM glob('%s/metadata/*.metadata.json');`, tbl.Location()))
	require.Len(t, files, 1)
	assert.Equal(t, 3, files[0].Count, "old metadata.json objects must be deleted")

	rows := querySQL[countResult](t, ctx, infra,
		fmt.Sprintf(`SELECT COUNT(*) AS count FROM iceberg_cat."%s"."%s";`, namespace, tableName))
	require.Len(t, rows, 1)
	assert.Equal(t, commits, rows[0].Count)
}
