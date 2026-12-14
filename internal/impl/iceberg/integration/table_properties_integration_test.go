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
	"strconv"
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

// TestTablePropertiesExistingTableIntegration: table_properties stops the
// growth of metadata.json objects on a table that the output did not create.
//
// Without the write.metadata.delete-after-commit.enabled and
// write.metadata.previous-versions-max table properties, each commit adds a
// metadata.json object to storage, and iceberg-go removes none. With them,
// storage keeps previous-versions-max old objects plus the current one, and
// the rows stay readable.
func TestTablePropertiesExistingTableIntegration(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	ctx := context.Background()
	infra := setupTestInfra(t)

	const (
		namespace           = "table_props_existing_ns"
		tableName           = "table_props_existing_table"
		previousVersionsMax = 2
		// More commits than objects kept, so some objects must be deleted.
		commits = previousVersionsMax + 4
	)

	// Arrange: a table that the output did not create, so it has none of the
	// keys, and an output configured with them.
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
				"write.metadata.previous-versions-max":       strconv.Itoa(previousVersionsMax),
			},
		}),
	)

	// Act: the output writes the commits.
	for i := range commits {
		produce(t, ctx, router, fmt.Sprintf(`{"id": %d}`, i+1))
	}

	// Assert, read back through the catalog and storage.
	tbl, err := client.LoadTable(ctx, tableName)
	require.NoError(t, err)
	countOf := func(sql string) int {
		res := querySQL[countResult](t, ctx, infra, sql)
		require.Len(t, res, 1)
		return res[0].Count
	}

	// The keys reached the table.
	props := tbl.Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.Equal(t, strconv.Itoa(previousVersionsMax), props["write.metadata.previous-versions-max"])

	// The old objects are gone, from the metadata log and from storage.
	assert.Len(t, slices.Collect(tbl.Metadata().PreviousFiles()), previousVersionsMax)
	assert.Equal(t, previousVersionsMax+1,
		countOf(fmt.Sprintf(`SELECT COUNT(*) AS count FROM glob('%s/metadata/*.metadata.json');`, tbl.Location())),
		"old metadata.json objects must be deleted")

	// The deletes did not remove metadata that readers need.
	assert.Equal(t, commits,
		countOf(fmt.Sprintf(`SELECT COUNT(*) AS count FROM iceberg_cat."%s"."%s";`, namespace, tableName)))
}
