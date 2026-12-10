// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/iceberg/icebergx"
)

// TestParseTableProperties pins which table_properties configs start and
// which fail at startup.
func TestParseTableProperties(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		want    iceberg.Properties
		wantErr string
	}{
		{
			name: "field absent",
			yaml: "",
			want: nil,
		},
		{
			name: "valid keys",
			yaml: `
table_properties:
  write.metadata.delete-after-commit.enabled: "true"
  write.parquet.compression-codec: snappy
`,
			want: iceberg.Properties{
				"write.metadata.delete-after-commit.enabled": "true",
				"write.parquet.compression-codec":            "snappy",
			},
		},
		{
			name: "connector key",
			yaml: `
table_properties:
  redpanda-connect.timestamp-encoding: legacy
`,
			wantErr: `table_properties: key "redpanda-connect.timestamp-encoding" is reserved for the connector`,
		},
		{
			name: "connector key in another case",
			yaml: `
table_properties:
  Redpanda-Connect.foo: bar
`,
			wantErr: `table_properties: key "Redpanda-Connect.foo" is reserved for the connector`,
		},
		{
			name: "Iceberg reserved key",
			yaml: `
table_properties:
  format-version: "1"
`,
			wantErr: `table_properties: key "format-version" is reserved by Iceberg`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conf, err := icebergOutputConfig().ParseYAML(`
catalog:
  url: http://localhost:8181/api/catalog
namespace: ns
table: t
storage:
  aws_s3:
    region: us-east-1
`+tc.yaml, nil)
			require.NoError(t, err)
			got, err := parseTableProperties(conf)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestOutputRejectsReservedTableProperty: the output reads table_properties
// at construction, so a reserved key stops the pipeline from starting.
func TestOutputRejectsReservedTableProperty(t *testing.T) {
	conf, err := icebergOutputConfig().ParseYAML(`
catalog:
  url: http://localhost:8181/api/catalog
namespace: ns
table: t
storage:
  aws_s3:
    region: us-east-1
table_properties:
  format-version: "1"
`, nil)
	require.NoError(t, err)

	_, err = newIcebergOutputFromConfig(conf, service.MockResources())

	require.ErrorContains(t, err, `table_properties: key "format-version" is reserved by Iceberg`)
}

// TestRouterCreatesTableWithTableProperties: a table that the output creates
// has the configured table properties and the timestamp-encoding pin.
func TestRouterCreatesTableWithTableProperties(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	r := newHadoopRouter(t, cat, true, RowOpConfig{})
	r.commitCfg.TableProperties = iceberg.Properties{
		"write.metadata.delete-after-commit.enabled": "true",
		"write.metadata.previous-versions-max":       "2",
	}

	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1}`)))

	props := cat.current(t).Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.Equal(t, "2", props["write.metadata.previous-versions-max"])
	assert.Equal(t, icebergx.TimestampEncodingSpec.String(), props[icebergx.TimestampEncodingProperty])
}

// TestRouterCreateFailsWhenCatalogRefusesTableProperty: a catalog that
// refuses a configured key fails the create, and the error names the key.
// The output does not create the table without the key.
func TestRouterCreateFailsWhenCatalogRefusesTableProperty(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	cat.prohibited = []string{"write.metadata.previous-versions-max"}
	r := newHadoopRouter(t, cat, true, RowOpConfig{})
	r.commitCfg.TableProperties = iceberg.Properties{
		"write.metadata.delete-after-commit.enabled": "true",
		"write.metadata.previous-versions-max":       "2",
	}

	err := r.Route(t.Context(), recoveryBatch(`{"id":1}`))

	require.ErrorContains(t, err, "write.metadata.previous-versions-max")
	assert.Equal(t, 1, cat.createRejectionCount(), "the create is not retried")
	_, err = cat.Catalog.LoadTable(t.Context(), recoveryIdent)
	assert.ErrorIs(t, err, catalog.ErrNoSuchTable)
}

// CreateTable rejects a create whose properties contain a prohibited key,
// with the Unity Catalog error, like CommitTable.
func (c *hadoopTestCatalog) CreateTable(ctx context.Context, ident table.Identifier, schema *iceberg.Schema, opts ...catalog.CreateTableOpt) (*table.Table, error) {
	var cfg catalog.CreateTableCfg
	for _, opt := range opts {
		opt(&cfg)
	}
	c.mu.Lock()
	var offending []string
	for _, k := range c.prohibited {
		if _, exists := cfg.Properties[k]; exists {
			offending = append(offending, k)
		}
	}
	if len(offending) > 0 {
		c.createRejections++
		c.mu.Unlock()
		return nil, liveUCProhibitedKeysError(offending...)
	}
	c.mu.Unlock()
	return c.Catalog.CreateTable(ctx, ident, schema, opts...)
}

func (c *hadoopTestCatalog) createRejectionCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.createRejections
}

// TestTablePropertiesStampedOnExistingTable: the maintenance pass writes the
// configured keys that an existing table does not have, and logs them once.
func TestTablePropertiesStampedOnExistingTable(t *testing.T) {
	ctx := t.Context()
	_, cat := newTestTable(t)
	var logs bytes.Buffer
	logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})))
	c := newLoggedOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.delete-after-commit.enabled": "true",
			"write.metadata.previous-versions-max":       "2",
		},
	}, logger)

	require.NoError(t, appendOne(t, ctx, c))
	c.maint.releasePass()
	require.NoError(t, appendOne(t, ctx, c))

	props := cat.meta.Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.Equal(t, "2", props["write.metadata.previous-versions-max"])
	assert.Equal(t, 1, strings.Count(logs.String(), "Set table properties"),
		"one line for the landed stamp, got:\n%s", logs.String())
}

// TestTablePropertiesKeepTableValue: a key that the table already has keeps
// the table's value, and the mismatch is logged once per table.
func TestTablePropertiesKeepTableValue(t *testing.T) {
	ctx := t.Context()
	_, cat := newTestTable(t)
	tx := cat.snapshot().NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{"write.metadata.previous-versions-max": "50"}))
	_, err := tx.Commit(ctx)
	require.NoError(t, err)
	var logs bytes.Buffer
	logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})))
	c := newLoggedOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.previous-versions-max": "2",
		},
	}, logger)

	require.NoError(t, appendOne(t, ctx, c))
	c.maint.releasePass()
	require.NoError(t, appendOne(t, ctx, c))

	assert.Equal(t, "50", cat.meta.Properties()["write.metadata.previous-versions-max"])
	assert.Equal(t, 1, strings.Count(logs.String(), "keeping the table's values"),
		"one warning per table, got:\n%s", logs.String())
}

// TestTablePropertiesNothingToStage: a table that already has every
// configured key gets no maintenance commit.
func TestTablePropertiesNothingToStage(t *testing.T) {
	ctx := t.Context()
	_, mem := newTestTable(t)
	tx := mem.snapshot().NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{"write.metadata.previous-versions-max": "2"}))
	_, err := tx.Commit(ctx)
	require.NoError(t, err)
	cat := &prohibitingCatalog{memCatalog: mem}
	c := newOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.previous-versions-max": "2",
		},
	})

	require.NoError(t, appendOne(t, ctx, c))

	assert.Equal(t, 1, cat.commits, "only the data commit reaches the catalog")
}

// TestTablePropertiesProhibitedKeyLearned: a catalog that refuses one
// configured key, and names it, gets that key once. The other keys land at
// the next pass.
func TestTablePropertiesProhibitedKeyLearned(t *testing.T) {
	ctx := t.Context()
	_, mem := newTestTable(t)
	cat := &prohibitingCatalog{memCatalog: mem, prohibited: []string{"write.metadata.previous-versions-max"}}
	c := newOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.delete-after-commit.enabled": "true",
			"write.metadata.previous-versions-max":       "2",
		},
	})

	for range 3 {
		require.NoError(t, appendOne(t, ctx, c))
		c.maint.releasePass()
	}

	props := cat.meta.Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.NotContains(t, props, "write.metadata.previous-versions-max")
	assert.Equal(t, 1, cat.rejections, "a learned key is not sent again")
}

// TestTablePropertiesStagingErrorNamesKeys: when the keys cannot be staged,
// the warning names them. format-version can reach the committer only from a
// CommitConfig built in code, because startup rejects it, and iceberg-go
// refuses to stage it.
func TestTablePropertiesStagingErrorNamesKeys(t *testing.T) {
	ctx := t.Context()
	_, cat := newTestTable(t)
	var logs lockedBuffer
	c := newLoggedOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"format-version": "2",
		},
	}, capturedLogger(&logs))

	require.NoError(t, appendOne(t, ctx, c))

	assert.Contains(t, logs.String(), "Could not set table properties [format-version] on")
}

// TestTablePropertiesValueCaseIgnored: a value that differs only in case,
// such as "TRUE" written by another engine, is not a difference, so nothing
// is logged.
func TestTablePropertiesValueCaseIgnored(t *testing.T) {
	ctx := t.Context()
	_, cat := newTestTable(t)
	tx := cat.snapshot().NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{"write.metadata.delete-after-commit.enabled": "TRUE"}))
	_, err := tx.Commit(ctx)
	require.NoError(t, err)
	var logs lockedBuffer
	c := newLoggedOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.delete-after-commit.enabled": "true",
		},
	}, capturedLogger(&logs))

	require.NoError(t, appendOne(t, ctx, c))

	assert.NotContains(t, logs.String(), "keeping the table's values")
}
