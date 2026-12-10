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
	"errors"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
			name: "manifest merge key with the field at its default",
			yaml: `
table_properties:
  commit.manifest-merge.enabled: "false"
`,
			want: iceberg.Properties{
				"commit.manifest-merge.enabled": "false",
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
		{
			name: "empty key",
			yaml: `
table_properties:
  "": x
`,
			wantErr: "table_properties: empty key",
		},
		{
			name: "manifest merge key with the field set to true",
			yaml: `
commit:
  manifest_merge_enabled: true
table_properties:
  commit.manifest-merge.enabled: "true"
`,
			wantErr: "table_properties: key \"commit.manifest-merge.enabled\" conflicts with commit.manifest_merge_enabled: true, set only one of them",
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
			commitCfg, err := parseCommitConfig(conf)
			require.NoError(t, err)

			got, err := parseTableProperties(conf, commitCfg)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestLearnProhibitedCreateKeys pins which keys a rejected create teaches.
// Configured keys can have any shape, so a key without a dot must be learned
// too. Keys that were not configured must not be learned.
func TestLearnProhibitedCreateKeys(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		configured iceberg.Properties
		want       []string
	}{
		{
			name: "dotted key",
			err:  liveUCProhibitedKeysError("write.metadata.previous-versions-max"),
			configured: iceberg.Properties{
				"write.metadata.previous-versions-max": "2",
			},
			want: []string{"write.metadata.previous-versions-max"},
		},
		{
			name: "key without a dot",
			err:  liveUCProhibitedKeysError("owner"),
			configured: iceberg.Properties{
				"owner": "etl",
			},
			want: []string{"owner"},
		},
		{
			name: "dotted key after a key without a dot",
			err:  liveUCProhibitedKeysError("owner", "write.metadata.previous-versions-max"),
			configured: iceberg.Properties{
				"owner":                                "etl",
				"write.metadata.previous-versions-max": "2",
			},
			want: []string{"owner", "write.metadata.previous-versions-max"},
		},
		{
			name: "list followed by prose",
			err:  errors.New("Table properties contain prohibited keys: owner. Remove them, then retry."),
			configured: iceberg.Properties{
				"owner":  "etl",
				"Remove": "x",
			},
			want: []string{"owner"},
		},
		{
			name: "key that was not configured",
			err:  liveUCProhibitedKeysError("redpanda-connect.timestamp-encoding"),
			configured: iceberg.Properties{
				"owner": "etl",
			},
			want: nil,
		},
		{
			name: "rejection that names no keys",
			err:  errors.New("bad request"),
			configured: iceberg.Properties{
				"owner": "etl",
			},
			want: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := learnProhibitedCreateKeys(tc.err, tc.configured, newProhibitedKeySet())
			assert.Equal(t, tc.want, got)
		})
	}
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

// TestRouterCreatesTableWithoutProhibitedTableProperty: a catalog that
// refuses a configured key at table creation, and names it, still gets the
// table. The key is learned for the table, so the committers do not send it.
func TestRouterCreatesTableWithoutProhibitedTableProperty(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	cat.prohibited = []string{"write.metadata.previous-versions-max"}
	r := newHadoopRouter(t, cat, true, RowOpConfig{})
	r.commitCfg.TableProperties = iceberg.Properties{
		"write.metadata.delete-after-commit.enabled": "true",
		"write.metadata.previous-versions-max":       "2",
	}

	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1}`)))

	props := cat.current(t).Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.NotContains(t, props, "write.metadata.previous-versions-max")
	assert.Equal(t, 1, cat.createRejectionCount())
	entry := r.getOrCreateEntry(tableKey{namespace: recoveryNamespace, table: recoveryTable})
	assert.True(t, entry.prohibitedProps.has("write.metadata.previous-versions-max"))
	assert.Equal(t, 1, countTableRows(t, t.Context(), cat.current(t)))
}

// TestRouterCreateFailsWhenRejectionNamesNoConfiguredKey: a create rejection
// that names only keys the output did not configure is returned, not retried.
func TestRouterCreateFailsWhenRejectionNamesNoConfiguredKey(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	cat.prohibited = []string{icebergx.TimestampEncodingProperty}
	r := newHadoopRouter(t, cat, true, RowOpConfig{})
	r.commitCfg.TableProperties = iceberg.Properties{"write.metadata.previous-versions-max": "2"}

	require.Error(t, r.Route(t.Context(), recoveryBatch(`{"id":1}`)))

	assert.Equal(t, 1, cat.createRejectionCount(), "the create is not retried")

	_, err := cat.Catalog.LoadTable(t.Context(), recoveryIdent)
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
