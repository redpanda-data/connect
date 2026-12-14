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
	"slices"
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

// TestDiffTableProperties pins which configured keys the maintenance pass
// stages on an existing table and which it reports as kept table values.
func TestDiffTableProperties(t *testing.T) {
	cases := []struct {
		name           string
		want           iceberg.Properties
		have           iceberg.Properties
		stripped       []string
		wantMissing    iceberg.Properties
		wantMismatched []string
	}{
		{
			name: "key absent from the table",
			want: iceberg.Properties{
				"write.metadata.previous-versions-max": "2",
			},
			have: iceberg.Properties{},
			wantMissing: iceberg.Properties{
				"write.metadata.previous-versions-max": "2",
			},
		},
		{
			name: "same value",
			want: iceberg.Properties{
				"write.metadata.previous-versions-max": "2",
			},
			have: iceberg.Properties{
				"write.metadata.previous-versions-max": "2",
			},
			wantMissing: iceberg.Properties{},
		},
		{
			name: "value differs only in case",
			want: iceberg.Properties{
				"write.metadata.delete-after-commit.enabled": "true",
			},
			have: iceberg.Properties{
				"write.metadata.delete-after-commit.enabled": "TRUE",
			},
			wantMissing: iceberg.Properties{},
		},
		{
			name: "value differs",
			want: iceberg.Properties{
				"write.metadata.previous-versions-max": "2",
			},
			have: iceberg.Properties{
				"write.metadata.previous-versions-max": "50",
			},
			wantMissing: iceberg.Properties{},
			wantMismatched: []string{
				"write.metadata.previous-versions-max",
			},
		},
		{
			name: "stripped key absent from the table",
			want: iceberg.Properties{
				"commit.manifest-merge.enabled": "true",
			},
			have: iceberg.Properties{},
			stripped: []string{
				"commit.manifest-merge.enabled",
			},
			wantMissing: iceberg.Properties{},
		},
		{
			name: "stripped key with another table value",
			want: iceberg.Properties{
				"commit.manifest-merge.enabled": "true",
			},
			have: iceberg.Properties{
				"commit.manifest-merge.enabled": "false",
			},
			stripped: []string{
				"commit.manifest-merge.enabled",
			},
			wantMissing: iceberg.Properties{},
		},
		{
			name: "several mismatched keys are sorted",
			want: iceberg.Properties{
				"write.parquet.compression-codec":      "snappy",
				"write.metadata.previous-versions-max": "2",
				"history.expire.max-snapshot-age-ms":   "3600000",
			},
			have: iceberg.Properties{
				"write.parquet.compression-codec":      "zstd",
				"write.metadata.previous-versions-max": "50",
				"history.expire.max-snapshot-age-ms":   "60000",
			},
			wantMissing: iceberg.Properties{},
			wantMismatched: []string{
				"history.expire.max-snapshot-age-ms",
				"write.metadata.previous-versions-max",
				"write.parquet.compression-codec",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			skip := func(k string) bool { return slices.Contains(tc.stripped, k) }
			missing, mismatched := diffTableProperties(tc.want, tc.have, skip)
			assert.Equal(t, tc.wantMissing, missing)
			assert.Equal(t, tc.wantMismatched, mismatched)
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

// setByAnotherTool commits props on the table as another writer would, before
// the output under test starts.
func setByAnotherTool(t *testing.T, cat *memCatalog, props iceberg.Properties) {
	t.Helper()
	tx := cat.snapshot().NewTransaction()
	require.NoError(t, tx.SetProperties(props))
	_, err := tx.Commit(t.Context())
	require.NoError(t, err)
}

// commitAndMaintain makes passes data commits on c. Each one runs a
// maintenance pass, because the pass interval is released after each commit.
func commitAndMaintain(t *testing.T, c *committer, passes int) {
	t.Helper()
	for range passes {
		require.NoError(t, appendOne(t, t.Context(), c))
		c.maint.releasePass()
	}
}

// TestTablePropertiesSetOnExistingTable: the maintenance pass writes the
// configured keys that an existing table does not have, and logs them once.
func TestTablePropertiesSetOnExistingTable(t *testing.T) {
	_, cat := newTestTable(t)
	var logs lockedBuffer
	c := newLoggedOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.delete-after-commit.enabled": "true",
			"write.metadata.previous-versions-max":       "2",
		},
	}, capturedLogger(&logs))

	commitAndMaintain(t, c, 2)

	props := cat.meta.Properties()
	assert.Equal(t, "true", props["write.metadata.delete-after-commit.enabled"])
	assert.Equal(t, "2", props["write.metadata.previous-versions-max"])
	assert.Equal(t, 1, strings.Count(logs.String(), "Setting table properties [write.metadata.delete-after-commit.enabled write.metadata.previous-versions-max] on"),
		"one line for the commit that sets the keys, got:\n%s", logs.String())
}

// TestTablePropertiesKeepTableValue: a key that the table already has keeps
// the table's value, and the mismatch is logged once per table.
func TestTablePropertiesKeepTableValue(t *testing.T) {
	_, cat := newTestTable(t)
	setByAnotherTool(t, cat, iceberg.Properties{"write.metadata.previous-versions-max": "50"})
	var logs lockedBuffer
	c := newLoggedOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.previous-versions-max": "2",
		},
	}, capturedLogger(&logs))

	commitAndMaintain(t, c, 2)

	assert.Equal(t, "50", cat.meta.Properties()["write.metadata.previous-versions-max"])
	assert.Equal(t, 1, strings.Count(logs.String(), "keeping the table's values"),
		"one warning per table, got:\n%s", logs.String())
}

// TestTablePropertiesNothingToStage: a table that already has every
// configured key gets no maintenance commit.
func TestTablePropertiesNothingToStage(t *testing.T) {
	_, mem := newTestTable(t)
	setByAnotherTool(t, mem, iceberg.Properties{"write.metadata.previous-versions-max": "2"})
	cat := &prohibitingCatalog{memCatalog: mem}
	c := newOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.previous-versions-max": "2",
		},
	})

	commitAndMaintain(t, c, 1)

	assert.Equal(t, 1, cat.commits, "only the data commit reaches the catalog")
}

// TestTablePropertiesRefusedKeyRetried: a catalog that refuses one configured
// key fails the property commit, so no key lands, and the data commits are not
// affected. The key is not learned: the next pass sends it again, until the
// user removes it from table_properties.
func TestTablePropertiesRefusedKeyRetried(t *testing.T) {
	_, mem := newTestTable(t)
	cat := &prohibitingCatalog{memCatalog: mem, prohibited: []string{"write.metadata.previous-versions-max"}}
	c := newOutcomeCommitter(t, cat, cat.snapshot, CommitConfig{
		MaxRetries: 1,
		TableProperties: iceberg.Properties{
			"write.metadata.delete-after-commit.enabled": "true",
			"write.metadata.previous-versions-max":       "2",
		},
	})

	const passes = 2
	commitAndMaintain(t, c, passes)

	assert.Len(t, cat.meta.Snapshots(), passes, "every data commit lands")
	props := cat.meta.Properties()
	assert.NotContains(t, props, "write.metadata.delete-after-commit.enabled")
	assert.NotContains(t, props, "write.metadata.previous-versions-max")
	assert.Equal(t, passes, cat.rejections, "each pass sends the refused key again")
	assert.False(t, c.stripper.strip.has("write.metadata.previous-versions-max"))
}
