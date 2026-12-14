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
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/iceberg/catalogx"
	"github.com/redpanda-data/connect/v4/internal/impl/iceberg/icebergx"
)

// These tests drive Router.Route against the iceberg-go hadoop catalog in a
// temporary directory. They pin the recovery paths of writeWithRetry and the
// per-table state the Router keeps across writer generations, which before
// had tests only against a catalog server in docker.

const (
	recoveryNamespace = "db"
	recoveryTable     = "events"
)

var recoveryIdent = table.Identifier{recoveryNamespace, recoveryTable}

// hadoopTestCatalog is a hadoop catalog in a temporary directory with fault
// injection and call counts. The Router sends all catalog calls to it.
// Commits that a table makes on its own catalog (for example schema updates)
// go to the embedded hadoop catalog directly and are not counted.
type hadoopTestCatalog struct {
	*hadoop.Catalog

	mu sync.Mutex
	// loadErrs is returned by the next LoadTable calls, one per call. An
	// error stays in place when failLoads is set.
	loadErrs  []error
	failLoads bool
	loads     int
	// restLoadErrors makes LoadTable report a missing namespace with
	// catalog.ErrNoSuchNamespace, as REST catalogs do. The hadoop catalog
	// reports catalog.ErrNoSuchTable, which takes the Router through
	// createTable first.
	restLoadErrors bool
	// prohibited are table property keys that CommitTable and CreateTable
	// reject with the Unity Catalog error, like prohibitingCatalog.
	prohibited []string
	rejections int
	// createRejections counts the CreateTable calls rejected for a
	// prohibited key.
	createRejections int
}

func newHadoopTestCatalog(t *testing.T) *hadoopTestCatalog {
	t.Helper()
	h, err := hadoop.NewCatalog("test", t.TempDir(), nil)
	require.NoError(t, err)
	return &hadoopTestCatalog{Catalog: h}
}

func (c *hadoopTestCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	c.mu.Lock()
	c.loads++
	if len(c.loadErrs) > 0 {
		err := c.loadErrs[0]
		if !c.failLoads {
			c.loadErrs = c.loadErrs[1:]
		}
		c.mu.Unlock()
		return nil, err
	}
	restLoadErrors := c.restLoadErrors
	c.mu.Unlock()
	if restLoadErrors {
		exists, err := c.CheckNamespaceExists(ctx, catalog.NamespaceFromIdent(ident))
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, catalog.ErrNoSuchNamespace
		}
	}
	return c.Catalog.LoadTable(ctx, ident)
}

func (c *hadoopTestCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	c.mu.Lock()
	var offending []string
	for _, u := range updates {
		if u.Action() != table.UpdateSetProperties {
			continue
		}
		props := updatePropertyKeys(u)
		for _, k := range c.prohibited {
			if _, ok := props[k]; ok {
				offending = append(offending, k)
			}
		}
	}
	if len(offending) > 0 {
		c.rejections++
		c.mu.Unlock()
		return nil, "", liveUCProhibitedKeysError(offending...)
	}
	c.mu.Unlock()
	return c.Catalog.CommitTable(ctx, ident, reqs, updates)
}

func (c *hadoopTestCatalog) loadCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loads
}

func (c *hadoopTestCatalog) rejectionCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rejections
}

// createTable creates the test table directly in the hadoop catalog. The
// timestamp encoding is pinned, as createTable in the Router does, so writer
// creation does not probe data files.
func (c *hadoopTestCatalog) createTable(t *testing.T, fields ...iceberg.NestedField) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, c.CreateNamespace(ctx, table.Identifier{recoveryNamespace}, nil))
	_, err := c.CreateTable(ctx, recoveryIdent, iceberg.NewSchema(0, fields...),
		catalog.WithProperties(iceberg.Properties{
			icebergx.TimestampEncodingProperty: icebergx.TimestampEncodingSpec.String(),
		}))
	require.NoError(t, err)
}

// current loads the test table without the fault injection.
func (c *hadoopTestCatalog) current(t *testing.T) *table.Table {
	t.Helper()
	tbl, err := c.Catalog.LoadTable(t.Context(), recoveryIdent)
	require.NoError(t, err)
	return tbl
}

// newHadoopRouter returns a Router for db.events whose catalog clients use cat.
func newHadoopRouter(t *testing.T, cat *hadoopTestCatalog, schemaEvolution bool, rowOp RowOpConfig) *Router {
	t.Helper()
	ns, err := service.NewInterpolatedString(recoveryNamespace)
	require.NoError(t, err)
	tbl, err := service.NewInterpolatedString(recoveryTable)
	require.NoError(t, err)
	r := NewRouter(catalogx.Config{}, ns, tbl, true, SchemaEvolutionConfig{Enabled: schemaEvolution},
		CommitConfig{MaxRetries: 3}, rowOp, nil, service.MockResources().Logger())
	r.loadCatalog = func(context.Context) (catalog.Catalog, error) { return cat, nil }
	t.Cleanup(r.Close)
	return r
}

func recoveryBatch(docs ...string) service.MessageBatch {
	batch := make(service.MessageBatch, len(docs))
	for i, doc := range docs {
		batch[i] = service.NewMessage([]byte(doc))
	}
	return batch
}

func TestRouterCreatesMissingNamespaceAndTable(t *testing.T) {
	for _, tc := range []struct {
		name           string
		restLoadErrors bool
	}{
		{name: "load reports missing namespace", restLoadErrors: true},
		{name: "load reports missing table", restLoadErrors: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat := newHadoopTestCatalog(t)
			cat.restLoadErrors = tc.restLoadErrors
			r := newHadoopRouter(t, cat, true, RowOpConfig{})

			require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1,"payload":"a"}`, `{"id":2,"payload":"b"}`)))

			exists, err := cat.CheckNamespaceExists(t.Context(), table.Identifier{recoveryNamespace})
			require.NoError(t, err)
			assert.True(t, exists, "the namespace must be created")
			tbl := cat.current(t)
			for _, name := range []string{"id", "payload"} {
				_, ok := tbl.Schema().FindFieldByName(name)
				assert.True(t, ok, "the schema of the new table must have field %q from the first message", name)
			}
			assert.Equal(t, 2, countTableRows(t, t.Context(), tbl))
		})
	}
}

func TestRouterCreatesMissingTable(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	require.NoError(t, cat.CreateNamespace(t.Context(), table.Identifier{recoveryNamespace}, nil))
	r := newHadoopRouter(t, cat, true, RowOpConfig{})

	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1,"payload":"a"}`)))

	tbl := cat.current(t)
	assert.Equal(t, icebergx.TimestampEncodingSpec.String(), tbl.Properties()[icebergx.TimestampEncodingProperty],
		"a table the output creates must pin the spec timestamp encoding")
	assert.Equal(t, 1, countTableRows(t, t.Context(), tbl))
}

func TestRouterAddsColumnForNewField(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	r := newHadoopRouter(t, cat, true, RowOpConfig{})
	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1,"payload":"a"}`)))

	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":2,"payload":"b","extra":"x"}`)))

	tbl := cat.current(t)
	field, ok := tbl.Schema().FindFieldByName("extra")
	require.True(t, ok, "the new field must be added as a column")
	assert.False(t, field.Required, "an added column must be optional")
	assert.Equal(t, 2, countTableRows(t, t.Context(), tbl))
}

func TestRouterMakesRequiredColumnOptional(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	cat.createTable(t,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	r := newHadoopRouter(t, cat, true, RowOpConfig{})

	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1,"name":null}`)))

	tbl := cat.current(t)
	field, ok := tbl.Schema().FindFieldByName("name")
	require.True(t, ok)
	assert.False(t, field.Required, "a null in a required column must make the column optional")
	assert.Equal(t, 1, countTableRows(t, t.Context(), tbl))
}

func TestRouterSchemaEvolutionOffLeavesTableUnchanged(t *testing.T) {
	t.Run("new field", func(t *testing.T) {
		cat := newHadoopTestCatalog(t)
		cat.createTable(t, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64})
		before := cat.current(t).Schema()
		r := newHadoopRouter(t, cat, false, RowOpConfig{})

		var schemaErr *BatchSchemaEvolutionError
		require.ErrorAs(t, r.Route(t.Context(), recoveryBatch(`{"id":1,"extra":"x"}`)), &schemaErr)

		tbl := cat.current(t)
		assert.True(t, before.Equals(tbl.Schema()), "the schema must not change, got %s", tbl.Schema())
		assert.Nil(t, tbl.CurrentSnapshot(), "no data may be committed")
	})

	t.Run("missing namespace", func(t *testing.T) {
		cat := newHadoopTestCatalog(t)
		r := newHadoopRouter(t, cat, false, RowOpConfig{})

		// The hadoop catalog reports a missing namespace as a missing table.
		require.ErrorIs(t, r.Route(t.Context(), recoveryBatch(`{"id":1}`)), catalog.ErrNoSuchTable)

		exists, err := cat.CheckNamespaceExists(t.Context(), table.Identifier{recoveryNamespace})
		require.NoError(t, err)
		assert.False(t, exists, "the namespace must not be created")
	})
}

func TestRouterRetriesTransientErrorOnce(t *testing.T) {
	t.Run("recovers", func(t *testing.T) {
		cat := newHadoopTestCatalog(t)
		cat.createTable(t, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64})
		cat.loadErrs = []error{errors.New("connection reset")}
		r := newHadoopRouter(t, cat, false, RowOpConfig{})

		require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"id":1}`)))

		// A load count does not show this: a write without the error also
		// loads the table more than one time.
		assert.Empty(t, cat.loadErrs, "the first load must get the injected error")
		assert.Equal(t, 1, countTableRows(t, t.Context(), cat.current(t)))
	})

	t.Run("gives up", func(t *testing.T) {
		cat := newHadoopTestCatalog(t)
		cat.createTable(t, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64})
		cat.loadErrs = []error{errors.New("connection reset")}
		cat.failLoads = true
		r := newHadoopRouter(t, cat, false, RowOpConfig{})

		require.ErrorContains(t, r.Route(t.Context(), recoveryBatch(`{"id":1}`)), "connection reset")

		assert.Equal(t, 2, cat.loadCount(), "a transient error must get exactly one retry")
	})
}

// TestRouterConcurrentWritesShareOneWriter sends concurrent batches to a table
// that has no writer yet. They must share one writer: each extra writer would
// load the table again. Run it with -race.
//
// It does not reliably catch a missing re-check of entry.writer after doWrite
// takes the write lock. That bug needs a second goroutine to see no writer in
// the short time between the first goroutine's RUnlock and Lock, and this test
// did not hit that in 30 runs with 256 goroutines.
func TestRouterConcurrentWritesShareOneWriter(t *testing.T) {
	const writers = 16

	newCatalog := func(t *testing.T) *hadoopTestCatalog {
		cat := newHadoopTestCatalog(t)
		cat.createTable(t, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64})
		return cat
	}

	// The loads of one writer creation and one write, measured the same way.
	single := newCatalog(t)
	require.NoError(t, newHadoopRouter(t, single, false, RowOpConfig{}).Route(t.Context(), recoveryBatch(`{"id":0}`)))
	loadsForOneWriter := single.loadCount()

	cat := newCatalog(t)
	r := newHadoopRouter(t, cat, false, RowOpConfig{})
	start := make(chan struct{})
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			<-start
			errs <- r.Route(t.Context(), recoveryBatch(`{"id":1}`))
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	assert.Equal(t, loadsForOneWriter, cat.loadCount(), "concurrent writes must create one writer")
	assert.Equal(t, writers, countTableRows(t, t.Context(), cat.current(t)))
}

// TestRouterKeepsLearnedProhibitedKeysAcrossWriters checks that a property key
// that the catalog rejected one time stays stripped after the Router creates a
// new writer for the table. Without that, each writer generation costs one
// rejected commit.
func TestRouterKeepsLearnedProhibitedKeysAcrossWriters(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	cat.createTable(t,
		iceberg.NestedField{ID: 1, Name: "key", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.PrimitiveTypes.String},
	)
	cat.prohibited = []string{"schema.name-mapping.default"}
	upsert, err := service.NewInterpolatedString(string(rowOpUpsert))
	require.NoError(t, err)
	r := newHadoopRouter(t, cat, true, RowOpConfig{
		Operation:        upsert,
		IdentifierFields: []string{"key"},
		MergeStrategy:    mergeStrategyCOW,
	})

	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"key":"a","payload":"one"}`)))
	require.Equal(t, 1, cat.rejectionCount(), "precondition: the first commit learns the prohibited key")

	// The new field makes the Router evolve the schema and create a new
	// writer and committer.
	require.NoError(t, r.Route(t.Context(), recoveryBatch(`{"key":"b","payload":"two","extra":"x"}`)))

	assert.Equal(t, 1, cat.rejectionCount(), "a new writer must strip the learned key on its first commit")
	_, ok := cat.current(t).Schema().FindFieldByName("extra")
	require.True(t, ok, "precondition: the second batch evolved the schema")
	assert.Equal(t, 2, countTableRows(t, t.Context(), cat.current(t)))
}

// TestRouterFailedTableFailsOnlyItsMessages sends one batch to two tables,
// where writes to one table always fail. The error must mark only the
// messages of the failed table. If it marks the whole batch, the input sends
// the whole batch again, and the other table writes its rows a second time.
// The failed table comes first in the batch, so it is written first, and the
// other table must still get its rows.
func TestRouterFailedTableFailsOnlyItsMessages(t *testing.T) {
	cat := newHadoopTestCatalog(t)
	cat.createTable(t, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64})
	ns, err := service.NewInterpolatedString(recoveryNamespace)
	require.NoError(t, err)
	tbl, err := service.NewInterpolatedString(`${! meta("table") }`)
	require.NoError(t, err)
	// Schema evolution is off, so writes to the missing table "missing"
	// always fail.
	r := NewRouter(catalogx.Config{}, ns, tbl, true, SchemaEvolutionConfig{},
		CommitConfig{MaxRetries: 3}, RowOpConfig{}, nil, service.MockResources().Logger())
	r.loadCatalog = func(context.Context) (catalog.Catalog, error) { return cat, nil }
	t.Cleanup(r.Close)

	batch := recoveryBatch(`{"id":1}`, `{"id":2}`, `{"id":3}`)
	batch[0].MetaSetMut("table", "missing")
	batch[1].MetaSetMut("table", recoveryTable)
	batch[2].MetaSetMut("table", recoveryTable)
	indexer := batch.Index()

	err = r.Route(t.Context(), batch)

	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	var failed []int
	batchErr.WalkMessagesIndexedBy(indexer, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed = append(failed, i)
		}
		return true
	})
	assert.Equal(t, []int{0}, failed)
	assert.Equal(t, 2, countTableRows(t, t.Context(), cat.current(t)))
}

// TestRouterCancelledContextKeepsWriters sends a batch for two tables with a
// cancelled context. A failed write closes the writer of its table, so the
// Router must not write the other tables after the context is done: they
// would fail too, and lose their cached writers for nothing.
func TestRouterCancelledContextKeepsWriters(t *testing.T) {
	const other = "other"
	cat := newHadoopTestCatalog(t)
	cat.createTable(t, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64})
	_, err := cat.CreateTable(t.Context(), table.Identifier{recoveryNamespace, other},
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64}),
		catalog.WithProperties(iceberg.Properties{
			icebergx.TimestampEncodingProperty: icebergx.TimestampEncodingSpec.String(),
		}))
	require.NoError(t, err)
	ns, err := service.NewInterpolatedString(recoveryNamespace)
	require.NoError(t, err)
	tbl, err := service.NewInterpolatedString(`${! meta("table") }`)
	require.NoError(t, err)
	r := NewRouter(catalogx.Config{}, ns, tbl, true, SchemaEvolutionConfig{},
		CommitConfig{MaxRetries: 3}, RowOpConfig{}, nil, service.MockResources().Logger())
	r.loadCatalog = func(context.Context) (catalog.Catalog, error) { return cat, nil }
	t.Cleanup(r.Close)

	newBatch := func(tables ...string) service.MessageBatch {
		batch := make(service.MessageBatch, len(tables))
		for i, name := range tables {
			batch[i] = service.NewMessage([]byte(`{"id":1}`))
			batch[i].MetaSetMut("table", name)
		}
		return batch
	}
	// loadsToWriteOther are the loads of one write to table "other".
	loadsToWriteOther := func(t *testing.T) int {
		t.Helper()
		before := cat.loadCount()
		require.NoError(t, r.Route(t.Context(), newBatch(other)))
		return cat.loadCount() - before
	}
	require.NoError(t, r.Route(t.Context(), newBatch(recoveryTable, other)))
	withCachedWriter := loadsToWriteOther(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, r.Route(ctx, newBatch(recoveryTable, other)), context.Canceled)

	assert.Equal(t, withCachedWriter, loadsToWriteOther(t), "table %q must keep its cached writer", other)
}
