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
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	// Registers the standard Bloblang methods (parse_duration) that the
	// commit field lint rules use.
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
)

// memCatalog is a minimal in-memory table.CatalogIO used to drive transaction
// commits without standing up a real catalog. It mirrors the pattern used in
// iceberg-go's own table_test.go.
type memCatalog struct {
	meta             table.Metadata
	metadataLocation string
	ident            table.Identifier
	location         string
}

func (m *memCatalog) LoadTable(context.Context, table.Identifier) (*table.Table, error) {
	return m.snapshot(), nil
}

func (m *memCatalog) CommitTable(_ context.Context, _ table.Identifier, _ []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	meta, err := table.UpdateTableMetadata(m.meta, updates, "")
	if err != nil {
		return nil, "", err
	}
	m.meta = meta
	return meta, m.metadataLocation, nil
}

func (m *memCatalog) snapshot() *table.Table { return tableBoundTo(m, m) }

// tableBoundTo returns a LocalFS-backed table handle over mem's current
// metadata whose commits go to cat: mem itself, or a wrapper around it whose
// CommitTable must see every commit (scriptedCatalog, flakyCatalog, ...).
func tableBoundTo(mem *memCatalog, cat table.CatalogIO) *table.Table {
	return table.New(mem.ident, mem.meta, mem.metadataLocation,
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
}

// newTestTable creates an iceberg table backed by an in-memory catalog and the
// local filesystem under tb.TempDir().
func newTestTable(tb testing.TB) (*table.Table, *memCatalog) {
	tb.Helper()
	location := filepath.ToSlash(tb.TempDir())

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: false},
	)

	meta, err := table.NewMetadata(sc, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		location, iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(tb, err)

	cat := &memCatalog{
		meta:             meta,
		metadataLocation: fmt.Sprintf("%s/metadata/00001-%s.metadata.json", location, uuid.New()),
		ident:            table.Identifier{"default", "t"},
		location:         location,
	}
	return cat.snapshot(), cat
}

// synthDataFile builds a DataFile referencing path. The path need not exist on
// disk — AddDataFiles validates metadata only.
func synthDataFile(tb testing.TB, spec iceberg.PartitionSpec, path string) iceberg.DataFile {
	tb.Helper()
	b, err := iceberg.NewDataFileBuilder(
		spec,
		iceberg.EntryContentData,
		path,
		iceberg.ParquetFile,
		nil, nil, nil,
		1, 256,
	)
	require.NoError(tb, err)
	return b.Build()
}

// seedTable commits `count` separate single-file snapshots, approximating a
// table that has accumulated many manifests from many small writes. The
// committed paths each carry a fresh uuid, so they do not collide with any
// later "real" commit by the unit under test. Returns the latest table handle.
func seedTable(tb testing.TB, ctx context.Context, tbl *table.Table, count int) *table.Table {
	tb.Helper()
	for range count {
		df := synthDataFile(tb, tbl.Spec(),
			fmt.Sprintf("%s/data/seed-%s.parquet", tbl.Location(), uuid.New()))
		tx := tbl.NewTransaction()
		require.NoError(tb, tx.AddDataFiles(ctx, []iceberg.DataFile{df}, nil,
			table.WithoutAutoNameMapping(), table.WithoutDuplicateCheck()))
		next, err := tx.Commit(ctx)
		require.NoError(tb, err)
		tbl = next
	}
	return tbl
}

// TestCommitterSkipsDuplicateCheck pins the T6692 fix: the committer must
// bypass iceberg-go's default duplicate-path check on AddDataFiles. That check
// is an O(snapshot) scan of every manifest entry and dominated the commit hot
// path for Comcast. The writer already guarantees per-file path uniqueness via
// uuid stamping (writer.go), so the check is redundant.
//
// Behavioural assertion: committing a path that already exists in the table
// succeeds. Without the fix, AddDataFiles returns
// "cannot add files that are already referenced by table" and Commit fails.
func TestCommitterSkipsDuplicateCheck(t *testing.T) {
	ctx := t.Context()
	tbl, cat := newTestTable(t)

	tbl = seedTable(t, ctx, tbl, 1)

	logger := service.MockResources().Logger()
	c, err := NewCommitter(tbl, cat, CommitConfig{
		ManifestMergeEnabled: false,
		MaxRetries:           1,
	}, func(context.Context) (*table.Table, error) { return cat.snapshot(), nil }, logger)
	require.NoError(t, err)
	defer c.Close()

	dupPath := fmt.Sprintf("%s/data/collision.parquet", tbl.Location())
	df1 := synthDataFile(t, tbl.Spec(), dupPath)
	require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df1}, SchemaID: c.currentSchemaID()}))

	// Second commit at the same path: only succeeds if the dup check is off.
	df2 := synthDataFile(t, tbl.Spec(), dupPath)
	require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df2}, SchemaID: c.currentSchemaID()}))
}

// TestNewCommitterRejectsNilReloadTable pins the constructor guard:
// commitLocked dereferences reloadTable on every failure branch, so a nil one
// must be rejected at construction with a clear error instead of panicking
// mid-commit.
func TestNewCommitterRejectsNilReloadTable(t *testing.T) {
	tbl, cat := newTestTable(t)
	_, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: 1}, nil, service.MockResources().Logger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "reloadTable must not be nil")
}

// commitOutcome scripts how scriptedCatalog handles a single CommitTable call.
type commitOutcome int

const (
	commitSucceed             commitOutcome = iota // apply the update and report success
	commitLandThenFail                             // apply the update but report ErrCommitFailed (lost/ambiguous ack)
	commitConflict                                 // do NOT apply the update and report ErrCommitFailed (clean 409)
	commitLandThenUnknown                          // apply the update but report ErrCommitStateUnknown (landed, ambiguous 5xx)
	commitUnknownNoLand                            // do NOT apply the update and report ErrCommitStateUnknown (5xx before applying)
	commitLandThenServerError                      // apply the update but report a NON-sentinel ambiguous 5xx (rest.ErrServerError)
	commitBadRequest                               // do NOT apply the update and report rest.ErrBadRequest (definitive 400)
	commitLandThenDiverged                         // apply the update but report table.ErrCommitDiverged (definitive; does not wrap ErrCommitFailed)
	commitReservedKeyRejected                      // do NOT apply the update and report a 400 that names a reserved property key (fatal)
	commitNoSuchTable                              // do NOT apply the update and report catalog.ErrNoSuchTable (definitive 404)
	commitForbidden                                // do NOT apply the update and report rest.ErrForbidden (definitive 403)
)

// scriptedCatalog drives per-call CommitTable outcomes so tests can model the
// two ways a commit "fails" from the client's point of view: a genuine conflict
// where nothing landed, and a lost response where the write actually landed.
// Calls beyond the scripted outcomes succeed normally.
type scriptedCatalog struct {
	*memCatalog
	outcomes []commitOutcome
	calls    int
}

func (c *scriptedCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	outcome := commitSucceed
	if c.calls < len(c.outcomes) {
		outcome = c.outcomes[c.calls]
	}
	c.calls++

	var applies bool
	var retErr error
	switch outcome {
	case commitSucceed:
		applies, retErr = true, nil
	case commitLandThenFail:
		applies, retErr = true, rest.ErrCommitFailed
	case commitLandThenUnknown:
		applies, retErr = true, rest.ErrCommitStateUnknown
	case commitConflict:
		applies, retErr = false, rest.ErrCommitFailed
	case commitUnknownNoLand:
		applies, retErr = false, rest.ErrCommitStateUnknown
	case commitLandThenServerError:
		// iceberg-go maps only 500/502/503/504 to ErrCommitStateUnknown; other
		// 5xx surface as ErrServerError. Equally ambiguous, different sentinel.
		applies, retErr = true, fmt.Errorf("%w: internal error", rest.ErrServerError)
	case commitBadRequest:
		applies, retErr = false, fmt.Errorf("%w: rejected", rest.ErrBadRequest)
	case commitLandThenDiverged:
		// iceberg-go's refresh-and-replay gives ErrCommitDiverged after a 409.
		// When that 409 answered a re-sent request whose first send landed,
		// our own snapshot is the change that diverged the branch.
		applies, retErr = true, fmt.Errorf("%w: base snapshot is gone", table.ErrCommitDiverged)
	case commitReservedKeyRejected:
		applies, retErr = false, fmt.Errorf("%w: Table properties contain prohibited keys: %sx", rest.ErrBadRequest, reservedTablePropertyPrefix)
	case commitNoSuchTable:
		applies, retErr = false, fmt.Errorf("%w: table was dropped", catalog.ErrNoSuchTable)
	case commitForbidden:
		applies, retErr = false, fmt.Errorf("%w: principal lost access", rest.ErrForbidden)
	}

	if applies {
		if _, _, err := c.memCatalog.CommitTable(ctx, ident, reqs, updates); err != nil {
			return nil, "", err
		}
	}
	if retErr != nil {
		return nil, "", retErr
	}
	return c.meta, c.metadataLocation, nil
}

func (c *scriptedCatalog) snapshot() *table.Table { return tableBoundTo(c.memCatalog, c) }

// countDataFileRefs counts how many live data-file entries in the table's
// current snapshot reference path. A correctly committed file appears exactly
// once; a duplicate-registration bug shows up as two.
func countDataFileRefs(tb testing.TB, ctx context.Context, tbl *table.Table, path string) int {
	tb.Helper()
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return 0
	}
	fs, err := tbl.FS(ctx)
	require.NoError(tb, err)
	manifests, err := snap.Manifests(fs)
	require.NoError(tb, err)

	n := 0
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentData {
			continue
		}
		for entry, err := range m.Entries(fs, true) {
			require.NoError(tb, err)
			if entry.DataFile().FilePath() == path {
				n++
			}
		}
	}
	return n
}

// countSnapshotsWithCommitID counts how many snapshots in the table's metadata
// carry the mutation idempotency token (commitIDProp) in their summary. Only the
// copy-on-write and merge-on-read mutation paths stamp it — plain appends and
// seed writes do not — so for an exactly-once mutation this is exactly 1. A
// duplicate-apply bug (a landed commit re-applied on retry) shows up as 2.
func countSnapshotsWithCommitID(tbl *table.Table) int {
	n := 0
	for _, s := range tbl.Metadata().Snapshots() {
		if s.Summary != nil && s.Summary.Properties[commitIDProp] != "" {
			n++
		}
	}
	return n
}

func newScriptedCommitter(tb testing.TB, outcomes ...commitOutcome) (*committer, *scriptedCatalog) {
	tb.Helper()
	_, mem := newTestTable(tb)
	cat := &scriptedCatalog{memCatalog: mem, outcomes: outcomes}
	logger := service.MockResources().Logger()
	c, err := NewCommitter(cat.snapshot(), cat, CommitConfig{MaxRetries: 3},
		func(context.Context) (*table.Table, error) { return cat.snapshot(), nil }, logger)
	require.NoError(tb, err)
	tb.Cleanup(c.Close)
	return c, cat
}

// TestCommitterRetryDoesNotDuplicateLandedFile is the regression test for the
// "conflicting sequence numbers" corruption: a commit attempt lands server-side
// but reports failure (a lost/ambiguous response), and connect's retry reloads
// the table — which now already references the file — then re-adds it with the
// duplicate check disabled. The file must end up registered exactly once.
func TestCommitterRetryDoesNotDuplicateLandedFile(t *testing.T) {
	ctx := t.Context()
	c, cat := newScriptedCommitter(t, commitLandThenFail)

	path := fmt.Sprintf("%s/data/landed.parquet", cat.location)
	df := synthDataFile(t, cat.snapshot().Spec(), path)
	require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}))

	require.Equal(t, 1, countDataFileRefs(t, ctx, cat.snapshot(), path),
		"a file that landed on the failed attempt must not be re-added by the retry")
}

// TestCommitterRetryReAddsOnGenuineConflict guards against the idempotency fix
// over-filtering: on a clean conflict nothing landed, so the retry MUST re-add
// the file. The file must end up committed exactly once (not dropped).
func TestCommitterRetryReAddsOnGenuineConflict(t *testing.T) {
	ctx := t.Context()
	c, cat := newScriptedCommitter(t, commitConflict)

	path := fmt.Sprintf("%s/data/retried.parquet", cat.location)
	df := synthDataFile(t, cat.snapshot().Spec(), path)
	require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}))

	require.Equal(t, 1, countDataFileRefs(t, ctx, cat.snapshot(), path),
		"a file that did not land must be re-added by the retry")
}

// TestCommitterRetriesUnknownStateAndDedupes covers the landed-but-ambiguous
// case (5xx/timeout -> ErrCommitStateUnknown): the append path must retry
// rather than surface an error, and the dedupe must keep the landed file
// registered exactly once. Before ErrCommitStateUnknown was retried this
// Commit returned an error and the batch was redelivered under a new path.
func TestCommitterRetriesUnknownStateAndDedupes(t *testing.T) {
	ctx := t.Context()
	c, cat := newScriptedCommitter(t, commitLandThenUnknown)

	path := fmt.Sprintf("%s/data/landed-unknown.parquet", cat.location)
	df := synthDataFile(t, cat.snapshot().Spec(), path)
	require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}))

	require.Equal(t, 1, countDataFileRefs(t, ctx, cat.snapshot(), path),
		"a file that landed before an unknown-state response must be registered exactly once")
}

// TestCommitterRetriesUnknownStateWithoutLanding covers the other unknown-state
// branch: a 5xx before the write landed. The retry must still commit the file
// (exactly once), proving the unknown-state retry does not drop legitimate work.
func TestCommitterRetriesUnknownStateWithoutLanding(t *testing.T) {
	ctx := t.Context()
	c, cat := newScriptedCommitter(t, commitUnknownNoLand)

	path := fmt.Sprintf("%s/data/unknown-noland.parquet", cat.location)
	df := synthDataFile(t, cat.snapshot().Spec(), path)
	require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}))

	require.Equal(t, 1, countDataFileRefs(t, ctx, cat.snapshot(), path),
		"a file that did not land before an unknown-state response must be committed once on retry")
}

// errReloadUnavailable is a reload failure that says nothing about the table.
var errReloadUnavailable = errors.New("catalog reload unavailable")

// reloadFailingFirst returns a reload function whose first n calls fail with
// reloadErr and whose later calls return the catalog's current table. Commits
// run under the committer's lock and reload runs inside it, so a plain counter
// is safe.
func reloadFailingFirst(cat *scriptedCatalog, n int, reloadErr error) func(context.Context) (*table.Table, error) {
	calls := 0
	return func(context.Context) (*table.Table, error) {
		calls++
		if calls <= n {
			return nil, reloadErr
		}
		return cat.snapshot(), nil
	}
}

// TestCommitterDefinitiveFailureChecksForLandedCommit covers commit histories
// that end in a definitive error. A definitive error proves only that the LAST
// request did not apply. An earlier send of the same commit can still have
// landed, for example when a proxy re-sent the request and the re-sent request
// got the error. The commit must succeed when an earlier send landed. When the
// committer cannot see whether one landed, the error must carry
// rest.ErrCommitStateUnknown, so that no caller deletes files that a landed
// snapshot references.
func TestCommitterDefinitiveFailureChecksForLandedCommit(t *testing.T) {
	cases := []struct {
		name           string
		outcomes       []commitOutcome
		reloadFailures int
		reloadErr      error
		wantErr        bool
		wantUnknown    bool
		wantRefs       int
		wantOutcome    string
	}{
		{
			name:           "landed then diverged",
			outcomes:       []commitOutcome{commitLandThenDiverged},
			reloadFailures: 0,
			reloadErr:      nil,
			wantErr:        false,
			wantUnknown:    false,
			wantRefs:       1,
			wantOutcome:    "success",
		},
		{
			name:           "bad request and reload fails",
			outcomes:       []commitOutcome{commitBadRequest},
			reloadFailures: 1,
			reloadErr:      errReloadUnavailable,
			wantErr:        true,
			wantUnknown:    true,
			wantRefs:       0,
			wantOutcome:    "unknown_state",
		},
		{
			name:           "bad request and reload works",
			outcomes:       []commitOutcome{commitBadRequest},
			reloadFailures: 0,
			reloadErr:      nil,
			wantErr:        true,
			wantUnknown:    false,
			wantRefs:       0,
			wantOutcome:    "rejected",
		},
		{
			name:           "landed conflict then conflicts and every reload fails",
			outcomes:       []commitOutcome{commitLandThenFail, commitConflict, commitConflict},
			reloadFailures: 3,
			reloadErr:      errReloadUnavailable,
			wantErr:        true,
			wantUnknown:    true,
			wantRefs:       1,
			wantOutcome:    "unknown_state",
		},
		{
			name:           "landed conflict then reserved key rejection",
			outcomes:       []commitOutcome{commitLandThenFail, commitReservedKeyRejected},
			reloadFailures: 1,
			reloadErr:      errReloadUnavailable,
			wantErr:        false,
			wantUnknown:    false,
			wantRefs:       1,
			wantOutcome:    "success",
		},
		{
			name:           "conflicts and only the last reload works",
			outcomes:       []commitOutcome{commitConflict, commitConflict, commitConflict},
			reloadFailures: 2,
			reloadErr:      errReloadUnavailable,
			wantErr:        true,
			wantUnknown:    false,
			wantRefs:       0,
			wantOutcome:    "conflict",
		},
		{
			name:           "missing table on commit and reload",
			outcomes:       []commitOutcome{commitNoSuchTable},
			reloadFailures: 1,
			reloadErr:      fmt.Errorf("loading table: %w", catalog.ErrNoSuchTable),
			wantErr:        true,
			wantUnknown:    true,
			wantRefs:       0,
			wantOutcome:    "unknown_state",
		},
		{
			name:           "landed then diverged and reload says missing",
			outcomes:       []commitOutcome{commitLandThenDiverged},
			reloadFailures: 1,
			reloadErr:      fmt.Errorf("loading table: %w", catalog.ErrNoSuchTable),
			wantErr:        true,
			wantUnknown:    true,
			wantRefs:       1,
			wantOutcome:    "unknown_state",
		},
		{
			name:           "forbidden on commit and reload",
			outcomes:       []commitOutcome{commitForbidden},
			reloadFailures: 1,
			reloadErr:      fmt.Errorf("loading table: %w", rest.ErrForbidden),
			wantErr:        true,
			wantUnknown:    true,
			wantRefs:       0,
			wantOutcome:    "unknown_state",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			_, mem := newTestTable(t)
			cat := &scriptedCatalog{memCatalog: mem, outcomes: tc.outcomes}
			c, err := NewCommitter(cat.snapshot(), cat, CommitConfig{MaxRetries: 3}, reloadFailingFirst(cat, tc.reloadFailures, tc.reloadErr), service.MockResources().Logger())
			require.NoError(t, err)
			t.Cleanup(c.Close)
			m, rec := newRecordingOpMetrics(t)
			c.metrics = m

			path := fmt.Sprintf("%s/data/definitive.parquet", cat.location)
			df := synthDataFile(t, cat.snapshot().Spec(), path)
			err = c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantUnknown, errors.Is(err, rest.ErrCommitStateUnknown), "unknown-state class of %v", err)
			assert.Equal(t, tc.wantRefs, countDataFileRefs(t, ctx, cat.snapshot(), path))
			// The metric records the final error, after the unknown-state
			// join, so its label must match the error class.
			assert.Equal(t, int64(1), rec.Counter("iceberg_commits_total", tc.wantOutcome), "outcome counters: %v", commitCounters(rec))
		})
	}
}

// manifestCountingIO is a local filesystem that counts opens of manifest files.
// Manifest lists (snap-*.avro) are not counted.
type manifestCountingIO struct {
	iceio.LocalFS
	opens *atomic.Int64
}

func (f manifestCountingIO) Open(name string) (iceio.File, error) {
	if strings.HasSuffix(name, ".avro") && !strings.Contains(name, "/snap-") {
		f.opens.Add(1)
	}
	return f.LocalFS.Open(name)
}

// removeAllButCurrentSnapshot removes every snapshot of mem except the current
// one, as an expiry by another writer does. It removes the snapshots by ID, not
// by age. Transaction.ExpireSnapshots goes by age: a snapshot sometimes stayed,
// and a test that used it was flaky.
func removeAllButCurrentSnapshot(tb testing.TB, mem *memCatalog) {
	tb.Helper()
	current := mem.meta.CurrentSnapshot().SnapshotID
	var expired []int64
	for _, s := range mem.meta.Snapshots() {
		if s.SnapshotID != current {
			expired = append(expired, s.SnapshotID)
		}
	}
	meta, err := table.UpdateTableMetadata(mem.meta, []table.Update{table.NewRemoveSnapshotsUpdate(expired, false)}, "")
	require.NoError(tb, err)
	mem.meta = meta
}

// TestCommitterRetryReadsOnlyManifestsAddedSinceStart covers an append that
// loses one race to another writer (a clean 409) on a table with many
// manifests. After the first attempt started, only the peer added a manifest,
// so the retry must read at most that one manifest. A retry that reads every
// manifest is slow on a large table: the peer commits again in that time, and
// the retry loses again (CON-650).
//
// Snapshot expiry removes old snapshots from the metadata but keeps the
// manifests they added in the current manifest list. Those manifests also
// existed before the first attempt, so the retry must not read them. This must
// also hold on a format version 1 table, which has no sequence numbers.
func TestCommitterRetryReadsOnlyManifestsAddedSinceStart(t *testing.T) {
	tests := []struct {
		name        string
		newTbl      func(testing.TB) (*table.Table, *memCatalog)
		expireSeeds bool
	}{
		{
			name:        "format version 1, all snapshots retained",
			newTbl:      newTestTableV1,
			expireSeeds: false,
		},
		{
			name:        "format version 2, all snapshots retained",
			newTbl:      newTestTable,
			expireSeeds: false,
		},
		{
			name:        "format version 2, seed snapshots expired",
			newTbl:      newTestTable,
			expireSeeds: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			tbl, mem := tt.newTbl(t)
			seedTable(t, ctx, tbl, 50)
			if tt.expireSeeds {
				removeAllButCurrentSnapshot(t, mem)
			}

			var opens atomic.Int64
			fsF := func(context.Context) (iceio.IO, error) { return manifestCountingIO{opens: &opens}, nil }
			// While our first attempt is in flight, a peer lands one append.
			// Our attempt then gets a clean 409.
			cat := &commitHookCatalog{
				CatalogIO: &scriptedCatalog{memCatalog: mem, outcomes: []commitOutcome{commitConflict}},
				hook: func(call int) {
					if call == 1 {
						seedTable(t, ctx, mem.snapshot(), 1)
					}
				},
			}
			load := func(context.Context) (*table.Table, error) {
				return table.New(mem.ident, mem.meta, mem.metadataLocation, fsF, cat), nil
			}
			start, _ := load(ctx)

			// SkipFormatUpgrade keeps the version 1 table at version 1.
			c, err := NewCommitter(start, cat, CommitConfig{MaxRetries: 3, SkipFormatUpgrade: true}, load, service.MockResources().Logger())
			require.NoError(t, err)
			t.Cleanup(c.Close)

			path := fmt.Sprintf("%s/data/mine-%s.parquet", mem.location, uuid.New())
			df := synthDataFile(t, start.Spec(), path)
			require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}))

			assert.Equal(t, 2, cat.calls)
			assert.LessOrEqual(t, opens.Load(), int64(1),
				"a retry after a clean 409 must read only the manifests added since the first attempt began")
			assert.Equal(t, 1, countDataFileRefs(t, ctx, mem.snapshot(), path))
			assert.Equal(t, tbl.Metadata().Version(), mem.meta.Version(), "the table must keep its format version")
		})
	}
}

// TestCommitterRetryDropsLandedFileWithoutToken covers an attempt that landed
// but reported a 409. Then a peer appended and expired every older snapshot,
// so the commit-id token is gone. Only the path check can now see that the
// file is already in the table. The retry must not add the file a second time.
// This must also hold on a format version 1 table (copy-on-write skips the
// upgrade to version 2).
func TestCommitterRetryDropsLandedFileWithoutToken(t *testing.T) {
	tests := []struct {
		name    string
		newTbl  func(testing.TB) (*table.Table, *memCatalog)
		version int
	}{
		{
			name:    "format version 1",
			newTbl:  newTestTableV1,
			version: 1,
		},
		{
			name:    "format version 2",
			newTbl:  newTestTable,
			version: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			tbl, mem := tt.newTbl(t)
			seedTable(t, ctx, tbl, 3)
			// The first attempt lands but gets a 409.
			cat := &scriptedCatalog{memCatalog: mem, outcomes: []commitOutcome{commitLandThenFail}}
			reloaded := false
			reload := func(context.Context) (*table.Table, error) {
				if !reloaded {
					reloaded = true
					// Before our reload, a peer appends and removes every older
					// snapshot, so the snapshot with our commit-id token is gone.
					seedTable(t, ctx, mem.snapshot(), 1)
					removeAllButCurrentSnapshot(t, mem)
				}
				return cat.snapshot(), nil
			}
			c, err := NewCommitter(cat.snapshot(), cat, CommitConfig{MaxRetries: 3, SkipFormatUpgrade: true},
				reload, service.MockResources().Logger())
			require.NoError(t, err)
			t.Cleanup(c.Close)

			path := fmt.Sprintf("%s/data/landed.parquet", mem.location)
			df := synthDataFile(t, mem.snapshot().Spec(), path)
			require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}))

			assert.True(t, reloaded)
			assert.Equal(t, tt.version, mem.meta.Version())
			// The retry drops the landed file, so it has nothing left to commit.
			assert.Equal(t, 1, cat.calls)
			assert.Equal(t, 1, countDataFileRefs(t, ctx, mem.snapshot(), path),
				"a file that landed on the failed attempt must not be re-added by the retry")
		})
	}
}

// TestStaleSchemaErrorOnAllEntryPoints (T-16) proves every commit entry point
// rejects an input whose SchemaID no longer matches the table's current schema
// with a StaleSchemaError carrying the right field values, and exercises the
// error's message.
func TestStaleSchemaErrorOnAllEntryPoints(t *testing.T) {
	ctx := t.Context()

	assertStale := func(t *testing.T, err error, writerID, currentID int) {
		t.Helper()
		require.Error(t, err)
		var se *StaleSchemaError
		require.ErrorAs(t, err, &se)
		assert.Equal(t, writerID, se.WriterSchemaID)
		assert.Equal(t, currentID, se.CurrentSchemaID)
	}

	t.Run("doCommit (append path)", func(t *testing.T) {
		tbl, cat := newTestTable(t)
		c, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: 1}, reloadFn(cat), service.MockResources().Logger())
		require.NoError(t, err)
		defer c.Close()
		cur := c.currentSchemaID()
		df := synthDataFile(t, tbl.Spec(), fmt.Sprintf("%s/data/stale-%s.parquet", tbl.Location(), uuid.New()))
		assertStale(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: cur + 1}), cur+1, cur)
	})

	t.Run("commitRowDelta (merge-on-read path)", func(t *testing.T) {
		tbl, cat := newTestTable(t)
		c, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: 1}, reloadFn(cat), service.MockResources().Logger())
		require.NoError(t, err)
		defer c.Close()
		cur := c.currentSchemaID()
		// A delete file present routes c.Commit through commitRowDelta.
		w := newDeleteWriter(t, tbl)
		dels, err := w.writeEqualityDeletes(ctx, service.MessageBatch{structuredMsg(t, map[string]any{"id": 2})})
		require.NoError(t, err)
		assertStale(t, c.Commit(ctx, CommitInput{DeleteFiles: dels, SchemaID: cur + 1}), cur+1, cur)
	})

	t.Run("commitOverwrite (copy-on-write path)", func(t *testing.T) {
		tbl, cat := newTestTable(t)
		c, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: 1}, reloadFn(cat), service.MockResources().Logger())
		require.NoError(t, err)
		defer c.Close()
		cur := c.currentSchemaID()
		// The schema check fires before any filesystem or reader work, so an empty
		// OverwriteInput is enough to reach it.
		assertStale(t, c.commitOverwrite(ctx, OverwriteInput{SchemaID: cur + 1}), cur+1, cur)
	})

	t.Run("Error message", func(t *testing.T) {
		e := &StaleSchemaError{WriterSchemaID: 5, CurrentSchemaID: 3}
		assert.Equal(t, "stale schema: data written with schema 5 but table is at schema 3", e.Error())
	})
}

// TestNewCommitterClampsMaxRetries (CORR-4) proves a configured MaxRetries below 1
// is clamped up to 1, so the retry loop runs at least one attempt rather than
// returning a "committing transaction after 0 attempts" error wrapping nil.
func TestNewCommitterClampsMaxRetries(t *testing.T) {
	ctx := t.Context()
	for _, n := range []int{0, -3} {
		t.Run(fmt.Sprintf("max_retries_%d", n), func(t *testing.T) {
			tbl, cat := newTestTable(t)
			c, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: n}, reloadFn(cat), service.MockResources().Logger())
			require.NoError(t, err)
			defer c.Close()
			assert.Equal(t, 1, c.cfg.MaxRetries, "MaxRetries must be clamped to at least 1")

			df := synthDataFile(t, tbl.Spec(), fmt.Sprintf("%s/data/clamp-%s.parquet", tbl.Location(), uuid.New()))
			require.NoError(t, c.Commit(ctx, CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()}),
				"a clamped committer must still perform the commit")
		})
	}
}

// TestMaxRetriesLint (CORR-4) pins the config lint rule: max_retries below 1 must
// produce a lint error, while the default and any value >= 1 must not.
func TestMaxRetriesLint(t *testing.T) {
	linter := service.GlobalEnvironment().NewComponentConfigLinter()
	base := func(extra string) string {
		return `
iceberg:
  catalog:
    url: http://localhost:8181/api/catalog
  namespace: ns
  table: t
  storage:
    aws_s3:
      region: us-east-1
` + extra
	}
	cases := []struct {
		name     string
		extra    string
		wantLint bool
	}{
		{"default (no commit block)", "", false},
		{"explicit valid", "  commit:\n    max_retries: 2\n", false},
		{"zero", "  commit:\n    max_retries: 0\n", true},
		{"negative", "  commit:\n    max_retries: -1\n", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lints, err := linter.LintOutputYAML([]byte(base(tc.extra)))
			require.NoError(t, err)
			var found []string
			for _, l := range lints {
				if strings.Contains(l.Error(), "max_retries") {
					found = append(found, l.Error())
				}
			}
			if tc.wantLint {
				assert.NotEmpty(t, found, "expected a max_retries lint, got: %v", lints)
			} else {
				assert.Empty(t, found, "expected no max_retries lint, got: %v", found)
			}
		})
	}
}

// BenchmarkAddDataFilesDupCheck measures the cost of Transaction.AddDataFiles
// against a snapshot pre-seeded with N existing data files, with iceberg-go's
// duplicate-path check on vs off. It is the local reproduction harness for
// T6692.
//
// Run locally with e.g.:
//
//	go test -bench BenchmarkAddDataFilesDupCheck -benchmem -benchtime=20x \
//	    ./internal/impl/iceberg
//
// The `dup_check=true` variants scale roughly linearly with seed; the
// `dup_check=false` variants are flat. The committer in this package ships
// with dup_check off (see committer.go doCommit) — the `dup_check=true`
// numbers are what production looked like before T6692.
func BenchmarkAddDataFilesDupCheck(b *testing.B) {
	ctx := b.Context()

	for _, seed := range []int{10, 100, 1000} {
		// Build the seeded table once per `seed` size and reuse it across the
		// inner sub-benchmarks. Seeding 1000 commits is the dominant cost, and
		// the AddDataFiles call we measure operates on the parent snapshot
		// without mutating it — so sharing is safe.
		tbl, _ := newTestTable(b)
		tbl = seedTable(b, ctx, tbl, seed)

		for _, dupCheck := range []bool{true, false} {
			opts := []table.WriteOption{table.WithoutAutoNameMapping()}
			if !dupCheck {
				opts = append(opts, table.WithoutDuplicateCheck())
			}

			b.Run(fmt.Sprintf("seed=%d/dup_check=%v", seed, dupCheck), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					df := synthDataFile(b, tbl.Spec(),
						fmt.Sprintf("%s/data/bench-%d.parquet", tbl.Location(), i))
					tx := tbl.NewTransaction()
					if err := tx.AddDataFiles(ctx, []iceberg.DataFile{df}, nil, opts...); err != nil {
						b.Fatal(err)
					}
					// Discard the transaction — we are timing AddDataFiles, not Commit.
				}
			})
		}
	}
}

// TestIsDefinitiveCommitRejection pins the classification that every
// destructive follow-up decision (orphan cleanup, prohibited-key learning,
// retry shape) hangs off: only errors proving the commit did NOT apply may
// return true; everything that may have landed — or where no verdict ever
// arrived — must be ambiguous, even when a definitive-looking sentinel is
// also present in the chain (the ambiguous-first veto).
func TestIsDefinitiveCommitRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"unknown-state sentinel", rest.ErrCommitStateUnknown, false},
		{"server error", fmt.Errorf("%w: boom", rest.ErrServerError), false},
		{"service unavailable", rest.ErrServiceUnavailable, false},
		{"raw transport failure", &url.Error{Op: "Post", URL: "https://cat.example", Err: context.DeadlineExceeded}, false},
		{"bare rest error (undecodable body)", fmt.Errorf("%w: garbled", rest.ErrRESTError), false},
		{"clean 409", rest.ErrCommitFailed, true},
		{"client-side conflict validation", table.ErrConflictingDataFiles, true},
		{"client-side divergence (nothing sent)", fmt.Errorf("%w: branch main moved", table.ErrCommitDiverged), true},
		{"bad request", rest.ErrBadRequest, true},
		{"no such table", catalog.ErrNoSuchTable, true},
		{"prohibited keys by text", errors.New("Table properties contain prohibited keys: a.b"), true},
		{"ambiguous-first veto over conflict", fmt.Errorf("%w: %w", rest.ErrCommitStateUnknown, table.ErrCommitFailed), false},
		{"ambiguous-first veto over prohibited text", fmt.Errorf("%w: prohibited keys: a.b", rest.ErrServerError), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isDefinitiveCommitRejection(tc.err))
		})
	}
}

// TestMaxSnapshotAgeLint pins the floor on commit.max_snapshot_age: zero
// disables expiry, anything else must be at least a minute.
func TestMaxSnapshotAgeLint(t *testing.T) {
	linter := service.GlobalEnvironment().NewComponentConfigLinter()
	base := func(extra string) string {
		return `
iceberg:
  catalog:
    url: http://localhost:8181/api/catalog
  namespace: ns
  table: t
  storage:
    aws_s3:
      region: us-east-1
` + extra
	}
	cases := []struct {
		name     string
		extra    string
		wantLint bool
	}{
		{"default (no commit block)", "", false},
		{"zero disables", "  commit:\n    max_snapshot_age: 0s\n", false},
		{"one minute", "  commit:\n    max_snapshot_age: 1m\n", false},
		{"a day", "  commit:\n    max_snapshot_age: 24h\n", false},
		{"thirty seconds", "  commit:\n    max_snapshot_age: 30s\n", true},
		{"negative", "  commit:\n    max_snapshot_age: -1h\n", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lints, err := linter.LintOutputYAML([]byte(base(tc.extra)))
			require.NoError(t, err)
			var found []string
			for _, l := range lints {
				if strings.Contains(l.Error(), ioFieldMaxSnapshotAge) {
					found = append(found, l.Error())
				}
			}
			if tc.wantLint {
				assert.NotEmpty(t, found, "expected a %s lint, got: %v", ioFieldMaxSnapshotAge, lints)
			} else {
				assert.Empty(t, found, "expected no %s lint, got: %v", ioFieldMaxSnapshotAge, found)
			}
		})
	}
}

// TestMaintenanceIntervalLint pins the config lint rule: maintenance_interval
// must be a positive duration; the default and any positive value pass.
func TestMaintenanceIntervalLint(t *testing.T) {
	linter := service.GlobalEnvironment().NewComponentConfigLinter()
	base := func(extra string) string {
		return `
iceberg:
  catalog:
    url: http://localhost:8181/api/catalog
  namespace: ns
  table: t
  storage:
    aws_s3:
      region: us-east-1
` + extra
	}
	cases := []struct {
		name     string
		extra    string
		wantLint bool
	}{
		{"default (no commit block)", "", false},
		{"a second", "  commit:\n    maintenance_interval: 1s\n", false},
		{"an hour", "  commit:\n    maintenance_interval: 1h\n", false},
		{"zero", "  commit:\n    maintenance_interval: 0s\n", true},
		{"negative", "  commit:\n    maintenance_interval: -10m\n", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lints, err := linter.LintOutputYAML([]byte(base(tc.extra)))
			require.NoError(t, err)
			var found []string
			for _, l := range lints {
				if strings.Contains(l.Error(), ioFieldMaintenanceInterval) {
					found = append(found, l.Error())
				}
			}
			if tc.wantLint {
				assert.NotEmpty(t, found, "expected a %s lint, got: %v", ioFieldMaintenanceInterval, lints)
			} else {
				assert.Empty(t, found, "expected no %s lint, got: %v", ioFieldMaintenanceInterval, found)
			}
		})
	}
}
