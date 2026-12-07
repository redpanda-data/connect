// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/asyncroutine"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestSpecParsesAWSBlock(t *testing.T) {
	sb := service.NewStreamBuilder()
	err := sb.AddInputYAML(`
mongodb_cdc:
  url: "mongodb://localhost:27017"
  database: foo
  collections: [bar]
  checkpoint_cache: foocache
  aws:
    enabled: true
    region: us-east-1
    roles:
      - role: arn:aws:iam::123456789012:role/foo
`)
	require.NoError(t, err)
}

func TestIsUnresumableTokenError(t *testing.T) {
	// The observed shape for a malformed keystring, verified against a real
	// mongo:7 replica set, is `(Location50811) KeyString format error: Unknown
	// type: 222` arriving as a mongo.CommandError - which is why CommandError is
	// the type these cases are built from.
	//
	// opening() reproduces how a rejected start position reaches the classifier:
	// readFromStream tags the Watch failure with errOpeningChangeStream and the
	// caller wraps that again on its way to errorChan.
	opening := func(err error) error {
		return fmt.Errorf("error watching MongoDB change stream: %w", fmt.Errorf("%w: %w", errOpeningChangeStream, err))
	}
	keyStringErr := mongo.CommandError{
		Code:    codeKeyStringFormatError,
		Name:    "Location50811",
		Message: "KeyString format error: Unknown type: 222",
	}
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{
			// History loss is a property of the oplog, not of one token: the
			// capped FIFO has dropped everything at or before the lost position,
			// so the cached position is gone too whichever phase reported it.
			name: "change stream history lost while opening",
			err:  opening(mongo.CommandError{Code: codeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"}),
			want: true,
		},
		{
			name: "change stream history lost mid-stream",
			err:  mongo.CommandError{Code: codeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"},
			want: true,
		},
		{
			// ChangeStreamFatalError and ShardRemovedError complete the server's
			// NonResumableChangeStreamError category. Like history loss they are
			// statements about the stream rather than about one token, so the phase is
			// irrelevant. Neither has a reproduction here - see
			// TestIntegrationMongoCDCCollectionDropAndRename for what a drop or rename
			// actually does, which is not this - so they are classified on the
			// strength of the server's own taxonomy.
			name: "change stream fatal error while opening",
			err:  opening(mongo.CommandError{Code: codeChangeStreamFatalError, Name: "ChangeStreamFatalError"}),
			want: true,
		},
		{
			name: "change stream fatal error mid-stream",
			err:  mongo.CommandError{Code: codeChangeStreamFatalError, Name: "ChangeStreamFatalError"},
			want: true,
		},
		{
			name: "shard removed while opening",
			err:  opening(mongo.CommandError{Code: codeShardRemovedError, Name: "ShardRemovedError"}),
			want: true,
		},
		{
			name: "shard removed mid-stream",
			err:  mongo.CommandError{Code: codeShardRemovedError, Name: "ShardRemovedError"},
			want: true,
		},
		{
			name: "invalid resume token while opening",
			err:  opening(mongo.CommandError{Code: codeInvalidResumeToken, Name: "InvalidResumeToken"}),
			want: true,
		},
		{
			// Mid-stream these codes are about the token the driver holds in
			// memory, not the one loaded from the cache. Clearing a cached
			// position that may be perfectly good would cost a needless
			// re-snapshot, so the phase gate keeps it.
			name: "invalid resume token mid-stream is not attributable to the checkpoint",
			err:  mongo.CommandError{Code: codeInvalidResumeToken, Name: "InvalidResumeToken"},
			want: false,
		},
		{
			name: "keystring format error while opening",
			err:  opening(keyStringErr),
			want: true,
		},
		{
			name: "keystring format error mid-stream is not attributable to the checkpoint",
			err:  keyStringErr,
			want: false,
		},
		{
			// 50811 is a generic Location code, so the message has to agree too.
			name: "unrelated keystring-code error while opening",
			err:  opening(mongo.CommandError{Code: codeKeyStringFormatError, Name: "Location50811", Message: "some other location failure"}),
			want: false,
		},
		{
			// A server error that has nothing to do with the resume position must
			// not clear a perfectly good checkpoint.
			name: "unrelated server error while opening",
			err:  opening(mongo.CommandError{Code: 11000, Name: "DuplicateKey"}),
			want: false,
		},
		{
			// Transient failures are the expensive false positive: clearing here
			// would re-snapshot (and duplicate) on every network blip.
			name: "network error",
			err:  errors.New("network"),
			want: false,
		},
		{
			// Even from the open phase, a non-server error proves nothing about
			// the stored position.
			name: "network error while opening",
			err:  opening(errors.New("connection reset")),
			want: false,
		},
		{
			name: "context cancellation",
			err:  fmt.Errorf("reading change stream: %w", context.Canceled),
			want: false,
		},
		{
			name: "nil",
			err:  nil,
			want: false,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, isUnresumableTokenError(test.err))
		})
	}
}

func TestOpeningChangeStreamErrorKeepsItsMessage(t *testing.T) {
	// The sentinel replaced a plain fmt.Errorf prefix, and both the integration
	// test and anyone reading logs rely on the wording being unchanged.
	err := fmt.Errorf("%w: %w", errOpeningChangeStream, errors.New("boom"))
	require.Equal(t, "error opening change stream: boom", err.Error())
	require.ErrorIs(t, err, errOpeningChangeStream)
}

func TestStoreSnapshotCheckpointWaitsForSnapshotAcks(t *testing.T) {
	cp := checkpoint.NewCapped[bson.Raw](10)
	resolve, err := cp.Track(t.Context(), nil, 5)
	require.NoError(t, err)
	require.Equal(t, int64(5), cp.Pending())

	m := &mongoCDC{checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	token := bson.Raw{5, 0, 0, 0, 0}
	stored := make(chan bson.Raw, 1)
	proceed := make(chan bool, 1)
	go func() {
		proceed <- m.storeSnapshotCheckpoint(t.Context(), m.tokenEpoch, cp, token, func(_ context.Context, rt bson.Raw) error {
			stored <- rt
			return nil
		})
	}()

	// While a snapshot batch is unresolved nothing may be persisted: a restart
	// loading that checkpoint would skip the undelivered part of the snapshot.
	select {
	case rt := <-stored:
		t.Fatalf("checkpoint stored while a snapshot batch was in flight: %v", rt)
	case <-proceed:
		t.Fatal("returned while a snapshot batch was in flight")
	case <-time.After(3 * snapshotAckPollInterval):
	}
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken)
	m.resumeTokenMu.Unlock()

	resolve()

	select {
	case rt := <-stored:
		require.Equal(t, token, rt)
	case <-time.After(time.Minute):
		t.Fatal("checkpoint was not stored after the snapshot batch resolved")
	}
	require.True(t, <-proceed)
	m.resumeTokenMu.Lock()
	require.Equal(t, token, m.resumeToken)
	m.resumeTokenMu.Unlock()
}

func TestStoreSnapshotCheckpointStopsOnShutdown(t *testing.T) {
	cp := checkpoint.NewCapped[bson.Raw](10)
	_, err := cp.Track(t.Context(), nil, 1)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	m := &mongoCDC{checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	proceed := make(chan bool, 1)
	go func() {
		proceed <- m.storeSnapshotCheckpoint(ctx, m.tokenEpoch, cp, bson.Raw{5, 0, 0, 0, 0}, func(context.Context, bson.Raw) error {
			t.Error("checkpoint stored despite an unresolved snapshot batch")
			return nil
		})
	}()
	cancel()

	select {
	case ok := <-proceed:
		require.False(t, ok)
	case <-time.After(time.Minute):
		t.Fatal("wait loop did not exit on context cancellation")
	}
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken)
	m.resumeTokenMu.Unlock()
}

func TestStoreSnapshotCheckpointStoredDespiteCancelledContext(t *testing.T) {
	// The context is cancelled but every snapshot batch was already acked: the
	// snapshot genuinely completed, so a shutdown arriving now must not throw
	// the checkpoint away (this method only runs when every batch was
	// delivered — resolve-without-delivery paths error out of the errgroup).
	// The store must use a detached context, as the caller's is already dead.
	cp := checkpoint.NewCapped[bson.Raw](10)
	require.Zero(t, cp.Pending())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	token := bson.Raw{5, 0, 0, 0, 0}
	var stored bson.Raw
	m := &mongoCDC{logger: service.MockResources().Logger(), checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	require.True(t, m.storeSnapshotCheckpoint(ctx, m.tokenEpoch, cp, token, func(storeCtx context.Context, tok bson.Raw) error {
		require.NoError(t, storeCtx.Err(), "store must receive a live context")
		stored = tok
		return nil
	}))
	require.Equal(t, token, stored)
	m.resumeTokenMu.Lock()
	require.Equal(t, token, m.resumeToken)
	m.resumeTokenMu.Unlock()
}

// rehearsedTracker scripts a sequence of Pending() results, then cancels a
// context when the script is exhausted, so shutdown-race interleavings can be
// pinned deterministically instead of with sleeps.
type rehearsedTracker struct {
	script []int64
	then   func()
	fired  bool
}

func (r *rehearsedTracker) Pending() int64 {
	var next int64
	if len(r.script) > 0 {
		next = r.script[0]
		r.script = r.script[1:]
	}
	if len(r.script) == 0 && !r.fired {
		r.fired = true
		r.then()
	}
	return next
}

func TestStoreSnapshotCheckpointStoredWhenAckWinsShutdownRace(t *testing.T) {
	// The final ack lands and shutdown cancels the context while the wait loop
	// is sleeping: the loop wakes on ctx.Done, must re-check the pending count
	// before giving up, see zero, and store. The tracker scripts exactly that
	// interleaving: one pending at the loop entry, cancellation fired with the
	// script's exhaustion, zero on every later check.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cp := &rehearsedTracker{script: []int64{1}, then: cancel}

	token := bson.Raw{5, 0, 0, 0, 0}
	var stored bson.Raw
	m := &mongoCDC{logger: service.MockResources().Logger(), checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	require.True(t, m.storeSnapshotCheckpoint(ctx, m.tokenEpoch, cp, token, func(_ context.Context, tok bson.Raw) error {
		stored = tok
		return nil
	}))
	require.Equal(t, token, stored)
}

func TestStoreSnapshotCheckpointSkippedWithoutToken(t *testing.T) {
	cp := checkpoint.NewCapped[bson.Raw](10)
	m := &mongoCDC{checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	require.True(t, m.storeSnapshotCheckpoint(t.Context(), m.tokenEpoch, cp, nil, func(context.Context, bson.Raw) error {
		t.Error("checkpoint stored without a resume token to store")
		return nil
	}))
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken)
	m.resumeTokenMu.Unlock()
}

// TestStoreSnapshotCheckpointWaitsForAcksWithoutToken pins the half of the ack
// gate that has nothing to do with the checkpoint write. On the no-token path
// (replica sets before 4.0.7, which report no pre-snapshot resume token) there is
// nothing to store, but streaming must still not begin while snapshot slots are
// unresolved: the streaming phase tracks into the same checkpointer, and the
// library's resolve copies a resolving node's payload onto its predecessor
// (`newNode.prev.payload = newNode.payload` in Uncapped.Track), so a stream batch
// resolving first hands its token to a snapshot slot. That slot's ack then trips
// the "unexpected resume token for snapshot batch" guard and the commit that
// token should have produced is lost.
func TestStoreSnapshotCheckpointWaitsForAcksWithoutToken(t *testing.T) {
	cp := checkpoint.NewCapped[bson.Raw](10)
	resolve, err := cp.Track(t.Context(), nil, 3)
	require.NoError(t, err)
	require.Equal(t, int64(3), cp.Pending())

	m := &mongoCDC{checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	proceed := make(chan bool, 1)
	go func() {
		proceed <- m.storeSnapshotCheckpoint(t.Context(), m.tokenEpoch, cp, nil, func(context.Context, bson.Raw) error {
			t.Error("checkpoint stored without a resume token to store")
			return nil
		})
	}()

	select {
	case <-proceed:
		t.Fatal("returned while a snapshot batch was in flight, letting the streaming phase share the checkpointer")
	case <-time.After(3 * snapshotAckPollInterval):
	}

	resolve()

	select {
	case ok := <-proceed:
		require.True(t, ok)
	case <-time.After(time.Minute):
		t.Fatal("did not return after the snapshot batch resolved")
	}
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken, "the no-token path must leave the position untouched")
	m.resumeTokenMu.Unlock()
}

// TestStoreSnapshotCheckpointStopsOnShutdownWithoutToken is the no-token
// counterpart of the shutdown case: the return contract is about whether the
// caller may proceed to streaming, not about whether anything was written, so an
// unresolved slot at cancellation must still stop the caller.
func TestStoreSnapshotCheckpointStopsOnShutdownWithoutToken(t *testing.T) {
	cp := checkpoint.NewCapped[bson.Raw](10)
	_, err := cp.Track(t.Context(), nil, 1)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	m := &mongoCDC{checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	proceed := make(chan bool, 1)
	go func() {
		proceed <- m.storeSnapshotCheckpoint(ctx, m.tokenEpoch, cp, nil, func(context.Context, bson.Raw) error {
			t.Error("checkpoint stored without a resume token to store")
			return nil
		})
	}()
	cancel()

	select {
	case ok := <-proceed:
		require.False(t, ok, "an unresolved slot at cancellation must stop the caller even with no token")
	case <-time.After(time.Minute):
		t.Fatal("wait loop did not exit on context cancellation")
	}
}

// TestSnapshotSlotInheritsStreamTokenWithoutGate demonstrates, against the real
// checkpoint library, the failure the gate above prevents: it is the mechanism
// that makes the no-token ack gate a correctness requirement rather than a
// tidiness one. If streaming were allowed to track into the same checkpointer
// while a snapshot slot is unresolved, resolving the stream slot first makes the
// snapshot slot inherit the stream's token, and the snapshot ack - which asserts
// it never sees a token - fails.
func TestSnapshotSlotInheritsStreamTokenWithoutGate(t *testing.T) {
	cp := checkpoint.NewCapped[bson.Raw](10)
	// A snapshot batch, tracked with no payload, as readSnapshotRange does.
	resolveSnapshot, err := cp.Track(t.Context(), nil, 1)
	require.NoError(t, err)
	// A streaming batch tracked afterwards, carrying a resume token.
	streamToken := bson.Raw{5, 0, 0, 0, 0}
	resolveStream, err := cp.Track(t.Context(), streamToken, 1)
	require.NoError(t, err)

	// The stream batch is acked first, which is entirely possible: acks arrive in
	// whatever order the pipeline finishes batches in.
	require.Nil(t, resolveStream(), "nothing may commit while the earlier snapshot slot is pending")

	// Now the snapshot slot resolves as the head - and hands back the stream's
	// token, which is what the snapshot ackFn refuses.
	inherited := resolveSnapshot()
	require.NotNil(t, inherited)
	require.Equal(t, streamToken, *inherited, "the snapshot slot inherited the stream token")
}

func TestStoreSnapshotCheckpointSkippedWhenEpochMovedOn(t *testing.T) {
	// Waiting for snapshot acks can take arbitrarily long, so the generation may
	// be superseded before the gate opens. The position is then not the one to
	// resume from and must not be written.
	cp := checkpoint.NewCapped[bson.Raw](10)
	require.Zero(t, cp.Pending())
	m := &mongoCDC{logger: service.MockResources().Logger(), checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	stale := m.tokenEpoch
	m.beginTokenEpoch(nil)

	require.True(t, m.storeSnapshotCheckpoint(t.Context(), stale, cp, bson.Raw{5, 0, 0, 0, 0}, func(context.Context, bson.Raw) error {
		t.Error("a superseded snapshot position was stored")
		return nil
	}))
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken, "a superseded snapshot position must not become the token to checkpoint")
	m.resumeTokenMu.Unlock()
}

// TestCommitResumeTokenDropsSupersededEpoch pins the guard that stops a late ack
// from resurrecting a position the input has moved off. It is the unit-level
// counterpart of the unresumable-checkpoint recovery: an ack resolved after the
// clear carries a token at or before the dead position (for
// ChangeStreamHistoryLost the whole prefix is gone from the capped oplog), so
// writing it back would restore an equally dead checkpoint.
//
// checkpointFlusher is left nil throughout, which is the dangerous
// configuration: with checkpoint_interval: 0 an ack writes the cache directly
// rather than parking the token for the flusher, so the epoch check is the only
// thing standing between a stale ack and the cache.
func TestCommitResumeTokenDropsSupersededEpoch(t *testing.T) {
	ctx := t.Context()
	const cacheName = "checkpoints"
	res := service.MockResources(service.MockResourcesOptAddCache(cacheName))
	cp := &checkpointCache{cacheEntry{resources: res, cacheName: cacheName, cacheKey: "key"}}
	m := &mongoCDC{logger: res.Logger(), checkpoint: cp}

	// An ack from the live generation is honoured, and with no flusher it writes
	// straight through to the cache.
	live := m.beginTokenEpoch(nil)
	fresh, err := bson.Marshal(bson.M{"_data": "live"})
	require.NoError(t, err)
	require.NoError(t, m.commitResumeToken(ctx, live, bson.Raw(fresh)))
	m.resumeTokenMu.Lock()
	require.Equal(t, bson.Raw(fresh), m.resumeToken)
	m.resumeTokenMu.Unlock()
	loaded, err := cp.Load(ctx)
	require.NoError(t, err)
	require.Equal(t, bson.Raw(fresh), loaded, "a live-generation ack must reach the cache")

	// The recovery clears the checkpoint and opens a new generation. The ack for
	// `fresh` was already in flight and only resolves now: it must be dropped,
	// leaving both the in-memory token and the cache untouched.
	require.NoError(t, cp.Delete(ctx))
	m.beginTokenEpoch(nil)
	require.NoError(t, m.commitResumeToken(ctx, live, bson.Raw(fresh)))
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken, "a superseded ack must not resurrect the cleared position")
	m.resumeTokenMu.Unlock()
	loaded, err = cp.Load(ctx)
	require.NoError(t, err)
	require.Nil(t, loaded, "a superseded ack must not write the cleared position back to the cache")

	// And the new generation still works, so the guard is not simply wedging
	// everything after a clear.
	next, err := bson.Marshal(bson.M{"_data": "next"})
	require.NoError(t, err)
	require.NoError(t, m.commitResumeToken(ctx, m.tokenEpoch, bson.Raw(next)))
	loaded, err = cp.Load(ctx)
	require.NoError(t, err)
	require.Equal(t, bson.Raw(next), loaded, "the generation opened by the clear must accept new positions")
}

func TestCommitResumeTokenDefersToFlusher(t *testing.T) {
	// With a flusher configured the ack only parks the token; the periodic write
	// is what persists it. Pinning this keeps the epoch guard from being confused
	// with the write-through behaviour it also protects.
	ctx := t.Context()
	const cacheName = "checkpoints"
	res := service.MockResources(service.MockResourcesOptAddCache(cacheName))
	cp := &checkpointCache{cacheEntry{resources: res, cacheName: cacheName, cacheKey: "key"}}
	m := &mongoCDC{
		logger:            res.Logger(),
		checkpoint:        cp,
		checkpointFlusher: asyncroutine.NewPeriodicWithContext(time.Hour, func(context.Context) {}),
	}

	token, err := bson.Marshal(bson.M{"_data": "parked"})
	require.NoError(t, err)
	require.NoError(t, m.commitResumeToken(ctx, m.beginTokenEpoch(nil), bson.Raw(token)))
	m.resumeTokenMu.Lock()
	require.Equal(t, bson.Raw(token), m.resumeToken)
	m.resumeTokenMu.Unlock()
	loaded, err := cp.Load(ctx)
	require.NoError(t, err)
	require.Nil(t, loaded, "the flusher owns the write when one is configured")
}

func TestCheckpointCacheRoundTripAndRecoverableFailures(t *testing.T) {
	ctx := t.Context()
	const cacheName = "checkpoints"
	res := service.MockResources(service.MockResourcesOptAddCache(cacheName))
	cp := &checkpointCache{cacheEntry{resources: res, cacheName: cacheName, cacheKey: "key"}}

	// A missing checkpoint is not an error, it just means "start fresh".
	loaded, err := cp.Load(ctx)
	require.NoError(t, err)
	require.Nil(t, loaded)

	// Deleting one that was never written is success too: the goal state is
	// already reached.
	require.NoError(t, cp.Delete(ctx))

	token, err := bson.Marshal(bson.M{"_data": "abc"})
	require.NoError(t, err)
	require.NoError(t, cp.Store(ctx, bson.Raw(token)))
	loaded, err = cp.Load(ctx)
	require.NoError(t, err)
	require.Equal(t, bson.Raw(token), loaded)

	require.NoError(t, cp.Delete(ctx))
	loaded, err = cp.Load(ctx)
	require.NoError(t, err)
	require.Nil(t, loaded, "a deleted checkpoint reads back as no checkpoint")

	// Bytes that are not extended JSON can never become decodable, so Load
	// distinguishes them: Connect clears and starts over rather than failing
	// forever.
	var setErr error
	require.NoError(t, res.AccessCache(ctx, cacheName, func(c service.Cache) {
		setErr = c.Set(ctx, "key", []byte("not extended json"), nil)
	}))
	require.NoError(t, setErr)
	loaded, err = cp.Load(ctx)
	require.ErrorIs(t, err, errCorruptCheckpoint)
	require.Nil(t, loaded)
}

// recoveryCount reads the consecutive unresumable-recovery count under the lock
// that guards it. It exists so the tests do not reach through a chained selector
// to lock a mutex they do not own.
func (m *mongoCDC) recoveryCount() int {
	m.resumeTokenMu.Lock()
	defer m.resumeTokenMu.Unlock()
	return m.unresumableRecoveries
}

// recoveryFixture builds a mongoCDC wired for the unresumable-recovery tests: a
// real checkpoint cache (so a clear is observable as the position disappearing)
// and the one-slot error channel the input reports fatal failures through.
type recoveryFixture struct {
	m     *mongoCDC
	cp    *checkpointCache
	token bson.Raw
}

func newRecoveryFixture(t *testing.T, snapshotParallelism int, onUnresumable string) *recoveryFixture {
	t.Helper()
	const cacheName = "checkpoints"
	res := service.MockResources(service.MockResourcesOptAddCache(cacheName))
	cp := &checkpointCache{cacheEntry{resources: res, cacheName: cacheName, cacheKey: "key"}}
	m := &mongoCDC{
		logger:                 res.Logger(),
		checkpoint:             cp,
		errorChan:              make(chan error, 1),
		snapshotParallelism:    snapshotParallelism,
		onUnresumablePosition:  onUnresumable,
		checkpointWriteTimeout: defaultCheckpointWriteTimeout,
	}
	raw, err := bson.Marshal(bson.M{"_data": "position"})
	require.NoError(t, err)
	return &recoveryFixture{m: m, cp: cp, token: bson.Raw(raw)}
}

// seed writes a checkpoint, so that the next assertion can tell "kept" from
// "cleared" rather than "never there".
func (f *recoveryFixture) seed(t *testing.T) {
	t.Helper()
	require.NoError(t, f.cp.Store(t.Context(), f.token))
	loaded, err := f.cp.Load(t.Context())
	require.NoError(t, err)
	require.Equal(t, f.token, loaded)
}

func (f *recoveryFixture) stored(t *testing.T) bson.Raw {
	t.Helper()
	loaded, err := f.cp.Load(t.Context())
	require.NoError(t, err)
	return loaded
}

func (f *recoveryFixture) reportedError(t *testing.T) error {
	t.Helper()
	select {
	case err := <-f.m.errorChan:
		return err
	default:
		return nil
	}
}

// TestUnresumableRecoveryBreaksAfterConsecutiveRecoveries pins the livelock
// breaker. The sequence it guards is: a snapshot outlives the oplog window, so
// the position checkpointed when it finishes has already aged out, the stream
// fails to open on it, recovery clears it and re-runs the snapshot - which takes
// just as long, producing another dead position. Left alone that repeats forever,
// re-delivering the collection on every pass behind a warning. After
// maxConsecutiveUnresumableRecoveries the input must stop instead, keeping the
// checkpoint and reporting a reason.
func TestUnresumableRecoveryBreaksAfterConsecutiveRecoveries(t *testing.T) {
	f := newRecoveryFixture(t, 1, onUnresumablePositionFail) // snapshot enabled: the knob must not apply
	cause := mongo.CommandError{Code: codeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"}

	// The first two recoveries clear and let the snapshot re-run.
	for i := 1; i < maxConsecutiveUnresumableRecoveries; i++ {
		f.seed(t)
		f.m.recoverFromUnresumablePosition(t.Context(), cause)
		require.Nil(t, f.stored(t), "recovery %d must clear the dead position", i)
		require.NoError(t, f.reportedError(t), "recovery %d must not fail the input", i)
	}

	// The next one refuses: the position is kept and the input is failed with a
	// reason naming the churn rather than the generic stream error.
	f.seed(t)
	f.m.recoverFromUnresumablePosition(t.Context(), cause)
	require.Equal(t, f.token, f.stored(t), "the breaker must keep the checkpoint so the input stops churning")
	err := f.reportedError(t)
	require.ErrorIs(t, err, errUnresumableChurnRefused)
	require.ErrorAs(t, err, &mongo.CommandError{}, "the reported error must still carry the server's cause")

	// And it stays refused on every later reconnect, with the counter pinned rather
	// than growing without bound.
	f.m.recoverFromUnresumablePosition(t.Context(), cause)
	require.Equal(t, f.token, f.stored(t), "the refusal must hold across reconnects")
	require.Equal(t, maxConsecutiveUnresumableRecoveries, f.m.recoveryCount())
}

// TestUnresumableRecoveryIncrementalCountsAsSnapshot pins that
// incremental_snapshot.enabled, which excludes stream_snapshot and so leaves
// snapshotParallelism at 0, still recovers by clearing the position and reading
// every collection again, rather than applying on_unresumable_position: fail.
func TestUnresumableRecoveryIncrementalCountsAsSnapshot(t *testing.T) {
	f := newRecoveryFixture(t, 0, onUnresumablePositionFail)
	f.m.incremental = true
	cause := mongo.CommandError{Code: codeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"}

	f.seed(t)
	f.m.recoverFromUnresumablePosition(t.Context(), cause)
	require.Nil(t, f.stored(t), "recovery must clear the dead position so the incremental snapshot reads everything again")
	require.NoError(t, f.reportedError(t), "on_unresumable_position must not apply while an incremental snapshot is enabled")
}

// TestUnresumableRecoveryCounterResetsOnStreamProgress is the other half of the
// breaker: it may only fire on *consecutive* recoveries, so a run where the
// stream genuinely advanced must not count towards it. Streaming progress is
// signalled by commitResumeToken accepting a live-generation token, which is
// reached only from the streaming phase - snapshot completion writes the position
// directly, precisely so that it cannot reset the counter (every pass of the
// re-snapshot loop completes a snapshot, so resetting there would disable the
// breaker).
func TestUnresumableRecoveryCounterResetsOnStreamProgress(t *testing.T) {
	f := newRecoveryFixture(t, 1, onUnresumablePositionFail)
	cause := mongo.CommandError{Code: codeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"}

	// Two recoveries, taking the count to one short of the limit.
	for range maxConsecutiveUnresumableRecoveries - 1 {
		f.seed(t)
		f.m.recoverFromUnresumablePosition(t.Context(), cause)
	}
	require.Equal(t, maxConsecutiveUnresumableRecoveries-1, f.m.recoveryCount())

	// The stream then opens and advances past the recovered position.
	progress, err := bson.Marshal(bson.M{"_data": "advanced"})
	require.NoError(t, err)
	require.NoError(t, f.m.commitResumeToken(t.Context(), f.m.tokenEpoch, bson.Raw(progress)))
	require.Zero(t, f.m.recoveryCount(), "stream progress must reset the consecutive count")

	// So the budget is whole again: the next recoveries clear rather than refuse.
	for i := 1; i < maxConsecutiveUnresumableRecoveries; i++ {
		f.seed(t)
		f.m.recoverFromUnresumablePosition(t.Context(), cause)
		require.Nil(t, f.stored(t), "recovery %d after progress must clear", i)
		require.NoError(t, f.reportedError(t))
	}
}

// TestUnresumableRecoveryStaleAckDoesNotResetBreaker guards the reset signal
// itself. Acks outlive the generation they were created under, so a late one can
// resolve after a recovery; it is already dropped for checkpointing purposes, and
// it must not launder itself into evidence of progress either.
func TestUnresumableRecoveryStaleAckDoesNotResetBreaker(t *testing.T) {
	f := newRecoveryFixture(t, 1, onUnresumablePositionFail)
	stale := f.m.beginTokenEpoch(nil)

	f.seed(t)
	f.m.recoverFromUnresumablePosition(t.Context(), mongo.CommandError{Code: codeChangeStreamHistoryLost})
	require.Equal(t, 1, f.m.recoveryCount())

	token, err := bson.Marshal(bson.M{"_data": "late"})
	require.NoError(t, err)
	require.NoError(t, f.m.commitResumeToken(t.Context(), stale, bson.Raw(token)))
	require.Equal(t, 1, f.m.recoveryCount(), "a superseded ack proves nothing about the new generation")
}

// TestUnresumableRecoveryWithoutSnapshot covers on_unresumable_position, which
// only governs the case where recovery cannot be lossless: no snapshot to re-run
// means clearing the position skips every change since it died.
func TestUnresumableRecoveryWithoutSnapshot(t *testing.T) {
	cause := mongo.CommandError{Code: codeChangeStreamHistoryLost, Name: "ChangeStreamHistoryLost"}

	t.Run("fail keeps the checkpoint and stops the input", func(t *testing.T) {
		f := newRecoveryFixture(t, 0, onUnresumablePositionFail)
		f.seed(t)
		f.m.recoverFromUnresumablePosition(t.Context(), cause)
		require.Equal(t, f.token, f.stored(t), "the default must preserve the checkpoint for inspection")
		err := f.reportedError(t)
		require.ErrorIs(t, err, errUnresumableGapRefused)
		require.ErrorAs(t, err, &mongo.CommandError{})

		// A configuration that never clears must not accumulate breaker state: the
		// two refusals are different failures and must not report each other.
		require.Zero(t, f.m.recoveryCount())

		// Repeating the failure keeps reporting the same actionable reason.
		f.m.recoverFromUnresumablePosition(t.Context(), cause)
		require.Equal(t, f.token, f.stored(t))
		require.ErrorIs(t, f.reportedError(t), errUnresumableGapRefused)
	})

	t.Run("reset clears the checkpoint and skips the gap", func(t *testing.T) {
		f := newRecoveryFixture(t, 0, onUnresumablePositionReset)
		f.seed(t)
		f.m.recoverFromUnresumablePosition(t.Context(), cause)
		require.Nil(t, f.stored(t), "reset opts into clearing and streaming from now")
		require.NoError(t, f.reportedError(t), "reset is a warning, not a failure")
	})
}

// TestUnresumablePositionFieldDefaultsToFail pins the default, which is the whole
// point of the field: skipping changes has to be opted into, never inherited.
func TestUnresumablePositionFieldDefaultsToFail(t *testing.T) {
	parsed, err := spec().ParseYAML(`
url: mongodb://localhost:27017
database: foo
collections: [bar]
checkpoint_cache: baz
`, nil)
	require.NoError(t, err)
	mode, err := parsed.FieldString(fieldOnUnresumablePosition)
	require.NoError(t, err)
	require.Equal(t, onUnresumablePositionFail, mode)
}

// TestCheckpointWriteTimeoutField covers the field that replaced the hard-coded
// bound, including the rejection of a non-positive one: these writes run on a
// context detached from the read loop's, so zero would not mean "unbounded" but
// "already expired", silently dropping the post-snapshot checkpoint.
func TestCheckpointWriteTimeoutField(t *testing.T) {
	parse := func(t *testing.T, extra string) (*service.ParsedConfig, error) {
		t.Helper()
		return spec().ParseYAML(`
url: mongodb://localhost:27017
database: foo
collections: [bar]
checkpoint_cache: baz
`+extra, nil)
	}

	parsed, err := parse(t, "")
	require.NoError(t, err)
	d, err := parsed.FieldDuration(fieldCheckpointWriteTimeout)
	require.NoError(t, err)
	require.Equal(t, defaultCheckpointWriteTimeout, d, "the default must match the bound this replaced")

	parsed, err = parse(t, "checkpoint_write_timeout: 45s\n")
	require.NoError(t, err)
	d, err = parsed.FieldDuration(fieldCheckpointWriteTimeout)
	require.NoError(t, err)
	require.Equal(t, 45*time.Second, d)

	res := service.MockResources(service.MockResourcesOptAddCache("baz"))
	license.InjectTestService(res)
	parsed, err = parse(t, "checkpoint_write_timeout: 0s\n")
	require.NoError(t, err)
	_, err = newMongoCDC(parsed, res)
	require.ErrorContains(t, err, fieldCheckpointWriteTimeout)
}

func TestBeginTokenEpochAdvancesAndInstallsToken(t *testing.T) {
	m := &mongoCDC{checkpointWriteTimeout: defaultCheckpointWriteTimeout}
	loaded := bson.Raw{5, 0, 0, 0, 0}

	first := m.beginTokenEpoch(loaded)
	m.resumeTokenMu.Lock()
	require.Equal(t, loaded, m.resumeToken, "the loaded checkpoint becomes the generation's starting position")
	m.resumeTokenMu.Unlock()

	second := m.beginTokenEpoch(nil)
	require.Greater(t, second, first, "each generation must be distinguishable from the last")
	m.resumeTokenMu.Lock()
	require.Nil(t, m.resumeToken, "clearing installs no position")
	m.resumeTokenMu.Unlock()
}

const incSnapshotTestConfig = `
url: mongodb://localhost:27017
database: foo
collections: [bar]
checkpoint_cache: baz
`

func TestIncrementalSnapshotConfigRejected(t *testing.T) {
	tests := []struct {
		name        string
		extra       string
		errContains string
	}{
		{
			name: "signal collection is a streamed collection",
			extra: `incremental_snapshot:
  enabled: true
signal_collection_name: bar
`,
			errContains: "field signal_collection_name must not name one of the streamed collections",
		},
		{
			name: "progress key equals checkpoint_key",
			extra: `checkpoint_key: same
incremental_snapshot:
  enabled: true
  checkpoint_cache_key: same
`,
			errContains: "field incremental_snapshot.checkpoint_cache_key must differ from checkpoint_key",
		},
		{
			name: "incremental with stream_snapshot",
			extra: `stream_snapshot: true
incremental_snapshot:
  enabled: true
`,
			errContains: "stream_snapshot and incremental_snapshot.enabled are mutually exclusive snapshot modes",
		},
		{
			name: "chunk_size below one",
			extra: `incremental_snapshot:
  enabled: true
  chunk_size: 0
`,
			errContains: "field incremental_snapshot.chunk_size must be greater or equal to 1",
		},
		{
			name: "chunk_size above checkpoint_limit",
			extra: `checkpoint_limit: 100
incremental_snapshot:
  enabled: true
  chunk_size: 101
`,
			errContains: "field incremental_snapshot.chunk_size (101) must not exceed checkpoint_limit (100)",
		},
		{
			name: "negative retry_cooldown",
			extra: `incremental_snapshot:
  enabled: true
  retry_cooldown: -1s
`,
			errContains: "field incremental_snapshot.retry_cooldown must not be negative",
		},
		{
			// A signal collection reads on demand with the same chunk
			// settings, so they are checked without enabled too.
			name: "chunk_size above checkpoint_limit with only a signal collection",
			extra: `checkpoint_limit: 100
signal_collection_name: signals
incremental_snapshot:
  chunk_size: 101
`,
			errContains: "field incremental_snapshot.chunk_size (101) must not exceed checkpoint_limit (100)",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := spec().ParseYAML(incSnapshotTestConfig+tc.extra, nil)
			require.NoError(t, err)
			res := service.MockResources(service.MockResourcesOptAddCache("baz"))
			license.InjectTestService(res)
			_, err = newMongoCDC(parsed, res)
			require.ErrorContains(t, err, tc.errContains)
		})
	}
}

func TestIncrementalSnapshotConfigAccepted(t *testing.T) {
	tests := []struct {
		name            string
		extra           string
		wantIncremental bool
		wantKey         string
		wantChunkSize   int
		wantCooldown    time.Duration
		wantSignal      string
	}{
		{
			name: "defaults derive the progress key from checkpoint_key",
			extra: `incremental_snapshot:
  enabled: true
`,
			wantIncremental: true,
			wantKey:         "mongodb_cdc_checkpoint" + incSnapshotKeySuffix,
			wantChunkSize:   defaultIncSnapshotChunkSize,
			wantCooldown:    defaultIncSnapshotRetryCooldown,
		},
		{
			name: "custom checkpoint_key carries into the derived key",
			extra: `incremental_snapshot:
  enabled: true
checkpoint_key: mine
`,
			wantIncremental: true,
			wantKey:         "mine" + incSnapshotKeySuffix,
			wantChunkSize:   defaultIncSnapshotChunkSize,
			wantCooldown:    defaultIncSnapshotRetryCooldown,
		},
		{
			name: "explicit settings",
			extra: `signal_collection_name: signals
incremental_snapshot:
  enabled: true
  chunk_size: 10
  checkpoint_cache_key: progress
  retry_cooldown: 0s
`,
			wantIncremental: true,
			wantKey:         "progress",
			wantChunkSize:   10,
			wantCooldown:    0,
			wantSignal:      "signals",
		},
		{
			name: "stream_snapshot keeps the store so it can discard stale progress",
			extra: `stream_snapshot: true
`,
			wantKey: "mongodb_cdc_checkpoint" + incSnapshotKeySuffix,
		},
		{
			name: "a signal collection without enabled carries the chunk settings for on-demand reads",
			extra: `stream_snapshot: true
signal_collection_name: signals
incremental_snapshot:
  chunk_size: 10
`,
			wantKey:       "mongodb_cdc_checkpoint" + incSnapshotKeySuffix,
			wantChunkSize: 10,
			wantCooldown:  defaultIncSnapshotRetryCooldown,
			wantSignal:    "signals",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := spec().ParseYAML(incSnapshotTestConfig+tc.extra, nil)
			require.NoError(t, err)
			res := service.MockResources(service.MockResourcesOptAddCache("baz"))
			license.InjectTestService(res)
			_, err = newMongoCDC(parsed, res)
			require.NoError(t, err)

			key, err := parsed.FieldString(fieldCheckpointKey)
			require.NoError(t, err)
			streamSnapshot, err := parsed.FieldBool(fieldStreamSnapshot)
			require.NoError(t, err)
			collections, err := parsed.FieldStringList(fieldCollections)
			require.NoError(t, err)
			limit, err := parsed.FieldInt(fieldCheckpointLimit)
			require.NoError(t, err)
			m := &mongoCDC{
				logger:          res.Logger(),
				collections:     collections,
				checkpointLimit: limit,
				checkpoint:      &checkpointCache{cacheEntry{resources: res, cacheName: "baz", cacheKey: key}},
			}
			require.NoError(t, m.parseIncrementalSnapshot(parsed, streamSnapshot, "baz"))
			require.Equal(t, tc.wantIncremental, m.incremental)
			require.NotNil(t, m.incStateStore)
			require.Equal(t, tc.wantKey, m.incStateStore.cacheKey)
			require.Equal(t, tc.wantChunkSize, m.incChunkSize)
			require.Equal(t, tc.wantCooldown, m.incRetryCooldown)
			require.Equal(t, tc.wantSignal, m.signalCollection)
		})
	}
}

func TestIdlePositionOfMergedStreamInTransaction(t *testing.T) {
	// A transaction at T writes foo 1, bar 2 and foo 3. Once bar returned 2
	// but did not poll again, the merge releases 1 and 2 and holds 3. An idle
	// position at T would tell the incremental snapshot that every change at
	// T was emitted, while foo 3 is still to come.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B042C01000000")
	mustAddEvent(t, o, 1, "820000000A000000012B042C01000001")
	mustAddEvent(t, o, 0, "820000000A000000012B042C01000002")
	require.Equal(t, "820000000A000000012B042C01000000", nextData(o))
	require.Equal(t, "820000000A000000012B042C01000001", nextData(o))
	require.Empty(t, nextData(o))

	pos, err := idlePosition(o.resumeToken(), o.current().Lookup("_id").Document())
	require.NoError(t, err)
	assert.Equal(t, bson.Timestamp{T: 10, I: 0}, pos)
}

func TestIdlePosition(t *testing.T) {
	tests := []struct {
		name      string
		token     bson.Raw
		lastEvent bson.Raw
		want      bson.Timestamp
		wantErr   bool
	}{
		{
			name:  "post-batch token after a start without position",
			token: resumeToken("820000000A000000012B0429"),
			want:  bson.Timestamp{T: 10, I: 1},
		},
		{
			name:      "post-batch token after an event",
			token:     resumeToken("8200000014000000012B0429"),
			lastEvent: resumeToken("820000000A000000012B042C01000000"),
			want:      bson.Timestamp{T: 20, I: 1},
		},
		{
			// The rest of its transaction shares its time.
			name:      "token of the last event",
			token:     resumeToken("820000000A000000012B042C01000000"),
			lastEvent: resumeToken("820000000A000000012B042C01000000"),
			want:      bson.Timestamp{T: 10, I: 0},
		},
		{
			name:    "token that does not parse",
			token:   resumeToken("not hex"),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := idlePosition(tt.token, tt.lastEvent)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestClientOptionsSizesPoolInCollectionScope(t *testing.T) {
	// Each change stream holds a pooled connection while it waits. The pool
	// must have room for all the streams. A smaller maxPoolSize in the URL
	// shows only as latency, so the input must warn of it, once, although
	// each reconnect builds a client.
	tests := []struct {
		name             string
		uri              string
		collectionScope  bool
		collections      int
		signalCollection string
		wantMaxPoolSize  *uint64
		wantWarnings     int
	}{
		{
			name:            "database scope keeps the driver default",
			uri:             "mongodb://localhost:27017",
			collectionScope: false,
			collections:     200,
			wantMaxPoolSize: nil,
			wantWarnings:    0,
		},
		{
			name:            "few collections keep the driver default size",
			uri:             "mongodb://localhost:27017",
			collectionScope: true,
			collections:     2,
			wantMaxPoolSize: new(uint64(100)),
			wantWarnings:    0,
		},
		{
			name:            "many collections grow the pool",
			uri:             "mongodb://localhost:27017",
			collectionScope: true,
			collections:     200,
			wantMaxPoolSize: new(uint64(211)),
			wantWarnings:    0,
		},
		{
			name:             "signal collection needs one more stream",
			uri:              "mongodb://localhost:27017",
			collectionScope:  true,
			collections:      200,
			signalCollection: "signals",
			wantMaxPoolSize:  new(uint64(212)),
			wantWarnings:     0,
		},
		{
			name:            "small maxPoolSize in the URL warns",
			uri:             "mongodb://localhost:27017/?maxPoolSize=50",
			collectionScope: true,
			collections:     200,
			wantMaxPoolSize: new(uint64(50)),
			wantWarnings:    1,
		},
		{
			name:            "large maxPoolSize in the URL",
			uri:             "mongodb://localhost:27017/?maxPoolSize=500",
			collectionScope: true,
			collections:     200,
			wantMaxPoolSize: new(uint64(500)),
			wantWarnings:    0,
		},
		{
			name:            "maxPoolSize 0 in the URL is no limit",
			uri:             "mongodb://localhost:27017/?maxPoolSize=0",
			collectionScope: true,
			collections:     200,
			wantMaxPoolSize: new(uint64(0)),
			wantWarnings:    0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logCapture{}
			m := &mongoCDC{
				collectionScope:     tt.collectionScope,
				collections:         make([]string, tt.collections),
				signalCollection:    tt.signalCollection,
				snapshotParallelism: 1,
				logger:              service.NewLoggerFromSlog(slog.New(logs)),
			}
			var o *options.ClientOptions
			for range 2 {
				o = options.Client().ApplyURI(tt.uri)
				m.clientOptions(o)
			}
			assert.Equal(t, tt.wantMaxPoolSize, o.MaxPoolSize)
			assert.Len(t, logs.matching("maxPoolSize"), tt.wantWarnings)
		})
	}
}
