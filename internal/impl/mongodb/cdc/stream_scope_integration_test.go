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
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/license"
)

// rootAuth is the YAML of the container's root credentials.
const rootAuth = "username: mongoadmin\n  password: secret"

// newScopedHarness is newIncrementalHarness with the collections created and
// a user, scopedAuth(h), with the privileges that the stream_scope docs give
// for the collection scope: listCollections on the database, and find and
// changeStream on each collection only.
func newScopedHarness(t *testing.T, collections ...string) *incrementalHarness {
	t.Helper()
	h := newIncrementalHarness(t)
	privileges := bson.A{bson.M{
		"resource": bson.M{"db": h.db.Name(), "collection": ""},
		"actions":  bson.A{"listCollections"},
	}}
	for _, c := range collections {
		h.db.CreateCollection(t, c)
		privileges = append(privileges, bson.M{
			"resource": bson.M{"db": h.db.Name(), "collection": c},
			"actions":  bson.A{"find", "changeStream"},
		})
	}
	admin := h.db.Client().Database("admin")
	role := h.db.Name() + "_cdc"
	dropUserAndRole := func(ctx context.Context) {
		_ = admin.RunCommand(ctx, bson.D{{Key: "dropUser", Value: role}}).Err()
		_ = admin.RunCommand(ctx, bson.D{{Key: "dropRole", Value: role}}).Err()
	}
	// A run with -count or an aborted run may have left them.
	dropUserAndRole(t.Context())
	t.Cleanup(func() { dropUserAndRole(context.Background()) })
	require.NoError(t, admin.RunCommand(t.Context(), bson.D{
		{Key: "createRole", Value: role},
		{Key: "privileges", Value: privileges},
		{Key: "roles", Value: bson.A{}},
	}).Err())
	require.NoError(t, admin.RunCommand(t.Context(), bson.D{
		{Key: "createUser", Value: role},
		{Key: "pwd", Value: "scoped"},
		{Key: "roles", Value: bson.A{role}},
	}).Err())
	return h
}

// scopedAuth is the YAML of the credentials of the user newScopedHarness
// created.
func scopedAuth(h *incrementalHarness) string {
	return "username: '" + h.db.Name() + "_cdc'\n  password: scoped"
}

// streamAs builds a pipeline from input with $AUTH replaced by auth.
func streamAs(h *incrementalHarness, auth, input string) *streamHelper {
	return h.stream(strings.ReplaceAll(input, "$AUTH", auth))
}

// waitForStreams waits until the input has n change stream cursors open on
// the harness database. A stream returns every change made after its cursor
// opened, so the writes that follow are streamed.
func waitForStreams(t *testing.T, h *incrementalHarness, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		got, err := openCursors(t.Context(), h.db.Database)
		return err == nil && got >= n
	}, 30*time.Second, 50*time.Millisecond)
}

// storedToken returns the resume token in the checkpoint cache, nil when
// there is none. The file cache keeps each key in a file of that name. It
// returns an error, not a test failure, so that a require.Eventually
// condition can call it.
func (h *incrementalHarness) storedToken() (bson.Raw, error) {
	b, err := os.ReadFile(filepath.Join(h.cacheDir, "mongodb_cdc_checkpoint"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var token bson.Raw
	if err := bson.UnmarshalExtJSON(b, true, &token); err != nil {
		return nil, err
	}
	return token, nil
}

func TestIntegrationMongoCDCStreamScopeCollection(t *testing.T) {
	t.Parallel()
	h := newScopedHarness(t, "foo", "bar", "signals")
	h.db.CreateCollection(t, "other")
	h.db.InsertOne(t, "foo", bson.M{"_id": 1, "data": "snapshot"})
	stream := streamAs(h, scopedAuth(h), `
mongodb_cdc:
  url: '$URI'
  database: '$DATABASE'
  $AUTH
  stream_scope: collection
  stream_snapshot: true
  checkpoint_cache: $CACHE
  json_marshal_mode: relaxed
  signal_collection_name: signals
  collections:
    - foo
    - bar
`)
	wait := stream.RunAsync(t)
	h.output.WaitForMessages(t, 1)
	h.db.InsertOne(t, "foo", bson.M{"_id": 2, "data": "a"})
	h.db.InsertOne(t, "other", bson.M{"_id": 3, "data": "not watched"})
	h.db.InsertOne(t, "bar", bson.M{"_id": 4, "data": "b"})
	h.db.InsertOne(t, "foo", bson.M{"_id": 5, "data": "c"})
	h.db.InsertOne(t, "signals", bson.M{"type": "log", "data": bson.M{"message": "hello"}})
	h.output.WaitForMessages(t, 5)
	stream.Stop(t)
	wait()

	msgs := h.output.Messages(t)
	require.Equal(t, []any{
		map[string]any{"_id": json.Number("1"), "data": "snapshot"},
		map[string]any{"_id": json.Number("2"), "data": "a"},
		map[string]any{"_id": json.Number("4"), "data": "b"},
		map[string]any{"_id": json.Number("5"), "data": "c"},
	}, msgs[:4])
	require.Equal(t, []string{"foo", "foo", "bar", "foo", "signals"}, h.output.Collections(t))
}

func TestIntegrationMongoCDCStreamScopeSwitchKeepsCheckpoint(t *testing.T) {
	t.Parallel()
	h := newScopedHarness(t, "foo", "bar")
	const input = `
mongodb_cdc:
  url: '$URI'
  database: '$DATABASE'
  $AUTH
  checkpoint_cache: $CACHE
  json_marshal_mode: relaxed
  collections:
    - foo
    - bar
`
	database := streamAs(h, rootAuth, input)
	wait := database.RunAsync(t)
	waitForStreams(t, h, 1)
	h.db.InsertOne(t, "foo", bson.M{"_id": 1, "data": "a"})
	h.db.InsertOne(t, "bar", bson.M{"_id": 2, "data": "b"})
	h.output.WaitForMessages(t, 2)
	database.Stop(t)
	wait()

	// The stored token can be an event of bar. A collection-level stream on
	// foo cannot resumeAfter it: the server reports code 280, which would reset
	// the checkpoint.
	h.db.InsertOne(t, "foo", bson.M{"_id": 3, "data": "c"})
	h.db.InsertOne(t, "bar", bson.M{"_id": 4, "data": "d"})
	collection := streamAs(h, scopedAuth(h)+"\n  stream_scope: collection", input)
	wait = collection.RunAsync(t)
	h.output.WaitForMessages(t, 4)
	// The token of event 5, to tell it from the position stored after it.
	watch, err := h.db.Collection("foo").Watch(t.Context(), mongo.Pipeline{})
	require.NoError(t, err)
	defer watch.Close(context.Background())
	h.db.InsertOne(t, "foo", bson.M{"_id": 5, "data": "e"})
	h.output.WaitForMessages(t, 5)
	require.Eventually(t, func() bool { return watch.TryNext(t.Context()) }, 10*time.Second, 10*time.Millisecond)
	event5, err := newMergePosition(watch.Current.Lookup("_id").Document())
	require.NoError(t, err)
	// The idle merged stream stores a post-batch position of a
	// collection-level stream, which the database-level stream resumes next.
	require.Eventually(t, func() bool {
		stored, err := h.storedToken()
		if err != nil || stored == nil {
			return false
		}
		pos, err := newMergePosition(stored)
		return err == nil && pos.after(event5)
	}, 10*time.Second, 50*time.Millisecond)
	collection.Stop(t)
	wait()

	h.db.InsertOne(t, "bar", bson.M{"_id": 6, "data": "f"})
	database = streamAs(h, rootAuth, input)
	wait = database.RunAsync(t)
	h.output.WaitForMessages(t, 6)
	database.Stop(t)
	wait()

	require.Equal(t, []any{
		map[string]any{"_id": json.Number("1"), "data": "a"},
		map[string]any{"_id": json.Number("2"), "data": "b"},
		map[string]any{"_id": json.Number("3"), "data": "c"},
		map[string]any{"_id": json.Number("4"), "data": "d"},
		map[string]any{"_id": json.Number("5"), "data": "e"},
		map[string]any{"_id": json.Number("6"), "data": "f"},
	}, h.output.Messages(t))
}

func TestIntegrationMongoCDCStreamScopeCollectionDropAndRecreate(t *testing.T) {
	// A drop ends a collection-level stream with an invalidate event. The
	// other collections must keep flowing while the collection is gone, a
	// restart in either scope must resume after the drop, and the collection
	// must be seen again once it is created.
	t.Parallel()
	h := newScopedHarness(t, "foo", "bar")
	const input = `
mongodb_cdc:
  url: '$URI'
  database: '$DATABASE'
  $AUTH
  checkpoint_cache: $CACHE
  json_marshal_mode: relaxed
  collections:
    - foo
    - bar
`
	collectionAuth := scopedAuth(h) + "\n  stream_scope: collection"
	stream := streamAs(h, collectionAuth, input)
	wait := stream.RunAsync(t)
	waitForStreams(t, h, 2)
	h.db.InsertOne(t, "foo", bson.M{"_id": 1, "data": "a"})
	h.output.WaitForMessages(t, 1)
	require.NoError(t, h.db.Collection("foo").Drop(t.Context()))
	h.db.InsertOne(t, "bar", bson.M{"_id": 2, "data": "b"})
	h.output.WaitForMessages(t, 2)
	stream.Stop(t)
	wait()

	// The stored position is at or after the drop.
	h.db.InsertOne(t, "foo", bson.M{"_id": 3, "data": "c"})
	stream = streamAs(h, rootAuth, input)
	wait = stream.RunAsync(t)
	h.output.WaitForMessages(t, 3)
	stream.Stop(t)
	wait()

	h.db.InsertOne(t, "bar", bson.M{"_id": 4, "data": "d"})
	stream = streamAs(h, collectionAuth, input)
	wait = stream.RunAsync(t)
	h.output.WaitForMessages(t, 4)
	stream.Stop(t)
	wait()

	require.Equal(t, []any{
		map[string]any{"_id": json.Number("1"), "data": "a"},
		map[string]any{"_id": json.Number("2"), "data": "b"},
		map[string]any{"_id": json.Number("3"), "data": "c"},
		map[string]any{"_id": json.Number("4"), "data": "d"},
	}, h.output.Messages(t))
}

func TestIntegrationMongoCDCStreamScopeSignalCollectionDropped(t *testing.T) {
	// The signal stream keeps only inserts. A drop of the signal collection
	// must not stop the input, or make it read the same drop again on each
	// reconnect.
	t.Parallel()
	h := newScopedHarness(t, "foo", "signals")
	stream := streamAs(h, scopedAuth(h), `
mongodb_cdc:
  url: '$URI'
  database: '$DATABASE'
  $AUTH
  stream_scope: collection
  checkpoint_cache: $CACHE
  json_marshal_mode: relaxed
  signal_collection_name: signals
  collections:
    - foo
`)
	wait := stream.RunAsync(t)
	waitForStreams(t, h, 2)
	h.db.InsertOne(t, "foo", bson.M{"_id": 1, "data": "a"})
	h.output.WaitForMessages(t, 1)
	require.NoError(t, h.db.Collection("signals").Drop(t.Context()))
	h.db.InsertOne(t, "foo", bson.M{"_id": 2, "data": "b"})
	h.db.InsertOne(t, "signals", bson.M{"type": "log", "data": bson.M{"message": "hello"}})
	h.db.InsertOne(t, "foo", bson.M{"_id": 3, "data": "c"})
	h.output.WaitForMessages(t, 4)
	stream.Stop(t)
	wait()

	require.Equal(t, []any{
		map[string]any{"_id": json.Number("1"), "data": "a"},
		map[string]any{"_id": json.Number("2"), "data": "b"},
	}, h.output.Messages(t)[:2])
	require.Equal(t, []string{"foo", "foo", "signals", "foo"}, h.output.Collections(t))
}

func TestIntegrationMongoCDCStreamScopeCollectionRefusesShardedCluster(t *testing.T) {
	// Through mongos, an empty poll can report a position at a cluster time
	// while a shard still holds an event at that time, so the merge cannot
	// guarantee the order. The input must refuse to start.
	integration.CheckSkip(t)
	t.Parallel()
	uri := startShardedCluster(t)
	parsed, err := spec().ParseYAML(`
url: '`+uri+`'
database: refuses_sharded
collections: [foo]
stream_scope: collection
checkpoint_cache: cache
`, nil)
	require.NoError(t, err)
	res := service.MockResources(service.MockResourcesOptAddCache("cache"))
	license.InjectTestService(res)
	input, err := newMongoCDC(parsed, res)
	require.NoError(t, err)
	t.Cleanup(func() { _ = input.Close(context.Background()) })

	require.ErrorContains(t, input.Connect(t.Context()), "sharded cluster")
}

func TestIntegrationMongoCDCStreamScopeCollectionListedTwice(t *testing.T) {
	t.Parallel()
	h := newScopedHarness(t, "foo")
	stream := streamAs(h, scopedAuth(h), `
mongodb_cdc:
  url: '$URI'
  database: '$DATABASE'
  $AUTH
  stream_scope: collection
  checkpoint_cache: $CACHE
  json_marshal_mode: relaxed
  collections:
    - foo
    - foo
`)
	wait := stream.RunAsync(t)
	waitForStreams(t, h, 1)
	// A database-level stream returns each change once, whatever the list. A
	// duplicate would come right after its original, as both have the same
	// resume token.
	h.db.InsertOne(t, "foo", bson.M{"_id": 1, "data": "a"})
	h.db.InsertOne(t, "foo", bson.M{"_id": 2, "data": "b"})
	h.output.WaitForMessages(t, 2)
	stream.Stop(t)
	wait()

	require.Equal(t, []any{
		map[string]any{"_id": json.Number("1"), "data": "a"},
		map[string]any{"_id": json.Number("2"), "data": "b"},
	}, h.output.Messages(t)[:2])
}

func TestIntegrationMongoCDCStreamScopeClosesStreamsOnStop(t *testing.T) {
	t.Parallel()
	h := newScopedHarness(t, "foo", "bar")
	// A poll can wait for read_max_wait, and the close must outlast it, also
	// when it is longer than the usual close timeouts.
	stream := streamAs(h, scopedAuth(h), `
mongodb_cdc:
  url: '$URI'
  database: '$DATABASE'
  $AUTH
  stream_scope: collection
  read_max_wait: 6s
  checkpoint_cache: $CACHE
  collections:
    - foo
    - bar
`)
	wait := stream.RunAsync(t)
	waitForStreams(t, h, 2)
	h.db.InsertOne(t, "foo", bson.M{"_id": 1})
	h.output.WaitForMessages(t, 1)
	n, err := openCursors(t.Context(), h.db.Database)
	require.NoError(t, err)
	require.Positive(t, n)
	stream.Stop(t)
	wait()

	// Each collection stream polls its own server-side cursor. Once the input
	// stops, none may be left.
	require.Eventually(t, func() bool {
		n, err := openCursors(t.Context(), h.db.Database)
		return err == nil && n == 0
	}, 10*time.Second, 100*time.Millisecond)
}

func TestIntegrationMongoCDCDatabaseScopeResumesEventsOfCollectionScope(t *testing.T) {
	// A pipeline can change from stream_scope: collection to database and
	// keep its position. The position can be the token of any event that a
	// collection-level stream returns, also an event that the input skips. A
	// database-level stream must resume after each of these tokens.
	t.Parallel()
	rename := func(t *testing.T, db *mongo.Database, from, to string) {
		t.Helper()
		require.NoError(t, db.Client().Database("admin").RunCommand(t.Context(), bson.D{
			{Key: "renameCollection", Value: db.Name() + "." + from},
			{Key: "to", Value: db.Name() + "." + to},
		}).Err())
	}
	tests := []struct {
		name          string
		watched       string
		setup         func(t *testing.T, db *mongo.Database)
		change        func(t *testing.T, db *mongo.Database)
		wantOperation string
	}{
		{
			name:    "drop of the signal collection",
			watched: "signals",
			setup: func(t *testing.T, db *mongo.Database) {
				require.NoError(t, db.CreateCollection(t.Context(), "signals"))
			},
			change: func(t *testing.T, db *mongo.Database) {
				require.NoError(t, db.Collection("signals").Drop(t.Context()))
			},
			wantOperation: "drop",
		},
		{
			name:    "rename of the signal collection",
			watched: "signals",
			setup: func(t *testing.T, db *mongo.Database) {
				require.NoError(t, db.CreateCollection(t.Context(), "signals"))
			},
			change: func(t *testing.T, db *mongo.Database) {
				rename(t, db, "signals", "old_signals")
			},
			wantOperation: "rename",
		},
		{
			name:    "rename into the signal collection",
			watched: "signals",
			setup: func(t *testing.T, db *mongo.Database) {
				require.NoError(t, db.CreateCollection(t.Context(), "staging"))
			},
			change: func(t *testing.T, db *mongo.Database) {
				rename(t, db, "staging", "signals")
			},
			wantOperation: "rename",
		},
		{
			name:    "rename into a watched collection",
			watched: "bar",
			setup: func(t *testing.T, db *mongo.Database) {
				require.NoError(t, db.Collection("bar").Drop(t.Context()))
				require.NoError(t, db.CreateCollection(t.Context(), "staging"))
			},
			change: func(t *testing.T, db *mongo.Database) {
				rename(t, db, "staging", "bar")
			},
			wantOperation: "rename",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newMergeITDB(t)
			tt.setup(t, db)
			watch, err := db.Collection(tt.watched).Watch(t.Context(), mongo.Pipeline{})
			require.NoError(t, err)
			defer watch.Close(context.Background())
			tt.change(t, db)
			require.Eventually(t, func() bool { return watch.TryNext(t.Context()) }, 10*time.Second, 10*time.Millisecond)
			require.Equal(t, tt.wantOperation, watch.Current.Lookup("operationType").StringValue())
			token := slices.Clone(watch.Current.Lookup("_id").Document())
			_, err = db.Collection("foo").InsertOne(t.Context(), bson.M{"_id": 1})
			require.NoError(t, err)

			m := &mongoCDC{db: db, collections: mergeITCollections, signalCollection: "signals"}
			stream, err := m.openChangeStream(t.Context(), m.signalCollection, options.ChangeStream().SetMaxAwaitTime(mergeITMaxAwaitTime), streamStart{after: token})
			require.NoError(t, err)
			defer stream.Close(context.Background())
			require.Eventually(t, func() bool {
				return stream.TryNext(t.Context()) || stream.Err() != nil
			}, 10*time.Second, 10*time.Millisecond)
			require.NoError(t, stream.Err())
			assert.Equal(t, "foo", stream.Current().Lookup("ns", "coll").StringValue())
		})
	}
}
