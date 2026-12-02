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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/redpanda-data/benthos/v4/public/service/integration"
)

// These tests merge real collection-level streams, without the input, so
// that the order, resume and close rules are checked on the tokens and
// cursors of a real server.

// mergeITMaxAwaitTime is the maxAwaitTime of the streams in these tests, the
// default read_max_wait.
const mergeITMaxAwaitTime = time.Second

// newMergeITDB returns an empty database of the shared replica set with the
// collections foo and bar.
func newMergeITDB(t *testing.T) *mongo.Database {
	t.Helper()
	integration.CheckSkip(t)
	_, client := startMongoContainer(t)
	db := client.Database(testDatabaseName(t))
	require.NoError(t, db.Drop(t.Context()))
	for _, c := range []string{"foo", "bar"} {
		require.NoError(t, db.CreateCollection(t.Context(), c))
	}
	return db
}

// mergeCollections opens a collection-level stream on each collection with
// opts, and merges them from start.
func mergeCollections(t *testing.T, db *mongo.Database, start bson.Raw, opts *options.ChangeStreamOptionsBuilder, collections ...string) *mergedChangeStream {
	t.Helper()
	subs := make([]changeStream, len(collections))
	for i, c := range collections {
		cs, err := db.Collection(c).Watch(t.Context(), mongo.Pipeline{}, opts.SetMaxAwaitTime(mergeITMaxAwaitTime))
		require.NoError(t, err)
		subs[i] = driverChangeStream{cs}
	}
	m, err := newMergedChangeStream(subs, start, 100, mergeITMaxAwaitTime)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*mergeITMaxAwaitTime)
		defer cancel()
		_ = m.Close(ctx)
	})
	return m
}

// readTokens returns the _id._data of the next n events of s.
func readTokens(t *testing.T, s changeStream, n int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var tokens []string
	for len(tokens) < n {
		if !s.TryNext(ctx) {
			require.NoError(t, s.Err())
			require.False(t, s.Closed())
			continue
		}
		tokens = append(tokens, s.Current().Lookup("_id", "_data").StringValue())
	}
	return tokens
}

// writeWithTransaction inserts foo 1, bar 2 and foo 3 in one transaction, so
// that the three events have the same cluster time, then bar 4 on its own.
func writeWithTransaction(t *testing.T, db *mongo.Database) {
	t.Helper()
	sess, err := db.Client().StartSession()
	require.NoError(t, err)
	defer sess.EndSession(context.Background())
	_, err = sess.WithTransaction(t.Context(), func(ctx context.Context) (any, error) {
		for _, w := range []struct {
			coll string
			id   int
		}{{"foo", 1}, {"bar", 2}, {"foo", 3}} {
			if _, err := db.Collection(w.coll).InsertOne(ctx, bson.M{"_id": w.id}); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	require.NoError(t, err)
	_, err = db.Collection("bar").InsertOne(t.Context(), bson.M{"_id": 4})
	require.NoError(t, err)
}

// watchDatabase opens a database-level stream on foo and bar.
func watchDatabase(t *testing.T, db *mongo.Database) changeStream {
	t.Helper()
	cs, err := db.Watch(t.Context(), changeStreamFilter([]string{"foo", "bar"}, ""), options.ChangeStream().SetMaxAwaitTime(mergeITMaxAwaitTime))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close(context.Background()) })
	return driverChangeStream{cs}
}

func TestIntegrationMergedChangeStreamOrdersLikeDatabaseStream(t *testing.T) {
	// The merge orders by resume token, on the assumption that token order is
	// the order of a database-level stream, also inside a transaction across
	// collections. Only a real server shows that.
	t.Parallel()
	db := newMergeITDB(t)
	database := watchDatabase(t, db)
	ts, err := resumeTokenTimestamp(database.ResumeToken())
	require.NoError(t, err)
	merged := mergeCollections(t, db, nil, options.ChangeStream().SetStartAtOperationTime(&ts), "foo", "bar")

	writeWithTransaction(t, db)
	want := readTokens(t, database, 4)
	assert.Equal(t, want, readTokens(t, merged, 4))
}

func TestIntegrationMergedChangeStreamResumesFromTokenOfOtherCollection(t *testing.T) {
	// The stored token can be an event of bar, in the middle of a transaction.
	// Every stream starts at its cluster time, and the merge must return
	// exactly the events after it: none lost, none repeated.
	t.Parallel()
	db := newMergeITDB(t)
	database := watchDatabase(t, db)
	writeWithTransaction(t, db)
	events := readTokens(t, database, 4)
	// The token of bar 2, the second event of the transaction.
	stored := resumeToken(events[1])

	ts, err := resumeTokenTimestamp(stored)
	require.NoError(t, err)
	merged := mergeCollections(t, db, stored, options.ChangeStream().SetStartAtOperationTime(&ts), "foo", "bar")
	assert.Equal(t, events[2:], readTokens(t, merged, 2))

	// Nothing else: a repeated event would come out in the next rounds.
	for range 2 {
		require.False(t, merged.TryNext(t.Context()), "unexpected event %v", merged.Current())
		require.NoError(t, merged.Err())
	}
}

func TestIntegrationMergedChangeStreamReleasesWriteOnQuietDatabase(t *testing.T) {
	// The docs say a change event waits for up to read_max_wait. On a quiet
	// database, the idle stream's post-batch token may not pass the write
	// until the next oplog entry, which the server can write 10 s later.
	t.Parallel()
	db := newMergeITDB(t)
	merged := mergeCollections(t, db, nil, options.ChangeStream(), "foo", "bar")
	// Let both streams go idle.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for range 2 {
		require.False(t, merged.TryNext(ctx))
	}

	_, err := db.Collection("foo").InsertOne(t.Context(), bson.M{"_id": 1})
	require.NoError(t, err)
	start := time.Now()
	for !merged.TryNext(ctx) {
		require.NoError(t, merged.Err())
	}
	elapsed := time.Since(start)
	t.Logf("a lone write took %v to come out of the merge", elapsed)
	assert.Less(t, elapsed, 3*mergeITMaxAwaitTime)
}

func TestIntegrationMergedChangeStreamCloseKillsCursors(t *testing.T) {
	// Each sub-stream holds a server-side cursor. After Close, none may be
	// left, also while the polls wait in a getMore.
	t.Parallel()
	db := newMergeITDB(t)
	merged := mergeCollections(t, db, nil, options.ChangeStream(), "foo", "bar")
	require.Eventually(t, func() bool {
		n, err := openCursors(t.Context(), db)
		return err == nil && n >= 2
	}, 10*time.Second, 50*time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 2*mergeITMaxAwaitTime)
	defer cancel()
	require.NoError(t, merged.Close(ctx))
	require.Eventually(t, func() bool {
		n, err := openCursors(t.Context(), db)
		return err == nil && n == 0
	}, 10*time.Second, 100*time.Millisecond)
}

// openCursors counts the cursors and the operations on them, such as an
// awaiting getMore, in db. It returns the error instead of failing the test,
// so that Eventually conditions can call it.
func openCursors(ctx context.Context, db *mongo.Database) (int, error) {
	cursor, err := db.Client().Database("admin").Aggregate(ctx, []bson.M{
		{"$currentOp": bson.M{"allUsers": true, "idleCursors": true}},
		{"$match": bson.M{"ns": bson.M{"$regex": "^" + db.Name() + `\.`}}},
	})
	if err != nil {
		return 0, err
	}
	var ops []bson.M
	if err := cursor.All(ctx, &ops); err != nil {
		return 0, err
	}
	return len(ops), nil
}
