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
	"testing"

	"github.com/Masterminds/semver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
)

func operationEvent(data, operationType string) bson.Raw {
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: data}}},
		{Key: "operationType", Value: operationType},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

func TestCollectionChangeStreamReopensAfterInvalidate(t *testing.T) {
	dropped := newFakeStream(resumeToken(beforeAll))
	dropped.steps <- fakeStep{event: operationEvent("820000000A000000012B0204", "drop")}
	dropped.steps <- fakeStep{event: operationEvent("820000000A000000012B0404", "invalidate")}
	// Like the driver, a stream opened with startAfter reports that token as
	// its position until it reads further.
	reopened := newFakeStream(resumeToken("820000000A000000012B0404"))
	var startAfter any
	s := &collectionChangeStream{
		changeStream: dropped,
		watch: func(_ context.Context, start *options.ChangeStreamOptionsBuilder) (changeStream, error) {
			var opts options.ChangeStreamOptions
			for _, set := range start.Opts {
				require.NoError(t, set(&opts))
			}
			startAfter = opts.StartAfter
			return reopened, nil
		},
	}
	ctx := t.Context()

	require.True(t, s.TryNext(ctx))
	assert.Equal(t, "drop", s.Current().Lookup("operationType").StringValue())
	require.False(t, s.TryNext(ctx), "the invalidate is not returned")
	require.NoError(t, s.Err())
	assert.Equal(t, int32(1), dropped.closeCalls.Load())
	assert.Equal(t, resumeToken("820000000A000000012B0404"), startAfter)
	// Resuming after an invalidate token is not allowed, so the position stays
	// at the drop.
	assert.Equal(t, "820000000A000000012B0204", s.ResumeToken().Lookup("_data").StringValue())

	reopened.poll("8200000014000000010004")
	require.False(t, s.TryNext(ctx))
	assert.Equal(t, "8200000014000000010004", s.ResumeToken().Lookup("_data").StringValue())
}

func TestCollectionChangeStreamStopsWhenReopenFails(t *testing.T) {
	// After an invalidate event, the stream must reopen. If it cannot, it
	// must return no more events, and its error must name the collection.
	dropped := newFakeStream(resumeToken(beforeAll))
	dropped.steps <- fakeStep{event: operationEvent("820000000A000000012B0404", "invalidate")}
	s := &collectionChangeStream{
		changeStream: dropped,
		name:         "orders",
		watch: func(context.Context, *options.ChangeStreamOptionsBuilder) (changeStream, error) {
			return nil, errors.New("unauthorized")
		},
	}

	require.False(t, s.TryNext(t.Context()))
	require.False(t, s.TryNext(t.Context()))
	require.EqualError(t, s.Err(), "reopening after invalidate: opening change stream on collection orders: unauthorized")
}

func TestCollectionChangeStreamErrorsNameTheCollection(t *testing.T) {
	// The merge only knows its sub-streams by index, so the error must say
	// which collection failed.
	failing := newFakeStream(resumeToken(beforeAll))
	failing.steps <- fakeStep{err: errors.New("connection reset")}
	s := &collectionChangeStream{changeStream: failing, name: "orders"}

	require.False(t, s.TryNext(t.Context()))
	require.EqualError(t, s.Err(), "reading collection orders: connection reset")
}

func TestCollectionChangeStreamOpenErrorNamesTheCollection(t *testing.T) {
	s := &collectionChangeStream{
		name: "orders",
		watch: func(context.Context, *options.ChangeStreamOptionsBuilder) (changeStream, error) {
			return nil, errors.New("unauthorized")
		},
	}
	require.EqualError(t, s.open(t.Context(), options.ChangeStream()), "opening change stream on collection orders: unauthorized")
}

func TestDriverRefusesServersOlderThanTheCollectionScopeSupports(t *testing.T) {
	// collectionChangeStream reopens after an invalidate event with
	// startAfter, which old servers do not have. The input has no version
	// check for this, as the driver refuses servers older than 4.4, the
	// oldest one the collection scope was tested on. If the driver accepts
	// older servers, the collection scope needs a version check.
	minimum := semver.MustParse(topology.MinSupportedMongoDBVersion)
	assert.False(t, minimum.LessThan(semver.MustParse("4.4.0")), "driver minimum %s", minimum)
}

func TestMergeOrderTakesTheInvalidatePollAsTheEndOfTheDrop(t *testing.T) {
	// After an invalidate, TryNext returns false and the position is the
	// drop. The merge takes that empty poll like one at the end of the oplog,
	// so it moves stream 0 to the end of the drop's time. A drop is the only
	// oplog entry at its time, so no event is lost. The first event of the
	// reopened stream comes after it.
	dropped := newFakeStream(resumeToken(beforeAll))
	dropped.steps <- fakeStep{event: operationEvent("820000000A000000012B0204", "drop")}
	dropped.steps <- fakeStep{event: operationEvent("820000000A000000012B0404", "invalidate")}
	reopened := newFakeStream(resumeToken("820000000A000000012B0404"))
	s := &collectionChangeStream{
		changeStream: dropped,
		watch: func(context.Context, *options.ChangeStreamOptionsBuilder) (changeStream, error) {
			return reopened, nil
		},
	}
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	ctx := t.Context()
	mustAddEvent(t, o, 1, "820000000C000000012B0204")

	require.True(t, s.TryNext(ctx))
	_, err := o.addEvent(0, s.Current(), nil, nil)
	require.NoError(t, err)
	require.False(t, s.TryNext(ctx), "the invalidate is not returned")
	require.NoError(t, o.addEmptyPoll(0, s.ResumeToken()))
	assert.Equal(t, "820000000A000000012B0204", nextData(o), "the drop")
	assert.Empty(t, nextData(o), "T12 came out before stream 0 read past it")

	reopened.lastEvent("820000000B000000012B0204", "orders", "820000000D00000001")
	require.True(t, s.TryNext(ctx))
	_, err = o.addEvent(0, s.Current(), s.ResumeToken(), nil)
	require.NoError(t, err, "the first event of the reopened stream is after the drop")
	assert.Equal(t, "820000000B000000012B0204", nextData(o))
	assert.Equal(t, "820000000C000000012B0204", nextData(o))
}
