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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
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
