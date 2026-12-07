// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestChangeStreamFilter(t *testing.T) {
	tests := []struct {
		name             string
		collections      []string
		signalCollection string
		want             []bson.M
	}{
		{
			name:        "collections only",
			collections: []string{"orders", "users"},
			want: []bson.M{{"$match": bson.M{"$or": bson.A{
				bson.M{"ns.coll": bson.M{"$in": []string{"orders", "users"}}},
				bson.M{"operationType": "rename", "to.coll": bson.M{"$in": []string{"orders", "users"}}},
			}}}},
		},
		{
			name:             "signal inserts, drops and renames are matched too",
			collections:      []string{"orders"},
			signalCollection: "signals",
			want: []bson.M{{"$match": bson.M{"$or": bson.A{
				bson.M{"ns.coll": bson.M{"$in": []string{"orders"}}},
				bson.M{"operationType": "rename", "to.coll": bson.M{"$in": []string{"orders", "signals"}}},
				bson.M{"ns.coll": "signals", "operationType": bson.M{"$in": bson.A{"insert", "drop", "rename"}}},
			}}}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, changeStreamFilter(tc.collections, tc.signalCollection))
		})
	}
}

func TestChangeStreamFilterDoesNotAliasCollections(t *testing.T) {
	collections := []string{"orders"}
	filter := changeStreamFilter(collections, "")
	collections[0] = "changed"
	watched := filter[0]["$match"].(bson.M)["$or"].(bson.A)[0].(bson.M)["ns.coll"].(bson.M)["$in"]
	assert.Equal(t, []string{"orders"}, watched)
}

func TestDecodeChangeEventDecodesNestedDocumentsAsMaps(t *testing.T) {
	// The event handling reads ns and fullDocument as bson.M.
	event, err := bson.Marshal(bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "coll", Value: "orders"}}},
	})
	require.NoError(t, err)

	var got bson.M
	require.NoError(t, decodeChangeEvent(event, &got))
	assert.Equal(t, bson.M{"coll": "orders"}, got["ns"])
}

func TestDecodeChangeEventAppliesEveryClientBSONOption(t *testing.T) {
	// decodeChangeEvent applies DefaultDocumentM only. Another option in
	// clientBSONOptions would apply to snapshot reads but not to change
	// events, so the two would decode differently.
	assert.Equal(t, options.BSONOptions{DefaultDocumentM: true}, clientBSONOptions)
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

func TestDatabaseChangeStreamIdlePosition(t *testing.T) {
	// A database-level stream at the token of its last event, or of its
	// start, can still return the other events of that transaction. Past
	// them, its post-batch token covers its own time.
	inner := newFakeStream(resumeToken("820000000A000000012B042C01000000"))
	s := &databaseChangeStream{changeStream: inner, last: resumeToken("820000000A000000012B042C01000000")}

	pos, err := s.IdlePosition()
	require.NoError(t, err)
	assert.Equal(t, bson.Timestamp{T: 10, I: 0}, pos, "at the start")

	inner.event("8200000014000000012B042C01000000", "orders")
	require.True(t, s.TryNext(t.Context()))
	pos, err = s.IdlePosition()
	require.NoError(t, err)
	assert.Equal(t, bson.Timestamp{T: 20, I: 0}, pos, "at the last event")

	inner.poll("8200000014000000012B0429")
	require.False(t, s.TryNext(t.Context()))
	pos, err = s.IdlePosition()
	require.NoError(t, err)
	assert.Equal(t, bson.Timestamp{T: 20, I: 1}, pos, "at a post-batch token")
}
