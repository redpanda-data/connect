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
