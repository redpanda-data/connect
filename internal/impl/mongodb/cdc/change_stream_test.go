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
	"go.mongodb.org/mongo-driver/v2/bson"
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
			want: []bson.M{{"$match": bson.M{
				"ns.coll": bson.M{"$in": []string{"orders", "users"}},
			}}},
		},
		{
			name:             "signal inserts are matched too",
			collections:      []string{"orders"},
			signalCollection: "signals",
			want: []bson.M{{"$match": bson.M{"$or": bson.A{
				bson.M{"ns.coll": bson.M{"$in": []string{"orders"}}},
				bson.M{"ns.coll": "signals", "operationType": "insert"},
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
	assert.Equal(t, []string{"orders"}, filter[0]["$match"].(bson.M)["ns.coll"].(bson.M)["$in"])
}
