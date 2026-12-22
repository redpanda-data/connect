// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import "go.mongodb.org/mongo-driver/v2/bson"

func resumeToken(data string) bson.Raw {
	raw, err := bson.Marshal(bson.D{{Key: "_data", Value: data}})
	if err != nil {
		panic(err)
	}
	return raw
}

func changeEvent(data, coll string) bson.Raw {
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: data}}},
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "coll", Value: coll}}},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

// The token _data values in these tests are KeyStrings: 82, then the cluster
// time T and I as 4 bytes each, then (for events) the transaction op index
// and more. Only their byte order matters to the merge.

// beforeAll is a post-batch token before every event in these tests.
const beforeAll = "820000000500000001"
