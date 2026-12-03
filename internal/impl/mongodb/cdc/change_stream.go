// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"bytes"
	"context"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// changeStream is a change stream cursor as the input reads it: the stream
// phase in readFromStream and the start position probe in
// getCurrentResumeToken. It is the subset of *mongo.ChangeStream that they
// use, so that a stream merged from one cursor per collection can stand in
// for the single database-level cursor.
type changeStream interface {
	// TryNext reports whether an event is available as Current. It returns
	// false after an empty poll, when ResumeToken is the stream's position.
	TryNext(ctx context.Context) bool
	// Current is the event TryNext made available. Decode it with
	// decodeChangeEvent.
	Current() bson.Raw
	// ResumeToken is the position to resume after: the current event's token,
	// or the post-batch resume token once the batch is consumed.
	ResumeToken() bson.Raw
	// RemainingBatchLength is the number of events left in the current
	// batch. The input hands a message batch downstream when it reaches 0.
	RemainingBatchLength() int
	// Err is the error that ended the stream, if any.
	Err() error
	// Closed reports whether the server closed the cursor, for example after
	// the database was dropped. A closed stream returns no more events.
	Closed() bool
	// Close releases the server-side cursor.
	Close(ctx context.Context) error
}

// driverChangeStream adapts *mongo.ChangeStream to changeStream.
type driverChangeStream struct {
	*mongo.ChangeStream
}

func (s driverChangeStream) Current() bson.Raw { return s.ChangeStream.Current }

// Closed reports a server-closed cursor through the cursor ID, which the
// driver sets to 0 when the server returns no cursor to continue.
func (s driverChangeStream) Closed() bool { return s.ID() == 0 }

// changeStreamFilter is the pipeline of a database-level stream that only
// returns events of collections and, when signalCollection is set, signal
// inserts.
func changeStreamFilter(collections []string, signalCollection string) []bson.M {
	match := bson.M{"ns.coll": bson.M{"$in": slices.Clone(collections)}}
	if signalCollection != "" {
		// Inserts only: nothing else is a signal, and with document_mode
		// pre_and_post_images the server would fail the whole stream on an
		// update or delete of a signal document, whose collection has no
		// reason to keep images.
		match = bson.M{"$or": bson.A{
			match,
			bson.M{"ns.coll": signalCollection, "operationType": "insert"},
		}}
	}
	return []bson.M{{"$match": match}}
}

// openChangeStream opens the stream over the watched collections. With
// signalCollection set it also returns inserts into that collection, which
// only the stream phase reads.
func (m *mongoCDC) openChangeStream(ctx context.Context, signalCollection string, opts *options.ChangeStreamOptionsBuilder) (changeStream, error) {
	stream, err := m.db.Watch(ctx, changeStreamFilter(m.collections, signalCollection), opts)
	if err != nil {
		return nil, err
	}
	return driverChangeStream{stream}, nil
}

// clientBSONOptions is how every client of this input decodes documents:
// nested documents as bson.M, which the event handling and the snapshot
// reads rely on. decodeChangeEvent applies the same options to the events of
// a stream, which may not come from a driver cursor. A new option here must
// also be applied there, or snapshot documents and change events decode
// differently.
var clientBSONOptions = options.BSONOptions{DefaultDocumentM: true}

// decodeChangeEvent unmarshals a change event into v with clientBSONOptions.
func decodeChangeEvent(event bson.Raw, v any) error {
	dec := bson.NewDecoder(bson.NewDocumentReader(bytes.NewReader(event)))
	dec.DefaultDocumentM()
	return dec.Decode(v)
}
