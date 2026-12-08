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
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/errgroup"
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

// inputStream is the change stream that readFromStream reads: a
// database-level stream, or the merge of the collection-level streams. The
// sub-streams of a merge are not inputStreams: only the merge knows how far
// all of them have returned every change.
type inputStream interface {
	changeStream
	// IdlePosition is the cluster time up to which the stream has returned
	// every change. Call it after an empty poll. Only the stream knows if a
	// change at the time of its ResumeToken can still come.
	IdlePosition() (bson.Timestamp, error)
}

// databaseChangeStream is the database-level stream of stream_scope:
// database, as an inputStream.
type databaseChangeStream struct {
	changeStream
	// last is the token of the last event TryNext returned, or the start
	// until the first event. The other events of its transaction can still
	// come, so it does not cover its own time.
	last bson.Raw
}

// newDatabaseChangeStream wraps s, which opened after the event at start. A
// nil start is a stream that opened at a time, not after an event.
func newDatabaseChangeStream(s changeStream, start bson.Raw) *databaseChangeStream {
	return &databaseChangeStream{changeStream: s, last: slices.Clone(start)}
}

func (s *databaseChangeStream) TryNext(ctx context.Context) bool {
	if !s.changeStream.TryNext(ctx) {
		return false
	}
	s.last = append(s.last[:0], s.Current().Lookup("_id").Document()...)
	return true
}

func (s *databaseChangeStream) IdlePosition() (bson.Timestamp, error) {
	return idlePosition(s.ResumeToken(), s.last)
}

// idlePosition is the time up to which a stream at token, after an empty
// poll, has returned every change. A post-batch token proves its own time.
// The token of the last returned event, or of the start, proves only the
// tick before: the rest of its transaction shares its time, and a merged
// stream can still hold it back.
func idlePosition(token, lastEvent bson.Raw) (bson.Timestamp, error) {
	ts, err := resumeTokenTimestamp(token)
	if err != nil {
		return bson.Timestamp{}, err
	}
	if lastEvent != nil && bytes.Equal(token, lastEvent) {
		return prevTimestamp(ts), nil
	}
	return ts, nil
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
// returns the events of collections and, when signalCollection is set, signal
// inserts. It also returns the other events that the streams of
// stream_scope: collection return, which the input skips. A position stored in
// that scope can be the token of such an event, and a stream cannot resume
// after the token of an event that it does not return.
func changeStreamFilter(collections []string, signalCollection string) []bson.M {
	// The stream of a collection also returns a rename into its name.
	renamedInto := slices.Clone(collections)
	if signalCollection != "" {
		renamedInto = append(renamedInto, signalCollection)
	}
	match := bson.A{
		bson.M{"ns.coll": bson.M{"$in": slices.Clone(collections)}},
		bson.M{"operationType": "rename", "to.coll": bson.M{"$in": renamedInto}},
	}
	if signalCollection != "" {
		// Not updates and deletes: with document_mode pre_and_post_images,
		// the server would fail the whole stream on an update or delete of a
		// signal document, whose collection has no reason to keep images.
		// Drop and rename carry no document image.
		match = append(match, bson.M{
			"ns.coll":       signalCollection,
			"operationType": bson.M{"$in": bson.A{"insert", "drop", "rename"}},
		})
	}
	return []bson.M{{"$match": bson.M{"$or": match}}}
}

// The values of stream_scope.
const (
	streamScopeDatabase   = "database"
	streamScopeCollection = "collection"
)

// streamStart is where a change stream starts: after a resume token, or at an
// operation time. Zero starts it at the current end of the oplog.
type streamStart struct {
	after bson.Raw
	at    *bson.Timestamp
}

// openChangeStream opens the stream over the watched collections. With
// signalCollection set it also returns inserts into that collection, which
// only the stream phase reads. opts must not set a start: from does.
func (m *mongoCDC) openChangeStream(ctx context.Context, signalCollection string, opts *options.ChangeStreamOptionsBuilder, from streamStart) (inputStream, error) {
	if m.collectionScope {
		return m.openCollectionStreams(ctx, signalCollection, opts, from)
	}
	start := options.ChangeStream()
	switch {
	case from.after != nil:
		start.SetResumeAfter(from.after)
	case from.at != nil:
		start.SetStartAtOperationTime(from.at)
	}
	stream, err := m.db.Watch(ctx, changeStreamFilter(m.collections, signalCollection), opts, start)
	if err != nil {
		return nil, err
	}
	return newDatabaseChangeStream(driverChangeStream{stream}, from.after), nil
}

// openCollectionStreams opens one stream per collection and merges them.
//
// Every stream starts at the operation time of from.after, and the merge
// drops the events at or before from.after. A stream cannot resumeAfter
// from.after itself: when the token is an event of another collection, the
// stream never returns it, and the server fails with ChangeStreamFatalError
// (280), which the input classifies as an unresumable position:
// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/pipeline/document_source_change_stream_ensure_resume_token_present.cpp#L122-L126
// This also lets the input resume a position stored with stream_scope:
// database.
//
// A zero from opens each stream at its own time, so a transaction committed
// between two opens can reach only some of the streams. Only
// getCurrentResumeToken does that, and it keeps only the merged ResumeToken:
// the earliest opening token, from which every stream returns all of it.
func (m *mongoCDC) openCollectionStreams(ctx context.Context, signalCollection string, opts *options.ChangeStreamOptionsBuilder, from streamStart) (inputStream, error) {
	start := options.ChangeStream()
	switch {
	case from.after != nil:
		ts, err := resumeTokenTimestamp(from.after)
		if err != nil {
			return nil, fmt.Errorf("reading start position: %w", err)
		}
		start.SetStartAtOperationTime(&ts)
	case from.at != nil:
		start.SetStartAtOperationTime(from.at)
	}

	streams := make([]*collectionChangeStream, 0, len(m.collections)+1)
	for _, c := range m.collections {
		streams = append(streams, m.newCollectionStream(c, []bson.M{}, opts))
	}
	if signalCollection != "" {
		// Inserts, for the reason given in changeStreamFilter, and the events
		// of a drop or rename, which carry no document image. A $match that
		// drops the invalidate event closes the cursor, so the stream could
		// not reopen after it, and each reconnect would read the drop again.
		streams = append(streams, m.newCollectionStream(signalCollection, []bson.M{{"$match": bson.M{
			"operationType": bson.M{"$in": bson.A{"insert", "drop", "rename", "invalidate"}},
		}}}, opts))
	}
	subs := make([]changeStream, len(streams))
	var g errgroup.Group
	for i, s := range streams {
		subs[i] = s
		// In parallel, as each open is a round trip to the server.
		g.Go(func() error { return s.open(ctx, start) })
	}
	if err := g.Wait(); err != nil {
		closeOpened(ctx, streams)
		return nil, err
	}
	merged, err := newMergedChangeStream(subs, from.after, m.readBatchSize, m.streamMaxWait)
	if err != nil {
		closeOpened(ctx, streams)
		return nil, err
	}
	return merged, nil
}

// newCollectionStream returns the stream of the collection name, not open
// yet.
func (m *mongoCDC) newCollectionStream(name string, pipeline []bson.M, opts *options.ChangeStreamOptionsBuilder) *collectionChangeStream {
	coll := m.db.Collection(name)
	return &collectionChangeStream{name: name, watch: func(ctx context.Context, start *options.ChangeStreamOptionsBuilder) (changeStream, error) {
		stream, err := coll.Watch(ctx, pipeline, opts, start)
		if err != nil {
			return nil, err
		}
		return driverChangeStream{stream}, nil
	}}
}

// closeOpened closes the streams that opened, after an open or the merge
// failed.
func closeOpened(ctx context.Context, streams []*collectionChangeStream) {
	// ctx can be done already, and the cursors still need a kill.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), changeStreamCloseMargin)
	defer cancel()
	for _, s := range streams {
		if s.changeStream != nil {
			_ = s.Close(ctx)
		}
	}
}

// collectionChangeStream is the stream of one collection in a merged stream.
//
// A drop or rename of the collection, or a drop of the database, ends a
// collection-level stream with an invalidate event. So it reopens the stream
// with startAfter the invalidate, which then waits for the collection to be
// created again. The input sees the drop or rename event, which it skips, and
// never the invalidate. A database-level stream also carries on: it is not
// invalidated by a collection drop or rename, and after a database drop the
// input reconnects to it.
type collectionChangeStream struct {
	changeStream
	// name is the collection, for the errors. The merge only knows its
	// sub-streams by index.
	name string
	// watch opens the collection's stream from start.
	watch func(ctx context.Context, start *options.ChangeStreamOptionsBuilder) (changeStream, error)
	// lastEvent is the token of the last event TryNext returned.
	lastEvent bson.Raw
	// invalidate is the token of the last invalidate event. The driver reports
	// the startAfter token as the position of a reopened stream until it reads
	// further, and resuming after an invalidate token is not allowed. So
	// ResumeToken reports lastEvent, the drop or rename, instead of it.
	invalidate bson.Raw
	// err is the failure to reopen after an invalidate. Once it is set,
	// TryNext returns no more events, and Err returns it.
	err error
}

func (s *collectionChangeStream) open(ctx context.Context, start *options.ChangeStreamOptionsBuilder) error {
	stream, err := s.watch(ctx, start)
	if err != nil {
		return fmt.Errorf("opening change stream on collection %s: %w", s.name, err)
	}
	s.changeStream = stream
	return nil
}

func (s *collectionChangeStream) TryNext(ctx context.Context) bool {
	if s.err != nil || !s.changeStream.TryNext(ctx) {
		return false
	}
	token := s.changeStream.ResumeToken()
	if s.Current().Lookup("operationType").StringValue() != "invalidate" {
		s.lastEvent = append(s.lastEvent[:0], token...)
		return true
	}
	s.invalidate = slices.Clone(token)
	_ = s.Close(ctx)
	if err := s.open(ctx, options.ChangeStream().SetStartAfter(s.invalidate)); err != nil {
		s.err = fmt.Errorf("reopening after invalidate: %w", err)
	}
	return false
}

func (s *collectionChangeStream) ResumeToken() bson.Raw {
	token := s.changeStream.ResumeToken()
	if s.lastEvent != nil && (token == nil || bytes.Equal(token, s.invalidate)) {
		return s.lastEvent
	}
	return token
}

func (s *collectionChangeStream) Err() error {
	if s.err != nil {
		return s.err
	}
	if err := s.changeStream.Err(); err != nil {
		return fmt.Errorf("reading collection %s: %w", s.name, err)
	}
	return nil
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
