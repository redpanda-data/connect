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
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/Jeffail/shutdown"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/replication"
	"github.com/redpanda-data/connect/v4/internal/replication/incrementalsnapshot"
)

// readLoop is a readFromStream that runs on a stream with no server. The
// test reads its batches with ReadBatch, as the pipeline does, and finds the
// position it stored in a memory cache.
type readLoop struct {
	m *mongoCDC
	// stopped is closed when readFromStream returns, with err as its result.
	stopped chan struct{}
	err     error
}

// startReadLoop gives m what readFromStream needs and starts it on stream.
// Call it in a synctest bubble: the loop stops when the test ends.
func startReadLoop(t *testing.T, m *mongoCDC, stream inputStream, run *incSnapshotRun) *readLoop {
	t.Helper()
	m.position = newTestPositionStore(t)
	m.logger = m.position.logger
	m.readChan = make(chan mongoBatch)
	m.errorChan = make(chan error, 1)
	m.shutsig = shutdown.NewSignaller()
	m.collectionSchemas = map[string]*cachedSchema{}

	l := &readLoop{m: m, stopped: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	epoch := m.position.beginTokenEpoch(nil)
	cp := checkpoint.NewCapped[streamPosition](1024)
	go func() {
		defer close(l.stopped)
		l.err = m.readFromStream(ctx, stream, epoch, cp, run)
	}()
	t.Cleanup(func() {
		cancel()
		<-l.stopped
	})
	return l
}

// batch returns the next batch of the loop. The fake clock moves only when
// each goroutine waits, so the timeout means that the loop has no batch.
func (l *readLoop) batch(t *testing.T) (service.MessageBatch, service.AckFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	batch, ack, err := l.m.ReadBatch(ctx)
	require.NoError(t, err, "the loop has no batch")
	return batch, ack
}

// insertEvent is the change event of an insert of doc into coll, with the
// fields that readFromStream reads. at is the position of the event.
func insertEvent(at fuzzPos, coll string, doc bson.D) bson.Raw {
	ts, err := resumeTokenTimestamp(resumeToken(at.data()))
	if err != nil {
		panic(err)
	}
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: at.data()}}},
		{Key: "operationType", Value: "insert"},
		{Key: "clusterTime", Value: ts},
		{Key: "ns", Value: bson.D{{Key: "coll", Value: coll}}},
		{Key: "documentKey", Value: bson.D{doc[0]}},
		{Key: "fullDocument", Value: doc},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

// postBatch is the post-batch token of a stream that read the oplog up to
// ts.
func postBatch(ts uint32) bson.Raw { return resumeToken(fuzzPos{ts: ts, hwm: true}.data()) }

func TestReadFromStreamStoresPositionOnAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newFakeStream(postBatch(1))
		l := startReadLoop(t, &mongoCDC{}, &databaseChangeStream{changeStream: fake}, nil)
		stored := func() bson.Raw {
			synctest.Wait()
			return storedTokenOf(t, l.m.position)
		}

		fake.steps <- fakeStep{
			event: insertEvent(fuzzPos{ts: 2}, "foo", bson.D{{Key: "_id", Value: int32(1)}, {Key: "name", Value: "a"}}),
			token: postBatch(3),
		}
		batch, ack := l.batch(t)
		require.Len(t, batch, 1)
		body, err := batch[0].AsBytes()
		require.NoError(t, err)
		assert.JSONEq(t, `{"_id":1,"name":"a"}`, string(body))
		operation, _ := batch[0].MetaGetMut("operation")
		assert.Equal(t, "insert", operation)
		collection, _ := batch[0].MetaGetMut("collection")
		assert.Equal(t, "foo", collection)
		operationTime, _ := batch[0].MetaGetMut("operation_time")
		assert.Equal(t, `{"$timestamp":{"t":2,"i":1}}`, operationTime)

		require.Nil(t, stored(), "a position is stored only when its batch is acknowledged")
		require.NoError(t, ack(t.Context(), nil))
		require.Equal(t, postBatch(3), stored())

		// With a batch in flight, an empty poll must not store its token: a
		// restart would then skip that batch.
		fake.steps <- fakeStep{
			event: insertEvent(fuzzPos{ts: 4}, "foo", bson.D{{Key: "_id", Value: int32(2)}}),
			token: postBatch(5),
		}
		_, ack = l.batch(t)
		fake.poll(fuzzPos{ts: 6, hwm: true}.data())
		require.Equal(t, postBatch(3), stored())
		require.NoError(t, ack(t.Context(), nil))
		require.Equal(t, postBatch(5), stored())

		// With nothing in flight, an empty poll moves the stored position,
		// so that a quiet stream stays inside the oplog window.
		fake.poll(fuzzPos{ts: 7, hwm: true}.data())
		require.Equal(t, postBatch(7), stored())

		fake.steps <- fakeStep{err: errors.New("the cursor failed")}
		<-l.stopped
		require.ErrorContains(t, l.err, "the cursor failed")
	})
}

// TestReadFromStreamReadsCollectionOnSignal pins what a snapshot-execute
// signal does in the loop: the insert comes out as a change, then the
// documents of the collection come out as reads, and their progress is stored
// with the position.
func TestReadFromStreamReadsCollectionOnSignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &mongoCDC{collections: []string{"foo"}, signalCollection: "signals"}
		res := service.MockResources()
		run := newIncSnapshotRunBase("db", res.Logger(), res.Metrics())
		// Every collection is read already, so only a signal queues one.
		read := &incrementalsnapshot.State{
			Version: incrementalsnapshot.CurrentStateVersion,
			Tables:  []incrementalsnapshot.TableID{{Schema: "db", Table: "foo"}},
		}
		deps := &fakeIncDeps{t: t, ids: map[string][]int32{"foo": {1, 2, 3}}}
		require.NoError(t, run.setUp(deps, m.collections, 10, 0, read))
		fake := newFakeStream(postBatch(1))
		l := startReadLoop(t, m, &databaseChangeStream{changeStream: fake}, run)

		fake.steps <- fakeStep{
			event: insertEvent(fuzzPos{ts: 2}, "signals", bson.D{
				{Key: "_id", Value: "signal-1"},
				{Key: "type", Value: replication.SnapshotSignalType},
				{Key: "data", Value: bson.D{{Key: "collections", Value: bson.A{"foo"}}}},
			}),
			token: postBatch(3),
		}
		batch, ack := l.batch(t)
		require.Len(t, batch, 1)
		collection, _ := batch[0].MetaGetMut("collection")
		require.Equal(t, "signals", collection, "the signal insert comes out as a change")
		require.NoError(t, ack(t.Context(), nil))

		// The stream must move on before the loop releases the chunk.
		var chunk service.MessageBatch
		for ts := uint32(4); chunk == nil; ts++ {
			require.Less(t, ts, uint32(10), "the loop did not release the documents of foo")
			synctest.Wait()
			select {
			case b := <-m.readChan:
				chunk, ack = b.documents, b.ackFn
			default:
				fake.poll(fuzzPos{ts: ts, hwm: true}.data())
			}
		}
		var ids []string
		for _, msg := range chunk {
			operation, _ := msg.MetaGetMut("operation")
			require.Equal(t, "read", operation)
			collection, _ := msg.MetaGetMut("collection")
			require.Equal(t, "foo", collection)
			body, err := msg.AsBytes()
			require.NoError(t, err)
			ids = append(ids, string(body))
		}
		require.Equal(t, []string{`{"_id":1}`, `{"_id":2}`, `{"_id":3}`}, ids)

		require.NoError(t, ack(t.Context(), nil))
		progress, err := m.position.progress.Load(t.Context())
		require.NoError(t, err)
		require.NotNil(t, progress)
		// The ack of the signal batch and the empty polls also store a
		// progress, with foo still to read. Only the ack of the chunk
		// stores foo as the current table, at the key of its last document.
		require.NotNil(t, progress.CurrentTable, "the progress is stored with the position of the chunk")
		require.Equal(t, incrementalsnapshot.TableID{Schema: "db", Table: "foo"}, *progress.CurrentTable)
		require.NotEmpty(t, progress.LastSentPK)
		require.Empty(t, progress.RemainingTables)
	})
}

// TestReadFromStreamScenario runs readFromStream over the merged stream of a
// scenarioServer, as with stream_scope: collection. FuzzMergedChangeStreamScenario
// checks the merge with a model of this loop. This test checks the loop:
//
//   - Order: the messages come out in oplog order, with none lost or repeated.
//   - Commit: the stored position never moves back. After an acknowledgement
//     it is at or after the last message of that batch. It is before each
//     event that did not come out, so a restart loses nothing.
func TestReadFromStreamScenario(t *testing.T) {
	tests := []struct {
		name string
		sc   scenario
	}{
		{
			name: "three collections with transactions",
			sc: scenario{
				seed:         1,
				colls:        3,
				hotRate:      40,
				quietRate:    4,
				txnPercent:   10,
				maxPending:   32,
				batch:        100,
				maxAwaitTime: time.Second,
			},
		},
		{
			name: "one busy collection and batches of one event",
			sc: scenario{
				seed:         2,
				colls:        4,
				hotRate:      120,
				quietRate:    0,
				txnPercent:   0,
				maxPending:   1,
				batch:        1,
				maxAwaitTime: 50 * time.Millisecond,
			},
		},
		{
			name: "half the writes are transactions",
			sc: scenario{
				seed:         5,
				colls:        4,
				hotRate:      20,
				quietRate:    20,
				txnPercent:   50,
				maxPending:   64,
				batch:        100,
				maxAwaitTime: time.Second,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, tt.sc.runReadLoop)
		})
	}
}

// runReadLoop plays the scenario with readFromStream as the reader. Call it
// in a synctest bubble.
func (sc scenario) runReadLoop(t *testing.T) {
	srv := &scenarioServer{sc: sc, written: make(chan struct{})}
	subs := make([]changeStream, sc.colls)
	for c := range subs {
		model := openFuzzStream(c, &srv.oplog, nil)
		srv.streams = append(srv.streams, model)
		subs[c] = &scenarioStream{server: srv, coll: c, token: resumeToken(model.token.data())}
	}
	merged, err := newMergedChangeStream(subs, nil, sc.maxPending, sc.maxAwaitTime)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), sc.maxAwaitTime)
		defer cancel()
		assert.NoError(t, merged.Close(ctx))
	})
	// Registered after Close, so the loop stops first.
	l := startReadLoop(t, &mongoCDC{}, fullEventStream{merged}, nil)
	writing, stop := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(writing)
		srv.write(sc, stop)
	}()
	t.Cleanup(func() { close(stop); <-writing })

	// entry and op are the oplog event that must come out next.
	var entry, op, out int
	// commit is the stored position, as a key string.
	var commit []byte
	checkCommit := func(atLeast []byte) {
		token := storedTokenOf(t, l.m.position)
		if token == nil {
			require.Nil(t, commit, "commit: the stored position is gone")
			return
		}
		key, err := resumeTokenKeyString(token)
		require.NoError(t, err)
		require.GreaterOrEqual(t, bytes.Compare(key, commit), 0, "commit: the stored position moved back")
		require.GreaterOrEqual(t, bytes.Compare(key, atLeast), 0, "commit: the stored position is before an acknowledged message")
		commit = key
		if next, _, _ := srv.nextEvent(entry, op, writing); next != nil {
			nextKey, err := resumeTokenKeyString(resumeToken(next.data()))
			require.NoError(t, err)
			require.Negative(t, bytes.Compare(key, nextKey), "commit: the stored position is at or after %v, which did not come out", next)
		}
	}
	deadline := time.Now().Add(scenarioWriteTime + 20*sc.maxAwaitTime)
	for {
		if _, _, done := srv.nextEvent(entry, op, writing); done {
			break
		}
		require.True(t, time.Now().Before(deadline), "progress: %d events out, the others did not come out", out)
		ctx, cancel := context.WithTimeout(t.Context(), sc.maxAwaitTime)
		batch, ack, err := l.m.ReadBatch(ctx)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			// The loop stores the token of an empty poll.
			checkCommit(nil)
			continue
		}
		require.NoError(t, err)
		var last []byte
		for _, msg := range batch {
			want, _ := srv.event(t, &entry, &op)
			body, err := msg.AsBytes()
			require.NoError(t, err)
			require.JSONEq(t, `{"_id":"`+want.data()+`"}`, string(body), "order")
			last, err = resumeTokenKeyString(resumeToken(want.data()))
			require.NoError(t, err)
			out++
		}
		require.NoError(t, ack(t.Context(), nil))
		checkCommit(last)
	}
	t.Logf("%d events out", out)
	require.Positive(t, out)
}

// fullEventStream adds to each event of a fake stream the fields that
// readFromStream reads and the fake leaves out: the cluster time and the
// document, which is the token data of the event.
type fullEventStream struct{ inputStream }

func (s fullEventStream) Current() bson.Raw {
	var event bson.D
	if err := bson.Unmarshal(s.inputStream.Current(), &event); err != nil {
		panic(err)
	}
	token := s.inputStream.Current().Lookup("_id").Document()
	ts, err := resumeTokenTimestamp(token)
	if err != nil {
		panic(err)
	}
	doc := bson.D{{Key: "_id", Value: token.Lookup("_data").StringValue()}}
	raw, err := bson.Marshal(append(event,
		bson.E{Key: "clusterTime", Value: ts},
		bson.E{Key: "documentKey", Value: doc},
		bson.E{Key: "fullDocument", Value: doc},
	))
	if err != nil {
		panic(err)
	}
	return raw
}
