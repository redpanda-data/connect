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
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/redpanda-data/connect/v4/internal/replication/credit"
)

// FuzzMergedChangeStreamScenario runs mergedChangeStream against a fake
// server, on the fake clock of a synctest bubble, with the settings of a
// deployment: the number of collections, the write rates, transactions,
// maxAwaitTime, maxPending, the server batch size and the speed of the
// pipeline. The fuzzer picks the settings. FuzzMergedChangeStream instead
// picks the order of each poll and read, with no clock.
//
// A run writes for scenarioWriteTime, then reads until every event is out.
// It fails if the merge breaks one of these rules:
//
//   - Order: the events come out in oplog order, with none lost or repeated.
//   - Memory: the sub-streams returned at most the pool, a reserve for each
//     sub-stream, and one event for each feed more than TryNext did.
//   - Latency: with a pipeline that takes no time, an event comes out at
//     most maxAwaitTime after the next oplog entry. A stream shows that it is
//     past an event only with a later position, so the last event before a
//     quiet time waits for the next entry, as on the server. An event is
//     not checked if a feed waited for a credit after that entry: such a
//     feed stops reading, so its position stays behind for longer. A lost
//     post-batch token also adds at most maxAwaitTime, so this rule does
//     not see it.
//   - Commit: ResumeToken never moves back. After each TryNext, it is at or
//     after the last event that came out, so a restart does not return that
//     event again. It is before each event that did not come out, so a
//     restart loses nothing.
//   - Progress: while events wait, one comes out in 3 maxAwaitTime. The
//     clock starts at the later of two times: the pipeline is done with the
//     last event out, and the oplog entry after the next event is written,
//     as for Latency.
//   - Credits: at the end, each credit out belongs to a poll in the inbox.
//
// CI runs only the seeds. To fuzz:
//
//	go test ./internal/impl/mongodb/cdc/ -run '^$' -fuzz FuzzMergedChangeStreamScenario -fuzztime 5m
func FuzzMergedChangeStreamScenario(f *testing.F) {
	// The arguments, which newScenario maps to the settings: seed,
	// collections, hot rate, quiet rate, transaction percent, maxPending,
	// pipeline delay, server batch, maxAwaitTime.
	//
	// Three collections, some transactions.
	f.Add(uint64(1), uint8(1), uint8(40), uint8(4), uint8(10), uint8(31), uint8(2), uint8(99), uint16(950))
	// One busy collection, the others idle, a pipeline that takes no time.
	f.Add(uint64(2), uint8(2), uint8(120), uint8(0), uint8(0), uint8(199), uint8(0), uint8(99), uint16(950))
	// A pipeline slower than the writes: the polls wait for credits.
	f.Add(uint64(3), uint8(1), uint8(150), uint8(20), uint8(10), uint8(31), uint8(17), uint8(99), uint16(950))
	// A busy collection takes the whole pool while an idle one holds the
	// merge back.
	f.Add(uint64(4), uint8(0), uint8(200), uint8(0), uint8(0), uint8(15), uint8(0), uint8(99), uint16(1450))
	// Half the writes are transactions across collections.
	f.Add(uint64(5), uint8(2), uint8(20), uint8(20), uint8(50), uint8(63), uint8(0), uint8(99), uint16(950))
	// Six collections, a pool of one credit, batches of one event.
	f.Add(uint64(6), uint8(4), uint8(100), uint8(30), uint8(20), uint8(0), uint8(0), uint8(0), uint16(0))
	// Low rates and a large pool: no feed waits for a credit, so Latency
	// checks every event.
	f.Add(uint64(7), uint8(0), uint8(30), uint8(10), uint8(0), uint8(255), uint8(0), uint8(99), uint16(950))
	f.Fuzz(func(t *testing.T, seed uint64, colls, hot, quiet, txn, pending, delay, batch uint8, await uint16) {
		sc := scenario{
			seed:         seed,
			colls:        2 + int(colls)%5,
			hotRate:      int(hot),
			quietRate:    int(quiet) % 64,
			txnPercent:   int(txn) % 101,
			maxPending:   1 + int(pending),
			delay:        time.Duration(delay%21) * time.Millisecond,
			batch:        1 + int(batch)%100,
			maxAwaitTime: time.Duration(50+int(await)%1951) * time.Millisecond,
		}
		t.Logf("%+v", sc)
		synctest.Test(t, sc.run)
	})
}

// scenarioWriteTime is how long a scenario writes to the oplog.
const scenarioWriteTime = 2 * time.Second

// scenario is one deployment for FuzzMergedChangeStreamScenario.
type scenario struct {
	seed  uint64
	colls int
	// hotRate is the writes per second to collection 0, and quietRate the
	// writes per second to each other collection.
	hotRate, quietRate int
	// txnPercent is the share of writes that are a transaction across
	// collections.
	txnPercent int
	maxPending int
	// delay is the time the pipeline takes for each event.
	delay time.Duration
	// batch is the most events in one batch of the server.
	batch        int
	maxAwaitTime time.Duration
}

// run plays the scenario. Call it in a synctest bubble.
func (sc scenario) run(t *testing.T) {
	srv := &scenarioServer{sc: sc, written: make(chan struct{})}
	subs := make([]changeStream, sc.colls)
	for c := range subs {
		model := openFuzzStream(c, &srv.oplog, nil)
		srv.streams = append(srv.streams, model)
		st := &scenarioStream{server: srv, coll: c, token: resumeToken(model.token.data())}
		srv.subs = append(srv.subs, st)
		subs[c] = st
	}
	m, err := newMergedChangeStream(subs, nil, sc.maxPending, sc.maxAwaitTime)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), sc.maxAwaitTime)
		defer cancel()
		assert.NoError(t, m.Close(ctx))
	})
	writing, stop := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(writing)
		srv.write(sc, stop)
	}()
	// Registered after Close, so it runs first: the writer must end in the
	// bubble also when a check fails.
	t.Cleanup(func() { close(stop); <-writing })

	// entry and op are the oplog event that must come out next.
	var entry, op, returned int
	lastOut := time.Now()
	// commit is the ResumeToken after the last TryNext, as a key string.
	var commit []byte
	maxHeld := sc.maxPending + sc.colls*min(credit.ReserveSize, sc.maxPending) + sc.colls
	for {
		if m.TryNext(t.Context()) {
			want, nextEntryAt := srv.event(t, &entry, &op)
			require.Equal(t, want.data(), m.Current().Lookup("_id", "_data").StringValue(), "order")
			key, err := resumeTokenKeyString(resumeToken(want.data()))
			require.NoError(t, err)
			require.Negative(t, bytes.Compare(commit, key), "commit: ResumeToken was at or after %v before it came out", want)
			after, err := resumeTokenKeyString(m.ResumeToken())
			require.NoError(t, err)
			// A restart returns the events after the token, so a token
			// before the event that came out returns it again.
			require.GreaterOrEqual(t, bytes.Compare(after, key), 0, "commit: ResumeToken is before %v, which came out", want)
			require.GreaterOrEqual(t, bytes.Compare(after, commit), 0, "commit: ResumeToken moved back")
			commit = after
			returned++
			held := int(srv.handedOut.Load()) - returned
			require.LessOrEqual(t, held, maxHeld, "memory: events the sub-streams returned that TryNext did not")
			if sc.delay == 0 && time.Now().After(nextEntryAt.Add(sc.maxAwaitTime)) {
				// Let the feeds run to their next wait first, so that a
				// feed that waits for a credit now is out of TryNext. The
				// fake clock does not move meanwhile.
				synctest.Wait()
				require.True(t, srv.creditWaitSince(nextEntryAt),
					"latency: %v came out %v after the next oplog entry", want, time.Since(nextEntryAt))
			}
			time.Sleep(sc.delay)
			lastOut = time.Now()
			continue
		}
		require.NoError(t, m.Err())
		require.False(t, m.Closed())
		next, nextAt, done := srv.nextEvent(entry, op, writing)
		if done {
			break
		}
		after, err := resumeTokenKeyString(m.ResumeToken())
		require.NoError(t, err)
		require.GreaterOrEqual(t, bytes.Compare(after, commit), 0, "commit: ResumeToken moved back")
		commit = after
		if next != nil {
			nextKey, err := resumeTokenKeyString(resumeToken(next.data()))
			require.NoError(t, err)
			require.Negative(t, bytes.Compare(commit, nextKey), "commit: ResumeToken is at or after %v, which did not come out", next)
			if !nextAt.IsZero() {
				waits := min(time.Since(lastOut), time.Since(nextAt))
				require.LessOrEqual(t, waits, 3*sc.maxAwaitTime, "progress: %v waits since %v", next, waits)
			}
		}
	}

	t.Logf("%d events out, a feed waited for a credit: %v", returned, srv.creditWaitEnd.Load() != 0)
	synctest.Wait()
	assert.Equal(t, m.inbox.len(), m.credits.Out(), "credits: credits out that belong to no poll in the inbox")
}

// scenarioServer is the fake server of a scenario: the oplog, and the
// position of each collection-level stream in it, which fuzzStream models.
type scenarioServer struct {
	sc      scenario
	mu      sync.Mutex
	oplog   fuzzOplog
	streams []*fuzzStream
	// subs are the streams the feeds read, one for each collection.
	subs []*scenarioStream
	// writtenAt[i] is the time of oplog entry i.
	writtenAt []time.Time
	// written is closed at each write, so that each waiting getMore looks
	// again.
	written chan struct{}
	// handedOut is the number of events the streams returned to the feeds.
	handedOut atomic.Int64
	// creditWaitEnd is the fake time, in Unix nanoseconds, at which a feed
	// last came back from a wait for a credit. Zero if no feed waited.
	creditWaitEnd atomic.Int64
}

// creditWaitSince reports whether a feed waited for a credit at a time after
// since, or waits for one now. A Latency check uses it only for the event it
// checks, so a wait does not turn off the checks of later events. Call it
// when every feed is blocked.
func (s *scenarioServer) creditWaitSince(since time.Time) bool {
	if s.creditWaitEnd.Load() > since.UnixNano() {
		return true
	}
	// A feed is blocked in TryNext, in a getMore, or out of it, for a
	// credit.
	for _, st := range s.subs {
		if !st.inTryNext.Load() {
			return true
		}
	}
	return false
}

// write writes to the oplog for scenarioWriteTime, then writes one entry with
// no event, as the periodic no-op writer of a quiet server does. It returns
// early when stop is closed.
func (s *scenarioServer) write(sc scenario, stop <-chan struct{}) {
	rng := rand.New(rand.NewPCG(sc.seed, 0))
	for range scenarioWriteTime / time.Millisecond {
		select {
		case <-stop:
			return
		case <-time.After(time.Millisecond):
		}
		for c := range sc.colls {
			rate := sc.quietRate
			if c == 0 {
				rate = sc.hotRate
			}
			if rng.IntN(1000) >= rate {
				continue
			}
			colls := []int{c}
			if rng.IntN(100) < sc.txnPercent {
				for other := range sc.colls {
					if other != c && rng.IntN(2) == 0 {
						colls = append(colls, other)
					}
				}
			}
			s.add(colls)
		}
	}
	s.add(nil)
}

// add appends an oplog entry with one event for each of colls.
func (s *scenarioServer) add(colls []int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.oplog.write(colls)
	s.writtenAt = append(s.writtenAt, time.Now())
	close(s.written)
	s.written = make(chan struct{})
}

// getMore waits for an event of collection coll, as a getMore with awaitData
// does: a write to another collection does not end it. With no event after
// maxAwaitTime, it returns an empty batch and the post-batch token.
func (s *scenarioServer) getMore(ctx context.Context, coll int) ([]fuzzEvent, fuzzPos, error) {
	deadline := time.After(s.sc.maxAwaitTime)
	for {
		s.mu.Lock()
		events, postBatch := s.streams[coll].getMore(&s.oplog, s.sc.batch)
		written := s.written
		s.mu.Unlock()
		if len(events) > 0 {
			return events, postBatch, nil
		}
		select {
		case <-written:
		case <-deadline:
			// Look once more, as a write at the deadline can win the select.
			s.mu.Lock()
			events, postBatch = s.streams[coll].getMore(&s.oplog, s.sc.batch)
			s.mu.Unlock()
			return events, postBatch, nil
		case <-ctx.Done():
			return nil, fuzzPos{}, ctx.Err()
		}
	}
}

// event returns the oplog event at entry and op, and moves them to the next
// one. It also returns the time of the oplog entry after it, or now if there
// is none yet.
func (s *scenarioServer) event(t *testing.T, entry, op *int) (fuzzEvent, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for *entry < len(s.oplog.entries) && *op == len(s.oplog.entries[*entry]) {
		*entry, *op = *entry+1, 0
	}
	require.Less(t, *entry, len(s.oplog.entries), "order: an event that was never written came out")
	e := s.oplog.entries[*entry][*op]
	*op++
	nextAt := time.Now()
	if *entry+1 < len(s.writtenAt) {
		nextAt = s.writtenAt[*entry+1]
	}
	return e, nextAt
}

// nextEvent returns the oplog event at or after entry and op, nil if there is
// none yet. nextAt is the time of the oplog entry after it, zero if there is
// none yet. done is true when the writes ended and every event came out.
func (s *scenarioServer) nextEvent(entry, op int, writing <-chan struct{}) (next *fuzzEvent, nextAt time.Time, done bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ; entry < len(s.oplog.entries); entry, op = entry+1, 0 {
		if op < len(s.oplog.entries[entry]) {
			if entry+1 < len(s.writtenAt) {
				nextAt = s.writtenAt[entry+1]
			}
			return &s.oplog.entries[entry][op], nextAt, false
		}
	}
	select {
	case <-writing:
		return nil, time.Time{}, true
	default:
		return nil, time.Time{}, false
	}
}

// scenarioStream is a changeStream on one collection of a scenarioServer.
// Like the driver, it returns the events of a batch one at a time, and runs a
// getMore once the batch is used up.
type scenarioStream struct {
	server    *scenarioServer
	coll      int
	batch     []fuzzEvent
	postBatch fuzzPos
	current   bson.Raw
	token     bson.Raw
	err       error
	// returnedAt is when TryNext last returned. On the fake clock, only a
	// wait for a credit makes the feed call TryNext again later.
	returnedAt time.Time
	// inTryNext is set while the feed is in TryNext. A feed that is out of
	// it and blocked waits for a credit.
	inTryNext atomic.Bool
}

func (s *scenarioStream) TryNext(ctx context.Context) bool {
	s.inTryNext.Store(true)
	if !s.returnedAt.IsZero() && time.Now().After(s.returnedAt) {
		s.server.creditWaitEnd.Store(time.Now().UnixNano())
	}
	defer func() {
		s.returnedAt = time.Now()
		s.inTryNext.Store(false)
	}()
	if len(s.batch) == 0 {
		events, postBatch, err := s.server.getMore(ctx, s.coll)
		if err != nil {
			s.err = err
			return false
		}
		s.batch, s.postBatch = events, postBatch
		if len(events) == 0 {
			s.token = resumeToken(postBatch.data())
			return false
		}
	}
	e := s.batch[0]
	s.batch = s.batch[1:]
	s.current = changeEvent(e.data(), "c"+strconv.Itoa(e.coll))
	s.token = resumeToken(e.data())
	if len(s.batch) == 0 {
		s.token = resumeToken(s.postBatch.data())
	}
	s.server.handedOut.Add(1)
	return true
}

func (s *scenarioStream) Current() bson.Raw         { return s.current }
func (s *scenarioStream) ResumeToken() bson.Raw     { return s.token }
func (s *scenarioStream) RemainingBatchLength() int { return len(s.batch) }
func (s *scenarioStream) Err() error                { return s.err }
func (*scenarioStream) Closed() bool                { return false }
func (*scenarioStream) Close(context.Context) error { return nil }
