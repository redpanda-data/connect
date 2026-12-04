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
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// FuzzMergedChangeStream checks that mergedChangeStream, with its poll
// goroutines and credits, returns the same events, in the same order, as one
// database-level change stream does. It plays the scenarios of
// FuzzMergeOrder, and checks the same things, but each stream is a
// fuzzChangeStream that a poll goroutine of the merge reads.
//
// The run is in a synctest bubble, so it is deterministic: before each step,
// the test waits until every goroutine blocks, and the wait of TryNext ends
// at once on the fake clock. A poll step runs a getMore only when the
// stream's goroutine waits for one. When it waits for a credit, the step does
// nothing.
//
// The test also fails on these, which the merge must never do:
//
//   - A deadlock: synctest fails the run when every goroutine blocks, for
//     example on a credit that is never returned.
//   - No progress in catchUp: every poll waits for a credit, and TryNext
//     releases nothing.
//   - A goroutine that Close does not end.
//
// The test does not check latency: an update that TryNext applies only after
// its wait still gives the right events.
//
// CI runs only the seeds. To fuzz:
//
//	go test ./internal/impl/mongodb/cdc/ -run '^$' -fuzz FuzzMergedChangeStream -fuzztime 5m
func FuzzMergedChangeStream(f *testing.F) {
	addFuzzMergeSeeds(f)
	f.Fuzz(func(t *testing.T, input []byte) {
		sc := decodeFuzzScenario(input)
		synctest.Test(t, func(t *testing.T) {
			r := newShellFuzzRun(t, sc)
			for _, s := range sc.steps {
				r.step(s)
			}
			r.catchUp()
			r.check()
			// After catchUp, the merge holds no poll, so every credit must be
			// back. A credit that leaks only stalls the merge once the pool
			// and the reserve are empty, which a short run may not reach.
			synctest.Wait()
			credits := r.merge.feeds[0].credits // All feeds share it.
			assert.Empty(t, credits.pool, "credits out of the pool")
			for i, reserve := range credits.reserve {
				assert.Emptyf(t, reserve, "credits out of the reserve of stream %d", i)
			}
		})
	})
}

// fuzzMaxAwaitTime is the wait of one TryNext with no event. In the synctest
// bubble it takes no real time.
const fuzzMaxAwaitTime = time.Second

// shellFuzzRun plays a fuzzScenario against a mergedChangeStream.
type shellFuzzRun struct {
	*fuzzRun
	subs  []*fuzzChangeStream
	merge *mergedChangeStream
}

func newShellFuzzRun(t *testing.T, sc fuzzScenario) *shellFuzzRun {
	r := &shellFuzzRun{fuzzRun: newFuzzRun(t, sc)}
	opening := r.openingTokens()
	subs := make([]changeStream, len(opening))
	for i, token := range opening {
		s := &fuzzChangeStream{batches: make(chan fuzzBatch), token: token}
		r.subs = append(r.subs, s)
		subs[i] = s
	}
	var err error
	r.merge, err = newMergedChangeStream(subs, r.startToken(), sc.maxBatch, fuzzMaxAwaitTime)
	require.NoError(t, err)
	// In the bubble, and also after a failed check, so that a failure does
	// not also report the poll goroutines as blocked.
	t.Cleanup(r.close)
	return r
}

func (r *shellFuzzRun) step(s fuzzStep) {
	switch s.kind {
	case fuzzWrite:
		r.t.Logf("write %v", s.write)
		r.oplog.write(s.write)
	case fuzzPoll:
		r.poll(s.stream, s.batch)
	case fuzzConsume:
		r.t.Logf("consume %d", s.consume)
		r.consume(s.consume)
	}
}

// poll runs a getMore on a stream if its poll goroutine waits for one, and
// reports whether it did. It returns once the goroutine has handed every
// event it can over to the merge.
func (r *shellFuzzRun) poll(stream, batch int) bool {
	synctest.Wait()
	sub := r.subs[stream]
	if !sub.waiting.Load() {
		r.t.Logf("poll %d: waits for a credit", stream)
		return false
	}
	events, postBatch := r.streams[stream].getMore(&r.oplog, batch)
	r.t.Logf("poll %d: %v, post-batch %v", stream, events, postBatch)
	b := fuzzBatch{postBatch: r.token(postBatch)}
	for _, e := range events {
		b.events = append(b.events, changeEvent(r.data(e.fuzzPos), "coll"))
	}
	sub.batches <- b
	synctest.Wait()
	return true
}

// consume calls TryNext up to n times, and reads the ResumeToken after each
// event. It stops at the first TryNext that returns false, and reads the
// token then too, as the input commits it after an idle wait.
func (r *shellFuzzRun) consume(n int) {
	for range n {
		if !r.merge.TryNext(r.t.Context()) {
			require.NoError(r.t, r.merge.Err())
			require.False(r.t, r.merge.Closed())
			r.readResumeToken(r.merge.ResumeToken())
			return
		}
		r.returned(r.merge.Current())
		r.readResumeToken(r.merge.ResumeToken())
	}
	if r.merge.RemainingBatchLength() == 0 {
		r.readResumeToken(r.merge.ResumeToken())
	}
}

// catchUp lets the merge return every event it holds, as orderFuzzRun.catchUp
// does. A stream can poll only when the merge returned its credits, so each
// round polls every stream that can, then reads the merge.
//
// A round is a deadlock if no stream polled, the merge returned nothing, and
// still no stream can poll. The read alone can let a stream poll: TryNext
// returns the credit of an empty poll without an event.
func (r *shellFuzzRun) catchUp() {
	r.oplog.write([]int{r.sc.colls})
	// done[i] is true once stream i polled empty at the end of the oplog.
	done := make([]bool, len(r.subs))
	for {
		polled := false
		for i, s := range r.streams {
			if done[i] {
				continue
			}
			caughtUp := s.caughtUp(&r.oplog)
			if r.poll(i, 1) {
				polled = true
				done[i] = caughtUp
			}
		}
		n := len(r.out)
		r.consume(r.sc.maxBatch + 1)
		if len(r.out) > n {
			continue
		}
		if !slices.Contains(done, false) {
			return
		}
		if !polled && !r.canPoll(done) {
			r.t.Fatalf("no stream can poll and TryNext releases nothing, after %v", r.out)
		}
	}
}

// canPoll reports whether a stream that is not done waits for a getMore.
func (r *shellFuzzRun) canPoll(done []bool) bool {
	synctest.Wait()
	for i, s := range r.subs {
		if !done[i] && s.waiting.Load() {
			return true
		}
	}
	return false
}

// close closes the merge. The poll goroutines wait for a getMore that never
// comes, as on an idle cursor, so Close interrupts them at its deadline.
// synctest.Test then fails if a goroutine is still running.
func (r *shellFuzzRun) close() {
	ctx, cancel := context.WithTimeout(context.Background(), fuzzMaxAwaitTime)
	defer cancel()
	assert.NoError(r.t, r.merge.Close(ctx))
}

// fuzzBatch is the result of one getMore of a fuzzChangeStream.
type fuzzBatch struct {
	events []bson.Raw
	// postBatch is the post-batch resume token.
	postBatch bson.Raw
}

// fuzzChangeStream is a changeStream that returns the batches the test gives
// it, as the driver returns the batches of the server. TryNext returns the
// events of the current batch one at a time. Once the batch is used up, it
// waits for the next one, as the driver runs a getMore, and returns false if
// that batch is empty.
type fuzzChangeStream struct {
	batches chan fuzzBatch
	// waiting is true while TryNext waits for a batch, so the test knows the
	// poll goroutine can take one. It is the only field the test goroutine
	// reads.
	waiting atomic.Bool
	batch   fuzzBatch
	current bson.Raw
	token   bson.Raw
	err     error
}

func (s *fuzzChangeStream) TryNext(ctx context.Context) bool {
	if len(s.batch.events) == 0 {
		s.waiting.Store(true)
		select {
		case s.batch = <-s.batches:
		case <-ctx.Done():
			s.err = ctx.Err()
		}
		s.waiting.Store(false)
		if s.err != nil {
			return false
		}
		if len(s.batch.events) == 0 {
			s.token = s.batch.postBatch
			return false
		}
	}
	s.current, s.batch.events = s.batch.events[0], s.batch.events[1:]
	s.token = s.current.Lookup("_id").Document()
	if len(s.batch.events) == 0 {
		s.token = s.batch.postBatch
	}
	return true
}

func (s *fuzzChangeStream) Current() bson.Raw         { return s.current }
func (s *fuzzChangeStream) ResumeToken() bson.Raw     { return s.token }
func (s *fuzzChangeStream) RemainingBatchLength() int { return len(s.batch.events) }
func (s *fuzzChangeStream) Err() error                { return s.err }
func (*fuzzChangeStream) Closed() bool                { return false }
func (*fuzzChangeStream) Close(context.Context) error { return nil }
