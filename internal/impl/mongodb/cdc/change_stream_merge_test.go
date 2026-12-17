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
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/redpanda-data/connect/v4/internal/replication/credit"
)

// fakeStep is one result of fakeStream.TryNext: an event, an empty poll that
// moves the post-batch token, an error, or a server-side close.
type fakeStep struct {
	event bson.Raw
	// token is the post-batch token of an empty poll, or of an event that
	// ends its batch.
	token  bson.Raw
	err    error
	closed bool
}

// fakeStream is a changeStream that returns the steps the test sends, and
// blocks like an idle cursor when there are none.
type fakeStream struct {
	steps      chan fakeStep
	current    bson.Raw
	token      bson.Raw
	err        error
	closed     bool
	closeCalls atomic.Int32
	// closeDelay is how long Close takes, like a killCursors round trip.
	closeDelay time.Duration
	// closeCtxErr is the error of the context of the last Close. With an
	// error, the driver could not send killCursors.
	closeCtxErr error
	// waiting is true while TryNext blocks for a step.
	waiting atomic.Bool
}

func newFakeStream(token bson.Raw) *fakeStream {
	return &fakeStream{steps: make(chan fakeStep, 100), token: token}
}

func (f *fakeStream) TryNext(ctx context.Context) bool {
	f.waiting.Store(true)
	defer f.waiting.Store(false)
	select {
	case s := <-f.steps:
		switch {
		case s.event != nil:
			f.current = s.event
			// Without _id, the token stays as is: the merge must reject the
			// event itself.
			if id, ok := s.event.Lookup("_id").DocumentOK(); ok {
				f.token = id
			}
			if s.token != nil {
				// Like the driver after the last event of a batch.
				f.token = s.token
			}
			return true
		case s.err != nil:
			f.err = s.err
		case s.closed:
			f.closed = true
		default:
			f.token = s.token
		}
		return false
	case <-ctx.Done():
		f.err = ctx.Err()
		return false
	}
}

func (f *fakeStream) Current() bson.Raw       { return f.current }
func (f *fakeStream) ResumeToken() bson.Raw   { return f.token }
func (*fakeStream) RemainingBatchLength() int { return 0 }
func (f *fakeStream) Err() error              { return f.err }
func (f *fakeStream) Closed() bool            { return f.closed }
func (f *fakeStream) Close(ctx context.Context) error {
	f.closeCtxErr = ctx.Err()
	time.Sleep(f.closeDelay)
	f.closeCalls.Add(1)
	return nil
}

func (f *fakeStream) event(data, coll string) { f.steps <- fakeStep{event: changeEvent(data, coll)} }
func (f *fakeStream) poll(data string)        { f.steps <- fakeStep{token: resumeToken(data)} }

// lastEvent sends an event that ends its batch, with the post-batch token
// postBatch.
func (f *fakeStream) lastEvent(data, coll, postBatch string) {
	f.steps <- fakeStep{event: changeEvent(data, coll), token: resumeToken(postBatch)}
}

// testMaxAwaitTime is how long TryNext waits for an event in most tests.
const testMaxAwaitTime = 50 * time.Millisecond

func newTestMerge(t *testing.T, start bson.Raw, maxPending int, subs ...*fakeStream) *mergedChangeStream {
	t.Helper()
	return newTestMergeAwait(t, testMaxAwaitTime, start, maxPending, subs...)
}

func newTestMergeAwait(t *testing.T, maxAwaitTime time.Duration, start bson.Raw, maxPending int, subs ...*fakeStream) *mergedChangeStream {
	t.Helper()
	streams := make([]changeStream, len(subs))
	for i, s := range subs {
		streams[i] = s
	}
	m, err := newMergedChangeStream(streams, start, maxPending, maxAwaitTime)
	require.NoError(t, err)
	t.Cleanup(func() {
		// The fakes block until a step or a cancel, like an idle getMore that
		// never returns, so stop them at a deadline.
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = m.Close(ctx)
	})
	return m
}

// nextEvent returns the _id._data of the next event of s.
func nextEvent(t *testing.T, s changeStream) string {
	t.Helper()
	return readTokens(t, s, 1)[0]
}

// readTokens returns the _id._data of the next n events of s.
func readTokens(t *testing.T, s changeStream, n int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var tokens []string
	for len(tokens) < n {
		if !s.TryNext(ctx) {
			require.NoError(t, s.Err())
			require.False(t, s.Closed())
			continue
		}
		tokens = append(tokens, s.Current().Lookup("_id", "_data").StringValue())
	}
	return tokens
}

// tryNextUntilEnd calls TryNext until m has an error or is closed. TryNext
// must return no event on the way.
func tryNextUntilEnd(t *testing.T, m *mergedChangeStream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for m.Err() == nil && !m.Closed() {
		require.False(t, m.TryNext(ctx))
	}
}

func TestMergedChangeStreamOrdersEventsAcrossStreams(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	orders.event("820000000A000000012B0204", "orders")
	orders.event("820000001E000000012B0204", "orders")
	users.event("8200000014000000012B0204", "users")
	orders.poll("8200000028000000010004")
	users.poll("8200000028000000010004")

	assert.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
	assert.Equal(t, "8200000014000000012B0204", nextEvent(t, m))
	assert.Equal(t, "820000001E000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamUsesPostBatchTokenOfLastEvent(t *testing.T) {
	// The post-batch token after the last event of a batch shows how far the
	// stream has read. If an idle stream's write was the last event, the other
	// streams' events must not wait for its next getMore, which can take
	// maxAwaitTime.
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	orders.lastEvent("820000000A000000012B0204", "orders", "8200000064000000010004")
	users.event("8200000014000000012B0204", "users")
	users.poll("8200000064000000010004")

	assert.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
	assert.Equal(t, "8200000014000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamReturnsSubStreamError(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	errBoom := errors.New("boom")
	users.steps <- fakeStep{err: errBoom}

	tryNextUntilEnd(t, m)
	assert.ErrorIs(t, m.Err(), errBoom)
	assert.False(t, m.TryNext(t.Context()))
}

func TestMergedChangeStreamRejectsEventWithoutResumeToken(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	event, err := bson.Marshal(bson.D{{Key: "operationType", Value: "insert"}})
	require.NoError(t, err)
	users.steps <- fakeStep{event: event}

	tryNextUntilEnd(t, m)
	assert.ErrorContains(t, m.Err(), "without a resume token")
	assert.False(t, m.TryNext(t.Context()))
}

func TestMergedChangeStreamReportsServerSideClose(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	users.steps <- fakeStep{closed: true}

	tryNextUntilEnd(t, m)
	assert.True(t, m.Closed())
	assert.NoError(t, m.Err())
}

func TestMergedChangeStreamReturnsReleasedEventsBeforeEnd(t *testing.T) {
	// A database-level stream returns the events of its batch before the
	// getMore that fails or finds the cursor closed. The merge must do the
	// same when the end comes in the same pass as the poll that releases an
	// event.
	errBoom := errors.New("boom")
	for name, tc := range map[string]struct {
		end     fakeStep
		wantErr error
	}{
		"close": {end: fakeStep{closed: true}},
		"error": {end: fakeStep{err: errBoom}, wantErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			orders := newFakeStream(resumeToken(beforeAll))
			users := newFakeStream(resumeToken(beforeAll))
			m := newTestMerge(t, nil, 10, orders, users)

			// The event, then the poll and the end of users, wait in inbox in
			// this order, so that one pass of TryNext adds them all.
			orders.lastEvent(eventToken(10), "orders", "8200000FFF000000010004")
			require.Eventually(t, func() bool { return m.inbox.len() == 1 }, 5*time.Second, time.Millisecond)
			// Past the event of orders, so it releases it.
			users.poll("8200000FFF000000010004")
			users.steps <- tc.end
			require.Eventually(t, func() bool { return m.inbox.len() == 3 }, 5*time.Second, time.Millisecond)

			require.True(t, m.TryNext(t.Context()), "the released event")
			assert.Equal(t, eventToken(10), m.Current().Lookup("_id", "_data").StringValue())

			assert.False(t, m.TryNext(t.Context()))
			assert.True(t, m.Closed(), "the end after the event")
			assert.ErrorIs(t, m.Err(), tc.wantErr)
		})
	}
}

func TestMergedChangeStreamTryNextEndsWithContext(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.False(t, m.TryNext(ctx))
	assert.ErrorIs(t, m.Err(), context.Canceled)
}

// eventToken is the _data of an event at cluster time t.
func eventToken(t int) string { return fmt.Sprintf("82%08X000000012B0204", t) }

// consumed is the number of steps the merge took from subs.
func consumed(sent int, subs ...*fakeStream) int {
	for _, s := range subs {
		sent -= len(s.steps)
	}
	return sent
}

func TestMergedChangeStreamBoundsEventsHeldBackInAll(t *testing.T) {
	// users holds the merge back at T=1, so the events of 5 busy collections
	// pile up. What they hold together must not grow with each collection by
	// maxPending, or a database with hundreds of collections runs out of
	// memory while one collection holds the merge back.
	const maxPending = 20
	users := newFakeStream(resumeToken("820000000100000001"))
	busy := make([]*fakeStream, 5)
	subs := []*fakeStream{users}
	for i := range busy {
		busy[i] = newFakeStream(resumeToken("820000000100000001"))
		subs = append(subs, busy[i])
	}
	m := newTestMerge(t, nil, maxPending, subs...)

	sent := 0
	for i, b := range busy {
		// More than one collection can hand over, so that each poll ends up
		// waiting for a credit.
		for j := range 40 {
			b.event(eventToken(10+j*len(busy)+i), "busy")
			sent++
		}
	}
	// The shared maxPending, the reserve of each busy collection, and one
	// event each poll holds while it waits for a credit.
	want := maxPending + len(busy)*min(credit.ReserveSize, maxPending) + len(busy)
	require.Eventually(t, func() bool { return consumed(sent, busy...) == want }, 5*time.Second, time.Millisecond)
	require.Never(t, func() bool { return consumed(sent, busy...) > want }, 50*time.Millisecond, time.Millisecond)

	users.poll("8200000FFF000000010004")
	for _, b := range busy {
		b.poll("8200000FFF000000010004")
	}
	for i := range sent {
		require.Equal(t, eventToken(10+i), nextEvent(t, m))
	}
}

func TestMergedChangeStreamMovesWhileOthersHoldAllCredits(t *testing.T) {
	// orders has events past users, which holds the merge back, and takes
	// every shared credit. users must still hand over its events one by one,
	// or the merge waits forever.
	const maxPending = 20
	orders := newFakeStream(resumeToken("820000000100000001"))
	users := newFakeStream(resumeToken("820000000100000001"))
	m := newTestMerge(t, nil, maxPending, orders, users)

	for i := range 40 {
		orders.event(eventToken(100+i), "orders")
	}
	want := maxPending + min(credit.ReserveSize, maxPending) + 1
	require.Eventually(t, func() bool { return consumed(40, orders) == want }, 5*time.Second, time.Millisecond)

	// More events than users has credits of its own.
	for i := range 3 * credit.ReserveSize {
		users.event(eventToken(2+i), "users")
	}
	for i := range 3 * credit.ReserveSize {
		require.Equal(t, eventToken(2+i), nextEvent(t, m))
	}
	users.poll("8200000FFF000000010004")
	for i := range 40 {
		require.Equal(t, eventToken(100+i), nextEvent(t, m))
	}
}

func TestMergedChangeStreamReturnsEventsWithMaxPendingZero(t *testing.T) {
	// read_batch_size sets maxPending, and nothing stops a user from setting
	// it to 0.
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 0, orders)

	orders.event("820000000A000000012B0204", "orders")
	orders.poll("8200000028000000010004")

	assert.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamCloseLetsPollsFinish(t *testing.T) {
	// The driver sends killCursors with the context of a TryNext it
	// interrupts, so a cancelled poll leaves its cursor on the server. Close
	// waits for the current poll to return instead.
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)
	require.Eventually(t, func() bool {
		return orders.waiting.Load() && users.waiting.Load()
	}, 5*time.Second, time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- m.Close(t.Context()) }()
	require.Never(t, func() bool { return len(closed) > 0 }, 50*time.Millisecond, time.Millisecond)

	orders.poll("820000000A000000010004")
	users.poll("820000000A000000010004")
	require.NoError(t, <-closed)
	assert.NoError(t, orders.Err())
	assert.NoError(t, users.Err())
	assert.Equal(t, int32(1), orders.closeCalls.Load())
	assert.Equal(t, int32(1), users.closeCalls.Load())
	// A second Close returns at once.
	require.NoError(t, m.Close(t.Context()))
}

func TestMergedChangeStreamClosesSubStreamsTogether(t *testing.T) {
	// Each close sends killCursors, a round trip. With hundreds of
	// collections, closing them one after the other outlasts the close
	// timeout, and the cursors left stay open on the server.
	subs := make([]*fakeStream, 20)
	for i := range subs {
		subs[i] = newFakeStream(resumeToken(beforeAll))
		subs[i].closeDelay = 50 * time.Millisecond
	}
	m := newTestMerge(t, nil, 10, subs...)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	require.NoError(t, m.Close(ctx))
	assert.Less(t, time.Since(start), 500*time.Millisecond)
	for _, s := range subs {
		assert.Equal(t, int32(1), s.closeCalls.Load())
	}
}

func TestMergedChangeStreamCloseCancelsPollsAtDeadline(t *testing.T) {
	// The fake's poll returns only when cancelled, so Close returns only if
	// it cancels the poll at its deadline. The sub-stream must still be able
	// to kill its cursor after that deadline.
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.NoError(t, m.Close(ctx))
	assert.Equal(t, int32(1), orders.closeCalls.Load())
	assert.NoError(t, orders.closeCtxErr, "the context of the sub-stream close")
}

func TestMergedChangeStreamBatchesWaitingUpdates(t *testing.T) {
	// Busy collections whose events alternate in time. Each event only proves
	// the other stream past the one before it, so applying one update at a
	// time would cut a batch after almost every event.
	a := newFakeStream(resumeToken(beforeAll))
	b := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 100, a, b)
	// After the opening token, beforeAll, at T5.
	for i := 0x10; i < 0x10+40; i += 2 {
		a.event(eventToken(i), "a")
		b.event(eventToken(i+1), "b")
	}
	a.poll("8200000064000000010004")
	b.poll("8200000064000000010004")
	require.Eventually(t, func() bool { return m.inbox.len() == 42 }, 5*time.Second, time.Millisecond)

	var sizes []int
	n := 0
	for range 40 {
		nextEvent(t, m)
		n++
		if m.RemainingBatchLength() == 0 {
			sizes = append(sizes, n)
			n = 0
		}
	}
	assert.Equal(t, []int{40}, sizes)
}

func TestMergedChangeStreamReportsIdleStreamsOncePerMaxAwaitTime(t *testing.T) {
	// Each false return can store a checkpoint. Idle streams must make
	// TryNext return false about once per maxAwaitTime, as one change stream
	// does, not once for each poll that moves the merged position.
	const maxAwaitTime = 300 * time.Millisecond
	// Staggered positions, so that each poll moves the merged position.
	subs := []*fakeStream{
		newFakeStream(resumeToken("820000000100000001")),
		newFakeStream(resumeToken("820000000200000001")),
		newFakeStream(resumeToken("820000000300000001")),
	}
	m := newTestMergeAwait(t, maxAwaitTime, nil, 10, subs...)
	subs[0].poll("820000000A00000001")
	subs[1].poll("820000000B00000001")
	subs[2].poll("820000000C00000001")

	start := time.Now()
	require.False(t, m.TryNext(t.Context()))
	assert.GreaterOrEqual(t, time.Since(start), maxAwaitTime)
	require.NoError(t, m.Err())
	assert.Equal(t, "820000000A00000001", m.ResumeToken().Lookup("_data").StringValue())
}

func TestMergedChangeStreamReturnsFalseWhenNothingMoves(t *testing.T) {
	// On a quiet database, the post-batch tokens of idle streams can stay the
	// same. TryNext must still return false after maxAwaitTime, as one change
	// stream does, so that the input can act on an idle round.
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.False(t, m.TryNext(ctx))
	require.NoError(t, m.Err())
}

func TestMergedChangeStreamReleasesCreditsOfDroppedEvents(t *testing.T) {
	// A resumed stream returns the events at the start's cluster time again.
	// Each dropped event must release its credit, or the stream stops
	// reading after maxPending of them.
	orders := newFakeStream(resumeToken("820000000A00000001"))
	m := newTestMerge(t, resumeToken("820000000A000000012B0A04"), 2, orders)
	for _, data := range []string{
		"820000000A000000012B0004",
		"820000000A000000012B0204",
		"820000000A000000012B0404",
		"820000000A000000012B0604",
		"820000000A000000012B0804",
	} {
		orders.event(data, "orders")
	}
	orders.event("8200000014000000012B0204", "orders")

	assert.Equal(t, "8200000014000000012B0204", nextEvent(t, m))
}

func TestNewMergedChangeStreamHoldsNoBufferWhenIdle(t *testing.T) {
	// read_batch_size sets maxPending, and a database can have hundreds of
	// collections. Memory that grows with both at open, before any event, can
	// reach hundreds of MiB.
	const maxPending = 1 << 20
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	newTestMerge(t, nil, maxPending,
		newFakeStream(resumeToken("820000000100000001")),
		newFakeStream(resumeToken("820000000100000001")),
	)
	runtime.ReadMemStats(&after)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestNewMergedChangeStreamRejectsNoStreams(t *testing.T) {
	_, err := newMergedChangeStream(nil, nil, 10, testMaxAwaitTime)
	require.ErrorContains(t, err, "no change stream to merge")
}

// len is the number of polls that wait for TryNext.
func (in *mergeInbox) len() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return len(in.polls)
}
