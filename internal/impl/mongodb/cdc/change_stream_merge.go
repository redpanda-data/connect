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
	"slices"
	"sync"
	"time"

	"github.com/Jeffail/shutdown"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// mergedChangeStream is one changeStream made of one sub-stream per
// collection. A collection-level stream needs find and changeStream only on
// its collection, where a database-level stream needs them on the whole
// database.
//
// It returns the events of all sub-streams in the order mergeOrder gives,
// which is the order of a database-level stream. An event is held until
// every sub-stream is past it, so it can wait for up to the sub-streams'
// maxAwaitTime, the time an idle sub-stream takes to report a new position.
//
// One goroutine per sub-stream polls it, because an empty poll blocks for
// maxAwaitTime and polling the sub-streams in turn would add those waits up.
// Every other method runs on the caller's goroutine, which must be one
// goroutine at a time, as for *mongo.ChangeStream.
type mergedChangeStream struct {
	subs  []changeStream
	inbox mergeInbox
	// credits bounds the events the sub-streams buffer while one of them
	// holds the merge back, and the size of inbox.
	credits mergeCredits
	order   *mergeOrder
	// maxAwaitTime is how long TryNext waits for an event before it returns
	// false, like one getMore of a single change stream.
	maxAwaitTime time.Duration
	err          error
	closed       bool

	// shutSig stops the goroutines, and reports when they all returned. A
	// soft stop ends them after their current poll. A hard stop also
	// interrupts the poll, which Close does only at its deadline: the driver
	// then sends killCursors with the cancelled context, so the cursor stays
	// on the server until it times out.
	shutSig *shutdown.Signaller
}

// subStreamReserve is the number of credits that only one sub-stream can use.
const subStreamReserve = 10

// mergeCredits holds one credit per update in the merge: from its poll until
// TryNext applies it, or for an event that order keeps, until order returns
// it.
//
// All sub-streams share a pool of maxPending credits, so that a busy
// collection can use all of it while the others are idle. With one budget
// per sub-stream instead, the memory of the merge would grow with each
// collection, and an even split would shrink the batches of a busy one.
//
// Each sub-stream also has a reserve that only it can use. The sub-stream
// that holds the merge back has no update in the merge while TryNext waits:
// its events are all released. So its reserve is free, and it can hand over
// the update that moves the merge, also when the others hold the whole pool.
// A pool without reserves would deadlock there.
type mergeCredits struct {
	pool chan struct{}
	// reserve[i] holds the credits sub-stream i took from its reserve.
	reserve []chan struct{}
}

func newMergeCredits(n, maxPending int) mergeCredits {
	c := mergeCredits{
		pool:    make(chan struct{}, maxPending),
		reserve: make([]chan struct{}, n),
	}
	for i := range c.reserve {
		c.reserve[i] = make(chan struct{}, min(subStreamReserve, maxPending))
	}
	return c
}

// acquire takes a credit for sub-stream i, from the pool if one is free, so
// that the reserve stays free for when sub-stream i holds the merge back. It
// returns false if stop closes first.
func (c mergeCredits) acquire(i int, stop <-chan struct{}) bool {
	select {
	case c.pool <- struct{}{}:
		return true
	default:
	}
	select {
	case c.pool <- struct{}{}:
	case c.reserve[i] <- struct{}{}:
	case <-stop:
		return false
	}
	return true
}

// release gives back a credit of sub-stream i, to its reserve first. The
// credits are alike, so this keeps the count of each right, and it frees the
// reserve first.
func (c mergeCredits) release(i int) {
	select {
	case <-c.reserve[i]:
	default:
		<-c.pool
	}
}

// mergeInbox is the queue from the poll goroutines to TryNext. It grows with
// the updates that wait, which the credits bound, so an idle merge holds no
// buffer.
type mergeInbox struct {
	mu      sync.Mutex
	updates []streamUpdate
	// wake holds a value when put added an update since TryNext last waited.
	wake chan struct{}
}

func (b *mergeInbox) put(u streamUpdate) {
	b.mu.Lock()
	b.updates = append(b.updates, u)
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// take returns every update that waits, in the order of put.
func (b *mergeInbox) take() []streamUpdate {
	b.mu.Lock()
	updates := b.updates
	b.updates = nil
	b.mu.Unlock()
	return updates
}

// streamUpdate is what a sub-stream's goroutine sends for each poll.
type streamUpdate struct {
	sub int
	// event is the change event, nil for an empty poll.
	event bson.Raw
	// postBatch is the post-batch resume token, the sub-stream's position
	// after the poll. It is set for an empty poll and for an event that ends
	// its batch, and nil for an event inside a batch.
	postBatch bson.Raw
	err       error
	closed    bool
}

// newMergedChangeStream merges subs and drops their events at or before
// start.
//
// Unlike a single database-level stream, which resumes exclusively via
// resumeAfter, per-collection subs cannot share one event's resume token and
// are expected to start inclusively at start's cluster time, so the merge
// filters out start and earlier peers itself. A stream that resumes after a
// token must return that token before any later event, or the server fails
// with ChangeStreamFatalError (280), and a sub-stream never returns an event
// of another collection:
// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/pipeline/document_source_change_stream_ensure_resume_token_present.cpp#L122-L126
//
// No event is lost or repeated. Every event after start has a cluster time at
// or after start's, so its sub-stream returns it. The events at or before
// start, in token order, are the ones the input already emitted.
//
// start is nil on a first start.
// maxPending is the number of events a sub-stream may buffer in the merge, and
// the most events one batch holds.
// maxAwaitTime is the wait of one TryNext with no event. On success the merge
// owns subs, and its Close closes them. On error the caller still owns them.
func newMergedChangeStream(subs []changeStream, start bson.Raw, maxPending int, maxAwaitTime time.Duration) (*mergedChangeStream, error) {
	// At least 1: a poll takes a credit before it hands an event over, so
	// with none it would block on its first event.
	maxPending = max(maxPending, 1)
	if len(subs) == 0 {
		return nil, errors.New("merging change streams: no change stream to merge")
	}
	opening := make([]bson.Raw, len(subs))
	for i, s := range subs {
		// The token of the opening aggregate, if the server sent one.
		opening[i] = s.ResumeToken()
	}
	order, err := newMergeOrder(start, opening, maxPending)
	if err != nil {
		return nil, err
	}
	m := &mergedChangeStream{
		subs:         subs,
		inbox:        mergeInbox{wake: make(chan struct{}, 1)},
		credits:      newMergeCredits(len(subs), maxPending),
		order:        order,
		maxAwaitTime: maxAwaitTime,
	}

	m.shutSig = shutdown.NewSignaller()
	ctx, cancel := m.shutSig.HardStopCtx(context.Background())
	var wg sync.WaitGroup
	for i := range subs {
		wg.Go(func() { m.poll(ctx, i) })
	}
	go func() {
		wg.Wait()
		cancel()
		m.shutSig.TriggerHasStopped()
	}()
	return m, nil
}

func (m *mergedChangeStream) poll(ctx context.Context, i int) {
	s := m.subs[i]
	for {
		select {
		case <-m.shutSig.SoftStopChan():
			return
		default:
		}
		var u streamUpdate
		switch {
		case s.TryNext(ctx):
			// A copy: Current is valid only until the next TryNext.
			u = streamUpdate{sub: i, event: slices.Clone(s.Current())}
			// After the last event of a batch, the driver reports the
			// post-batch resume token, which can be far past the event.
			// Without it, the merge would wait for the next getMore of this
			// sub-stream, up to maxAwaitTime when it is idle.
			if s.RemainingBatchLength() == 0 {
				u.postBatch = slices.Clone(s.ResumeToken())
			}
		case s.Err() != nil || s.Closed():
			// Without a credit: the sub-stream may hold them all, and the
			// error must still reach TryNext.
			m.inbox.put(streamUpdate{sub: i, err: s.Err(), closed: true})
			return
		default:
			u = streamUpdate{sub: i, postBatch: slices.Clone(s.ResumeToken())}
		}
		if !m.credits.acquire(i, m.shutSig.SoftStopChan()) {
			return
		}
		m.inbox.put(u)
	}
}

// TryNext reports whether an event is available as Current. Like the
// driver's TryNext, it waits up to maxAwaitTime for an event and returns
// false if none is released in time, or if the stream ended.
func (m *mergedChangeStream) TryNext(ctx context.Context) bool {
	// timer is the deadline, one getMore of a single change stream. It starts
	// at the first wait, so that an event already released needs no timer.
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		// 1. A stream that ended stays ended. Return the next released event,
		//    if there is one.
		if m.err != nil {
			return false
		}
		if m.next() {
			return true
		}
		if m.closed {
			return false
		}

		// 2. Apply every update the polls sent since the last loop: events,
		//    post-batch tokens, errors and closes, then go back to step 1.
		//    One pass over all of them lets the events they release come out
		//    as one batch.
		if updates := m.inbox.take(); len(updates) > 0 {
			for _, u := range updates {
				m.apply(u)
				if m.err != nil || m.closed {
					break
				}
			}
			continue
		}

		// 3. Wait for more updates, the deadline, or the caller.
		if timer == nil {
			timer = time.NewTimer(m.maxAwaitTime)
		}
		select {
		case <-m.inbox.wake:
			// A poll sent an update: go back to step 1.
		case <-timer.C:
			// Idle: the input commits ResumeToken, the merged position, as
			// it does after an empty getMore of a database-level stream.
			return false
		case <-ctx.Done():
			// Like the driver: a cancelled context ends the stream.
			m.err = ctx.Err()
			return false
		}
	}
}

// next makes the next released event Current, if any, and returns its credit.
func (m *mergedChangeStream) next() bool {
	sub, ok := m.order.next()
	if ok {
		m.credits.release(sub)
	}
	return ok
}

// apply records u.
func (m *mergedChangeStream) apply(u streamUpdate) {
	switch {
	case u.closed:
		if u.err != nil {
			m.err = fmt.Errorf("reading change stream %d: %w", u.sub, u.err)
		}
		m.closed = true
	case u.event == nil:
		m.credits.release(u.sub)
		m.err = m.order.addEmptyPoll(u.sub, u.postBatch)
	default:
		dropped, err := m.order.addEvent(u.sub, u.event, u.postBatch)
		if dropped {
			m.credits.release(u.sub)
		}
		m.err = err
	}
}

func (m *mergedChangeStream) Current() bson.Raw { return m.order.current() }

// ResumeToken is the position mergeOrder reports: the current event's token
// inside a batch, as the driver's is, and the merged post-batch position past
// it.
func (m *mergedChangeStream) ResumeToken() bson.Raw { return m.order.resumeToken() }

func (m *mergedChangeStream) RemainingBatchLength() int { return m.order.remaining() }

func (m *mergedChangeStream) Err() error { return m.err }

// Closed reports whether a sub-stream was closed by the server. The merge
// cannot order events past a sub-stream that ended, so it ends too.
func (m *mergedChangeStream) Closed() bool { return m.closed }

// Close stops the goroutines and closes every sub-stream at once. It waits
// for the current polls to return, up to maxAwaitTime, so that each
// sub-stream can kill its cursor, and interrupts them when ctx is done.
//
// A second call closes the sub-streams again, which returns nil, as a second
// Close of a driver change stream does.
func (m *mergedChangeStream) Close(ctx context.Context) error {
	m.shutSig.TriggerSoftStop()
	select {
	case <-m.shutSig.HasStoppedChan():
	case <-ctx.Done():
		m.shutSig.TriggerHardStop()
		<-m.shutSig.HasStoppedChan()
	}
	// In parallel, as each close is a killCursors round trip: one after the
	// other, hundreds of them can outlast ctx and leave cursors open.
	errs := make([]error, len(m.subs))
	var wg sync.WaitGroup
	for i, s := range m.subs {
		wg.Go(func() { errs[i] = s.Close(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}
