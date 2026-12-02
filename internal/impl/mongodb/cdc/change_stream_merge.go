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
	// credits[i] holds one value per update of sub-stream i in the merge:
	// from its poll until TryNext applies it, or for an event that order
	// keeps, until order returns it. Its capacity bounds the events a
	// sub-stream buffers while another one holds the merge back, and the
	// size of inbox. The sub-stream that holds the merge back has no update
	// in the merge while TryNext waits, so it never waits for a credit.
	credits []chan struct{}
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
	// token is the event's _id, or the post-batch resume token.
	token bson.Raw
	// postBatch is the post-batch resume token when the event ends its
	// batch, nil otherwise. It is the sub-stream's position after the event.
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
		credits:      make([]chan struct{}, len(subs)),
		order:        order,
		maxAwaitTime: maxAwaitTime,
	}
	for i := range subs {
		m.credits[i] = make(chan struct{}, maxPending)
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
			raw := slices.Clone(s.Current())
			token, ok := raw.Lookup("_id").DocumentOK()
			if !ok {
				u = streamUpdate{sub: i, err: errors.New("change event has no resume token"), closed: true}
				break
			}
			// A copy, as the position of the sub-stream can outlive the event,
			// which can be megabytes with document images.
			u = streamUpdate{sub: i, event: raw, token: slices.Clone(token)}
			// After the last event of a batch, the driver reports the
			// post-batch resume token, which can be far past the event.
			// Without it, the merge would wait for the next getMore of this
			// sub-stream, up to maxAwaitTime when it is idle.
			if postBatch := s.ResumeToken(); s.RemainingBatchLength() == 0 && !bytes.Equal(postBatch, token) {
				u.postBatch = slices.Clone(postBatch)
			}
		case s.Err() != nil || s.Closed():
			u = streamUpdate{sub: i, err: s.Err(), closed: true}
		default:
			u = streamUpdate{sub: i, token: slices.Clone(s.ResumeToken())}
		}
		if u.closed {
			// Without a credit: the sub-stream may hold them all, and the
			// error must still reach TryNext.
			m.inbox.put(u)
			return
		}
		select {
		case m.credits[i] <- struct{}{}:
		case <-m.shutSig.SoftStopChan():
			return
		}
		m.inbox.put(u)
	}
}

// TryNext reports whether an event is available as Current. Like the
// driver's TryNext, it waits up to maxAwaitTime for an event and returns
// false if none is released in time, or if the stream ended.
func (m *mergedChangeStream) TryNext(ctx context.Context) bool {
	// Fast path: a stream that ended stays ended, and an event that was
	// already released returns at once, without a wait.
	if m.err != nil {
		return false
	}
	if m.next() {
		return true
	}
	if m.closed {
		return false
	}

	// Slow path: nothing is released yet. The deadline is one getMore of a
	// single change stream.
	timer := time.NewTimer(m.maxAwaitTime)
	defer timer.Stop()
	for {
		// 1. Apply every update the polls sent since the last loop: events,
		//    post-batch tokens, errors and closes. One pass over all of them
		//    lets the events they release come out as one batch.
		for _, u := range m.inbox.take() {
			m.apply(u)
			if m.err != nil {
				return false
			}
			if m.closed {
				break
			}
		}

		// 2. Return the next released event, if the updates released one.
		if m.next() {
			return true
		}
		if m.closed {
			return false
		}

		// 3. Wait for more updates, the deadline, or the caller.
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
		<-m.credits[sub]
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
		<-m.credits[u.sub]
		if u.token == nil {
			// Servers before 4.0.7 send no post-batch resume token, so the
			// poll does not move the position.
			return
		}
		m.err = m.order.addEmptyPoll(u.sub, u.token)
	default:
		dropped, err := m.order.addEvent(u.sub, u.event, u.token)
		if dropped {
			<-m.credits[u.sub]
		}
		if err == nil && u.postBatch != nil {
			err = m.order.addPosition(u.sub, u.postBatch)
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
	// Ends the context of the polls, which have all returned.
	m.shutSig.TriggerHardStop()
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
