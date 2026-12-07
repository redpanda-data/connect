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

	"github.com/redpanda-data/connect/v4/internal/replication/credit"
)

// mergedChangeStream is one changeStream made of one sub-stream per
// collection. A collection-level stream needs find and changeStream only on
// its collection, where a database-level stream needs them on the whole
// database.
//
// It returns the events of all sub-streams in the order of a database-level
// stream. The events go through three stages:
//
//	sub-stream ─ feed ─┐
//	sub-stream ─ feed ─┼─▶ inbox ─▶ order ─▶ TryNext, Current
//	sub-stream ─ feed ─┘
//
// Step by step:
//
//  1. Each feed polls its sub-stream on its own goroutine, and puts every poll
//     in inbox.
//  2. TryNext takes the polls that wait in inbox and adds them to order.
//  3. order releases an event when every sub-stream is past it. So an event
//     can wait for up to maxAwaitTime, the time an idle sub-stream takes to
//     report a new position.
//
// Every method other than the feeds runs on the caller's goroutine, which must
// be one goroutine at a time, as for *mongo.ChangeStream.
type mergedChangeStream struct {
	feeds []*subFeed
	inbox mergeInbox
	order *mergeOrder
	// kept[i] are the credits of the events of sub-stream i that order
	// holds, oldest first. order returns the events of one sub-stream in the
	// order it got them, so next gives back the oldest. Only TryNext uses it.
	kept [][]*credit.Credit

	// maxAwaitTime is how long TryNext waits for an event before it returns
	// false, like one getMore of a single change stream.
	maxAwaitTime time.Duration
	// err is the error that ended the merge: of a sub-stream, of order, or of
	// the caller's context.
	err error
	// closed is set when a sub-stream ended. The merge cannot order events
	// past it, so it ends too.
	closed bool

	// shutSig stops the feeds, and reports when they all returned. A soft stop
	// ends them after their current poll. A hard stop also interrupts the
	// poll, which Close does only at its deadline: the driver then sends
	// killCursors with the cancelled context, so the cursor stays on the
	// server until it times out.
	shutSig *shutdown.Signaller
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
// maxPending is the size of the credit pool that the sub-streams share, and
// the most events one batch holds.
// maxAwaitTime is the wait of one TryNext with no event. On success the merge
// owns subs, and its Close closes them. On error the caller still owns them.
func newMergedChangeStream(subs []changeStream, start bson.Raw, maxPending int, maxAwaitTime time.Duration) (*mergedChangeStream, error) {
	if len(subs) == 0 {
		return nil, errors.New("merging change streams: no change stream to merge")
	}
	// At least 1, as in credit.NewPool: the batch of order has the size of
	// the pool.
	maxPending = max(maxPending, 1)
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
		feeds:        make([]*subFeed, len(subs)),
		kept:         make([][]*credit.Credit, len(subs)),
		inbox:        mergeInbox{wake: make(chan struct{}, 1)},
		order:        order,
		maxAwaitTime: maxAwaitTime,
		shutSig:      shutdown.NewSignaller(),
	}
	credits := credit.NewPool(len(subs), maxPending)
	for i, s := range subs {
		m.feeds[i] = &subFeed{sub: i, stream: s, credits: credits}
	}
	m.start()
	return m, nil
}

// start runs each feed on its own goroutine until shutSig stops them.
func (m *mergedChangeStream) start() {
	ctx, cancel := m.shutSig.HardStopCtx(context.Background())
	var wg sync.WaitGroup
	for _, f := range m.feeds {
		wg.Go(func() { f.run(ctx, m.shutSig.SoftStopChan(), &m.inbox) })
	}
	go func() {
		wg.Wait()
		cancel()
		m.shutSig.TriggerHasStopped()
	}()
}

// TryNext reports whether an event is available as Current. Like the
// driver's TryNext, it waits up to maxAwaitTime for an event and returns
// false if none is released in time, or if the stream ended.
func (m *mergedChangeStream) TryNext(ctx context.Context) bool {
	// deadline starts at the first wait, so that an event already released
	// needs no timer.
	var deadline <-chan time.Time
	for {
		switch {
		case m.next():
			// First, as a database-level stream returns the events of its
			// batch before the getMore that fails or finds the cursor closed.
			// After an error in order itself, next releases nothing.
			return true
		case m.err != nil, m.closed:
			return false
		case m.addInbox():
			// The polls can release events: look again.
			continue
		}
		if deadline == nil {
			deadline = time.After(m.maxAwaitTime)
		}
		select {
		case <-m.inbox.wake:
			// A feed put a poll in inbox.
		case <-deadline:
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

// next makes the next released event Current, if any. The merge is then done
// with the event, so it releases its credit.
func (m *mergedChangeStream) next() bool {
	sub, ok := m.order.next()
	if ok {
		kept := m.kept[sub]
		kept[0].Release()
		// Clear the slot, so that the array does not keep the credit alive.
		kept[0] = nil
		m.kept[sub] = kept[1:]
	}
	return ok
}

// addInbox adds every poll that waits in inbox to order, and reports whether
// there was one. One pass over all of them lets the events they release come
// out as one batch.
func (m *mergedChangeStream) addInbox() bool {
	polls := m.inbox.take()
	for _, p := range polls {
		if m.add(p); m.err != nil || m.closed {
			break
		}
	}
	return len(polls) > 0
}

// add adds p to order. The merge is done with an empty poll, a dropped event
// or an event that order refuses at once, so it releases their credits here.
func (m *mergedChangeStream) add(p pollResult) {
	switch {
	case p.ended:
		if p.err != nil {
			m.err = fmt.Errorf("reading change stream %d: %w", p.sub, p.err)
		}
		m.closed = true
	case p.event == nil:
		p.credit.Release()
		m.err = m.order.addEmptyPoll(p.sub, p.postBatch)
	default:
		dropped, err := m.order.addEvent(p.sub, p.event, p.postBatch)
		if dropped || err != nil {
			p.credit.Release()
		} else {
			m.kept[p.sub] = append(m.kept[p.sub], p.credit)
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

// Closed reports whether a sub-stream ended.
func (m *mergedChangeStream) Closed() bool { return m.closed }

// Close stops the feeds and closes every sub-stream at once. It waits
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
	errs := make([]error, len(m.feeds))
	var wg sync.WaitGroup
	for i, f := range m.feeds {
		wg.Go(func() { errs[i] = f.stream.Close(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// subFeed polls one sub-stream on its own goroutine, because an empty poll
// blocks for maxAwaitTime and polling the sub-streams in turn would add those
// waits up.
type subFeed struct {
	sub    int
	stream changeStream
	// credits limits how far the feeds read ahead of the merge. All feeds
	// share it. A feed does not wait for TryNext, and the merge can hold an
	// event for up to maxAwaitTime. Without a limit, a busy sub-stream would
	// fill memory. With it, the feeds stop at maxPending polls in the merge,
	// plus a reserve for each, and the rest stays in the oplog.
	//
	// The feed takes a credit before it puts a poll in inbox. The merge
	// gives it back when it is done with the poll: at once for an empty
	// poll or a dropped event, and when TryNext returns a kept event. The
	// sub-stream that holds the merge back has no poll in the merge while
	// TryNext waits, so it has no credit out, and its reserve lets it hand
	// over the poll that moves the merge. Without the reserve, the other
	// feeds could hold the whole pool, and the merge would deadlock.
	credits credit.Pool
}

// run polls the sub-stream and puts each poll in inbox, until the sub-stream
// ends or stop is closed.
func (f *subFeed) run(ctx context.Context, stop <-chan struct{}, inbox *mergeInbox) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		p := f.read(ctx)
		if p.ended {
			// Without a credit: the merge may hold them all, and the end must
			// still reach TryNext.
			inbox.put(p)
			return
		}
		c, ok := f.credits.Acquire(f.sub, stop)
		if !ok {
			return
		}
		p.credit = c
		inbox.put(p)
	}
}

// read polls the sub-stream once.
func (f *subFeed) read(ctx context.Context) pollResult {
	s := f.stream
	switch {
	case s.TryNext(ctx):
		// A copy: Current is valid only until the next TryNext.
		p := pollResult{sub: f.sub, event: slices.Clone(s.Current())}
		// After the last event of a batch, the driver reports the post-batch
		// resume token, which can be far past the event. Without it, the
		// merge would wait for the next getMore of this sub-stream, up to
		// maxAwaitTime when it is idle.
		if s.RemainingBatchLength() == 0 {
			p.postBatch = slices.Clone(s.ResumeToken())
		}
		return p
	case s.Err() != nil || s.Closed():
		return pollResult{sub: f.sub, err: s.Err(), ended: true}
	default:
		return pollResult{sub: f.sub, postBatch: slices.Clone(s.ResumeToken())}
	}
}

// pollResult is what a feed puts in inbox for each poll of its sub-stream.
type pollResult struct {
	sub int
	// event is the change event, nil for an empty poll.
	event bson.Raw
	// postBatch is the post-batch resume token, the sub-stream's position
	// after the poll. It is set for an empty poll and for an event that ends
	// its batch, and nil for an event inside a batch.
	postBatch bson.Raw
	// ended is set when the sub-stream ended, with err if it failed.
	ended bool
	err   error
	// credit is the credit the feed took for the poll, nil for an end.
	credit *credit.Credit
}

// mergeInbox is the queue from the feeds to TryNext. It grows with the polls
// that wait, which the credits bound, so an idle merge holds no buffer.
type mergeInbox struct {
	mu    sync.Mutex
	polls []pollResult
	// wake holds a value when put added a poll since TryNext last waited.
	wake chan struct{}
}

func (b *mergeInbox) put(p pollResult) {
	b.mu.Lock()
	b.polls = append(b.polls, p)
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// take returns every poll that waits, in the order of put.
func (b *mergeInbox) take() []pollResult {
	b.mu.Lock()
	polls := b.polls
	b.polls = nil
	b.mu.Unlock()
	return polls
}
