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
	"container/heap"
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/redpanda-data/connect/v4/internal/replication/credit"
)

// mergeOrder puts the events of the sub-streams of a mergedChangeStream in
// resume token order, which is the order a database-level stream returns
// them in, transactions that span collections included: a token's KeyString
// starts with the cluster time and then the transaction op index.
//
// It holds an event until every sub-stream is past it, as proven by a later
// event or post-batch resume token of that sub-stream, and then releases it.
// It is synchronous: mergedChangeStream feeds it what its poll goroutines
// read, on the goroutine that calls TryNext.
//
// It keeps the bson.Raw values that addEvent and addEmptyPoll get, without a
// copy: the caller must not change them later. The driver's Current is valid
// only until the next TryNext, so the caller copies it, and the tokens, first.
// current and resumeToken return the values it keeps: the caller must not
// change them.
type mergeOrder struct {
	// start is the position the merge resumes after: events at or before it
	// are dropped. The sub-streams start at its cluster time, which is
	// inclusive, so they return it and its transaction peers again.
	start mergePosition
	// opening[i] is the token sub-stream i opened at, until its first event.
	// An empty poll that repeats it keeps the position as is.
	opening []bson.Raw
	// maxBatch is the most events one batch in ready holds. It is at least 1.
	maxBatch int

	// positions[i] is the position sub-stream i is through: its last event or
	// post-batch resume token. Zero until the sub-stream reports one.
	positions []mergePosition
	// low is the lowest of positions: no sub-stream can still return an event
	// at or before it, so the pending events at or before it are released.
	low     mergePosition
	pending mergeHeap
	// ready is the current batch: up to maxBatch released events, in
	// order, that next has not returned yet. next takes the next batch from
	// pending once it is empty, so a batch does not grow with the number of
	// sub-streams that release events at once.
	ready []mergedEvent
	// last is the event next returned last.
	last mergedEvent
	// err is the first error of an add call. Once it is set, every add call
	// returns it and next releases no more events: the positions are no
	// longer proven, so an event could come out of order.
	err error
}

// newMergeOrder orders the events of len(opening) sub-streams. start is the
// position to resume after, nil on a first start. opening[i] is the token
// sub-stream i opened at, nil if the server sent none. maxBatch is the
// most events one batch holds.
func newMergeOrder(start bson.Raw, opening []bson.Raw, maxBatch int) (*mergeOrder, error) {
	o := &mergeOrder{
		opening:   make([]bson.Raw, len(opening)),
		maxBatch:  max(maxBatch, 1),
		positions: make([]mergePosition, len(opening)),
	}
	if start != nil {
		var err error
		if o.start, err = newMergePosition(slices.Clone(start)); err != nil {
			return nil, fmt.Errorf("parsing start position: %w", err)
		}
	}
	for i, token := range opening {
		if token == nil {
			continue
		}
		o.opening[i] = slices.Clone(token)
		pos, err := parseStreamPosition(i, o.opening[i])
		if err != nil {
			return nil, err
		}
		o.positions[i] = pos
	}
	o.advanceLow()
	return o, nil
}

// addEvent adds an event of sub-stream sub. Its _id is its resume token.
// postBatch is the post-batch resume token of its batch if the event is the
// last of the batch, nil otherwise. That token can be past the event, when the
// stream read further and found nothing more for its collection. For an empty
// poll, use addEmptyPoll.
//
// c is the credit of the poll that brought the event, or nil. mergeOrder keeps
// it with the event and next returns it, but it never releases it.
//
// It reports whether the event was dropped because it is at or before the
// start. The caller keeps the credit of a dropped event.
func (o *mergeOrder) addEvent(sub int, raw, postBatch bson.Raw, c *credit.Credit) (dropped bool, err error) {
	if o.err != nil {
		return false, o.err
	}
	token, ok := raw.Lookup("_id").DocumentOK()
	if !ok {
		return false, o.fail(fmt.Errorf("change stream %d returned an event without a resume token", sub))
	}
	// A copy, as the position of the sub-stream can outlive the event, which
	// can be megabytes with document images.
	pos, err := parseStreamPosition(sub, slices.Clone(token))
	if err != nil {
		return false, o.fail(err)
	}
	// The tokens of one stream only go up. An event at or before its stream's
	// position could already be past low, so it would come out of order, or
	// be lost on the next resume. Fail the read instead.
	if !pos.after(o.positions[sub]) {
		return false, o.fail(fmt.Errorf("change stream %d returned an event at or before its position", sub))
	}
	var batchEnd mergePosition
	if postBatch != nil {
		if batchEnd, err = parseStreamPosition(sub, postBatch); err != nil {
			return false, o.fail(err)
		}
	}

	o.positions[sub] = pos
	o.opening[sub] = nil
	if dropped = !pos.after(o.start); !dropped {
		heap.Push(&o.pending, mergedEvent{sub: sub, pos: pos, raw: raw, credit: c})
	}
	// The post-batch token is often the token of the event itself.
	o.raise(sub, batchEnd)
	o.advanceLow()
	return dropped, nil
}

// addEmptyPoll adds the post-batch resume token of an empty poll of
// sub-stream sub. The stream has returned every event at the cluster time
// of that token, so the position is the end of that time.
//
// A token that repeats the opening token of the stream, before its first
// event, keeps the position as is.
func (o *mergeOrder) addEmptyPoll(sub int, token bson.Raw) error {
	if o.err != nil {
		return o.err
	}
	pos, err := parseStreamPosition(sub, token)
	if err != nil {
		return o.fail(err)
	}
	// With a batchSize of 1 or more, the server sends an empty batch only
	// when the stream read the oplog to its end, also in the first batch
	// after a driver resume:
	// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/commands/run_aggregate.cpp#L199-L249
	// The token is then a high-water mark at the last oplog time it read, or
	// the token of its last event if it read no later time:
	// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/pipeline/plan_executor_pipeline.cpp#L181-L196
	// Both sort before other events at their time, so the position is the
	// end of that time. Else the rest of a transaction in another sub-stream
	// would wait for a later oplog entry, up to 20 s on a quiet database.
	//
	// A probe that resumed inside a transaction saw this on MongoDB 4.4,
	// the oldest server the driver supports, and on 8.0.
	//
	// One empty poll does not come from an empty batch: after an invalidate,
	// collectionChangeStream reopens and reports the token of the drop or
	// rename. That is also the end of its time, because a drop or a rename
	// cannot run in a transaction, so it is the only oplog entry at its time.
	//
	// The opening token is a high-water mark at the time the stream opened
	// at, and that time can still get events: the server can give it to the
	// next write.
	if !bytes.Equal(token, o.opening[sub]) {
		pos = pos.endOfClusterTime()
	}
	o.raise(sub, pos)
	o.advanceLow()
	return nil
}

// fail records err as the first error of the order, and returns it.
func (o *mergeOrder) fail(err error) error {
	o.err = err
	return err
}

// raise moves the position of sub-stream sub to pos, if pos is later. A zero
// pos, or a post-batch token at the last event of its stream, keeps the
// position as is.
func (o *mergeOrder) raise(sub int, pos mergePosition) {
	if pos.after(o.positions[sub]) {
		o.positions[sub] = pos
	}
}

// advanceLow moves low to the lowest sub-stream position, which releases the
// pending events at or before it.
func (o *mergeOrder) advanceLow() {
	var low mergePosition
	for _, p := range o.positions {
		if p.isZero() {
			// A sub-stream without a position may still return any event.
			return
		}
		if low.isZero() || low.after(p) {
			low = p
		}
	}
	if low.after(o.low) {
		o.low = low
	}
}

// released reports whether a pending event is at or before low.
func (o *mergeOrder) released() bool {
	return o.pending.Len() > 0 && !o.pending[0].pos.after(o.low)
}

// drained reports whether next has returned every released event.
func (o *mergeOrder) drained() bool {
	return len(o.ready) == 0 && !o.released()
}

// next makes the next released event current, if any, and returns its credit.
func (o *mergeOrder) next() (c *credit.Credit, ok bool) {
	if o.err != nil {
		return nil, false
	}
	if len(o.ready) == 0 {
		o.fillBatch()
	}
	if len(o.ready) == 0 {
		return nil, false
	}
	o.last = o.ready[0]
	// Clear the slot and drop a drained array, so that the array does not
	// keep returned events alive.
	o.ready[0] = mergedEvent{}
	o.ready = o.ready[1:]
	if len(o.ready) == 0 {
		o.ready = nil
	}
	// last keeps the event for current and resumeToken, but the credit
	// is the caller's now.
	c, o.last.credit = o.last.credit, nil
	return c, true
}

// fillBatch moves up to maxBatch released events from pending to ready.
func (o *mergeOrder) fillBatch() {
	for len(o.ready) < o.maxBatch && o.released() {
		o.ready = append(o.ready, heap.Pop(&o.pending).(mergedEvent))
	}
}

// current is the event next returned last.
func (o *mergeOrder) current() bson.Raw { return o.last.raw }

// resumeToken is the current event's token while released events remain, as
// the driver's is inside a batch. Past them it is low, the merged post-batch
// position, but never before the start or the current event.
func (o *mergeOrder) resumeToken() bson.Raw {
	pos := o.start
	if o.last.pos.after(pos) {
		pos = o.last.pos
	}
	// A position at the end of a cluster time keeps its post-batch token,
	// which sorts before the events at that time. Resuming from it after the
	// current event would return that event again.
	if o.drained() && o.low.tokenAfter(pos) {
		pos = o.low
	}
	return pos.token
}

// idlePosition is the cluster time up to which the merge has returned every
// change, after an empty poll. The merge can still hold back the other
// events of the transaction of the current event, so like the start, that
// event does not cover its own time.
func (o *mergeOrder) idlePosition() (bson.Timestamp, error) {
	last := o.start.token
	if !o.last.pos.isZero() {
		last = o.last.pos.token
	}
	return idlePosition(o.resumeToken(), last)
}

// remaining is the number of events left in the current batch.
func (o *mergeOrder) remaining() int { return len(o.ready) }

// mergePosition is a resume token and its KeyString, which orders it. The
// zero value sorts before every token.
type mergePosition struct {
	token bson.Raw
	// keyString orders the position: the KeyString of token, or for a
	// position at the end of a cluster time, a key after every event at that
	// time.
	keyString []byte
	// tokenKey is the KeyString of token when keyString is not, nil
	// otherwise.
	tokenKey []byte
}

// parseStreamPosition is the position of token, read from sub-stream sub.
func parseStreamPosition(sub int, token bson.Raw) (mergePosition, error) {
	pos, err := newMergePosition(token)
	if err != nil {
		return mergePosition{}, fmt.Errorf("parsing change stream %d position: %w", sub, err)
	}
	return pos, nil
}

func newMergePosition(token bson.Raw) (mergePosition, error) {
	keyString, err := resumeTokenKeyString(token)
	if err != nil {
		return mergePosition{}, err
	}
	return mergePosition{token: token, keyString: keyString}, nil
}

// endOfClusterTime is p moved past every event at its cluster time, and
// before the next one. A KeyString starts with the cluster time: a type byte
// and 8 bytes of timestamp.
func (p mergePosition) endOfClusterTime() mergePosition {
	const (
		clusterTimeLen = 1 + 8
		// afterEveryKey is a KeyString byte above every type byte, so it
		// sorts after every key that follows the cluster time.
		afterEveryKey = 0xFF
	)
	if len(p.keyString) < clusterTimeLen {
		return p
	}
	return mergePosition{
		token:     p.token,
		keyString: append(slices.Clone(p.keyString[:clusterTimeLen]), afterEveryKey),
		tokenKey:  p.tokenKeyString(),
	}
}

// tokenKeyString is the KeyString of p's token, which orders it as a resume
// position.
func (p mergePosition) tokenKeyString() []byte {
	if p.tokenKey != nil {
		return p.tokenKey
	}
	return p.keyString
}

// tokenAfter reports whether p's token resumes after other's token. Unlike
// after, it ignores the end-of-cluster-time adjustment.
func (p mergePosition) tokenAfter(other mergePosition) bool {
	return bytes.Compare(p.tokenKeyString(), other.tokenKeyString()) > 0
}

func (p mergePosition) isZero() bool { return p.keyString == nil }

// after reports whether p sorts after other.
func (p mergePosition) after(other mergePosition) bool {
	return bytes.Compare(p.keyString, other.keyString) > 0
}

// before reports whether p sorts before other.
func (p mergePosition) before(other mergePosition) bool {
	return bytes.Compare(p.keyString, other.keyString) < 0
}

// mergedEvent is a change event of sub-stream sub, positioned by its token.
type mergedEvent struct {
	sub int
	pos mergePosition
	raw bson.Raw
	// credit is the credit of the poll that brought the event, nil in the
	// tests of mergeOrder alone.
	credit *credit.Credit
}

// mergeHeap is a container/heap of the pending events of a mergeOrder, lowest
// position first.
type mergeHeap []mergedEvent

func (h mergeHeap) Len() int           { return len(h) }
func (h mergeHeap) Less(i, j int) bool { return h[i].pos.before(h[j].pos) }
func (h mergeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)        { *h = append(*h, x.(mergedEvent)) }

func (h *mergeHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	// Clear the slot, so that the array does not keep the event alive.
	old[len(old)-1] = mergedEvent{}
	*h = old[:len(old)-1]
	return e
}
