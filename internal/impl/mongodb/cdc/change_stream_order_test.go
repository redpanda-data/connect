// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// newTestOrder orders len(opening) sub-streams, which opened at the tokens
// with these _data values.
func newTestOrder(t *testing.T, start bson.Raw, maxBatch int, opening ...string) *mergeOrder {
	t.Helper()
	tokens := make([]bson.Raw, len(opening))
	for i, data := range opening {
		tokens[i] = resumeToken(data)
	}
	o, err := newMergeOrder(start, tokens, maxBatch)
	require.NoError(t, err)
	return o
}

// mustAddEvent adds the event with this _data to sub-stream sub, not the
// last of its batch, and reports whether it was dropped.
func mustAddEvent(t *testing.T, o *mergeOrder, sub int, data string) bool {
	t.Helper()
	dropped, err := o.addEvent(sub, changeEvent(data, "coll"), nil, nil)
	require.NoError(t, err)
	return dropped
}

// mustAddLastEvent adds the event with this _data to sub-stream sub, as the
// last of a batch with the post-batch token postBatch.
func mustAddLastEvent(t *testing.T, o *mergeOrder, sub int, data, postBatch string) {
	t.Helper()
	_, err := o.addEvent(sub, changeEvent(data, "coll"), resumeToken(postBatch), nil)
	require.NoError(t, err)
}

// mustAddEmptyPoll adds the post-batch token with this _data of an empty poll
// of sub-stream sub.
func mustAddEmptyPoll(t *testing.T, o *mergeOrder, sub int, data string) {
	t.Helper()
	err := o.addEmptyPoll(sub, resumeToken(data))
	require.NoError(t, err)
}

// nextData returns the _data of the next released event, or "" if none is.
func nextData(o *mergeOrder) string {
	if _, ok := o.next(); !ok {
		return ""
	}
	return o.current().Lookup("_id", "_data").StringValue()
}

func resumeTokenData(o *mergeOrder) string {
	return o.resumeToken().Lookup("_data").StringValue()
}

func TestMergeOrderHoldsEventsUntilEveryStreamIsPastThem(t *testing.T) {
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)

	mustAddEvent(t, o, 0, "8200000014000000012B0204")
	mustAddEmptyPoll(t, o, 1, "820000000F000000010004")
	assert.Empty(t, nextData(o), "sub-stream 1 may still have an event before the event of 0")
	assert.Equal(t, "820000000F000000010004", resumeTokenData(o))

	mustAddEmptyPoll(t, o, 1, "8200000019000000010004")
	assert.Equal(t, "8200000014000000012B0204", nextData(o))
}

func TestMergeOrderReleasesEventAtTimeOfEmptyPoll(t *testing.T) {
	// After a write at T10 to orders, the idle users stream reports a
	// post-batch token at T10, which sorts before every event at T10. An empty
	// poll at T10 still shows that users has read the oplog at T10, so the
	// event must not wait for a later oplog entry, which on a quiet database
	// can take 10 s.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B0204")
	mustAddEmptyPoll(t, o, 1, "820000000A00000001")
	assert.Equal(t, "820000000A000000012B0204", nextData(o))
}

func TestMergeOrderKeepsOpeningTokenOfEmptyPoll(t *testing.T) {
	// Until a stream reads the oplog, an empty poll repeats the token it
	// opened at, at a time it has not read yet. Its events at that time may
	// still come.
	o := newTestOrder(t, nil, 10, beforeAll, "820000000A00000001")
	mustAddEvent(t, o, 0, "820000000A000000012B0204")
	mustAddEmptyPoll(t, o, 1, "820000000A00000001")
	assert.Empty(t, nextData(o))
}

func TestMergeOrderReleasesTransactionAtEmptyPollOfLastEvent(t *testing.T) {
	// An empty poll that repeats the token of the stream's last event shows
	// that the stream read the oplog to its end, so it has returned every
	// event at T10: the server sends an empty batch only at EOF, and keeps
	// the token when no later time was read. So T10#3 of the other stream
	// must not wait for a later oplog entry.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B042C01000001")
	mustAddLastEvent(t, o, 1, "820000000A000000012B042C01000003", "820000000A000000012B042C01000003")
	assert.Equal(t, "820000000A000000012B042C01000001", nextData(o))
	assert.Empty(t, nextData(o), "T10#3 came out before stream 0 read past T10#1")

	mustAddEmptyPoll(t, o, 0, "820000000A000000012B042C01000001")
	assert.Equal(t, "820000000A000000012B042C01000003", nextData(o))

	// So T10#2 of stream 0 can no longer come. If it did, it must fail the
	// read: T10#3 is already out, so it would come out of order.
	_, err := o.addEvent(0, changeEvent("820000000A000000012B042C01000002", "coll"), nil, nil)
	assert.Error(t, err)
}

func TestMergeOrderReleasesEventAtTimeOfRepeatedBatchEnd(t *testing.T) {
	// The batch of T9#0 ends with a high-water mark at T10, and the next
	// poll is empty at the same mark. That poll shows that the stream read
	// T10, so T10#0 of the other stream must not wait for a later entry.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddLastEvent(t, o, 0, "8200000009000000012B042C01000000", "820000000A000000012B0429")
	mustAddEmptyPoll(t, o, 0, "820000000A000000012B0429")
	mustAddLastEvent(t, o, 1, "820000000A000000012B042C01000000", "820000000B000000012B0429")
	assert.Equal(t, "8200000009000000012B042C01000000", nextData(o))
	assert.Equal(t, "820000000A000000012B042C01000000", nextData(o))
}

func TestMergeOrderResumeTokenAfterEmptyPollAtEventTime(t *testing.T) {
	// The post-batch token at T10 sorts before the event at T10 that the
	// input returned. Resuming from it would return that event again.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B0204")
	mustAddEmptyPoll(t, o, 1, "820000000A00000001")
	mustAddEmptyPoll(t, o, 0, "820000000A00000001")
	require.Equal(t, "820000000A000000012B0204", nextData(o))
	assert.Equal(t, "820000000A000000012B0204", resumeTokenData(o))

	mustAddEmptyPoll(t, o, 0, "820000001400000001")
	mustAddEmptyPoll(t, o, 1, "820000001400000001")
	assert.Equal(t, "820000001400000001", resumeTokenData(o))
}

func TestMergeOrderKeepsTransactionOrder(t *testing.T) {
	// One transaction: every event has the same cluster time, and the op index
	// (2B00, 2B02, 2B04) orders them. A post-batch token at that cluster time
	// sorts before all of them, so it releases none.
	o := newTestOrder(t, nil, 10, "820000000A00000001", "820000000A00000001")

	mustAddEvent(t, o, 0, "820000000A000000012B0004")
	mustAddLastEvent(t, o, 0, "820000000A000000012B0404", "820000000B000000010004")
	mustAddLastEvent(t, o, 1, "820000000A000000012B0204", "820000000B000000010004")

	assert.Equal(t, "820000000A000000012B0004", nextData(o))
	assert.Equal(t, "820000000A000000012B0204", nextData(o))
	assert.Equal(t, "820000000A000000012B0404", nextData(o))
}

func TestMergeOrderHoldsEventsUntilStreamWithoutTokenReports(t *testing.T) {
	// A stream that opened without a token may still return any event, so
	// the events of the other streams wait for its first position.
	o, err := newMergeOrder(nil, []bson.Raw{nil, resumeToken(beforeAll)}, 10)
	require.NoError(t, err)
	mustAddEvent(t, o, 1, "820000000A000000012B0204")
	assert.Empty(t, nextData(o))

	mustAddEmptyPoll(t, o, 0, "8200000014000000010004")
	assert.Equal(t, "820000000A000000012B0204", nextData(o))
}

func TestMergeOrderRejectsEventAtOrBeforeItsStreamPosition(t *testing.T) {
	// The tokens of one stream only go up. An event at or before the position
	// its stream reported would be released out of order, or lost on the next
	// resume, so it must fail the read instead.
	tests := []struct {
		name  string
		event string
	}{
		{
			name:  "before its position",
			event: "820000000A000000012B0204",
		},
		{
			name:  "at its position",
			event: "8200000014000000012B0204",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
			mustAddEvent(t, o, 0, "8200000014000000012B0204")
			_, err := o.addEvent(0, changeEvent(tc.event, "coll"), nil, nil)
			assert.Error(t, err)
		})
	}
}

func TestMergeOrderRejectsEventWithoutResumeToken(t *testing.T) {
	tests := []struct {
		name  string
		event bson.D
	}{
		{
			name:  "no _id",
			event: bson.D{{Key: "operationType", Value: "insert"}},
		},
		{
			name:  "_id is not a document",
			event: bson.D{{Key: "_id", Value: "820000000A000000012B0204"}},
		},
		{
			name:  "_id has no _data",
			event: bson.D{{Key: "_id", Value: bson.D{{Key: "x", Value: 1}}}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			o := newTestOrder(t, nil, 10, beforeAll)
			raw, err := bson.Marshal(tc.event)
			require.NoError(t, err)
			_, err = o.addEvent(0, raw, nil, nil)
			assert.Error(t, err)
		})
	}
}

func TestMergeOrderRejectsPostBatchTokenWithoutData(t *testing.T) {
	o := newTestOrder(t, nil, 10, beforeAll)
	postBatch, err := bson.Marshal(bson.D{{Key: "x", Value: 1}})
	require.NoError(t, err)
	_, err = o.addEvent(0, changeEvent("820000000A000000012B0204", "coll"), postBatch, nil)
	assert.Error(t, err)
}

func TestMergeOrderReleasesEventAtPostBatchToken(t *testing.T) {
	// The post-batch token of the last event of a batch moves its stream past
	// the event, so the events of the other stream before it are released.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddLastEvent(t, o, 0, "820000000A000000012B0204", "8200000014000000010004")
	mustAddLastEvent(t, o, 1, "820000000F000000012B0204", "8200000014000000010004")

	assert.Equal(t, "820000000A000000012B0204", nextData(o))
	assert.Equal(t, "820000000F000000012B0204", nextData(o))
	assert.Equal(t, "8200000014000000010004", resumeTokenData(o))
}

func TestMergeOrderFailsEveryCallAfterAnError(t *testing.T) {
	// After an error, the positions of the order are no longer proven, so it
	// must not take or release more events.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "8200000014000000012B0204")
	_, firstErr := o.addEvent(0, changeEvent("820000000A000000012B0204", "coll"), nil, nil)
	require.Error(t, firstErr)

	_, err := o.addEvent(1, changeEvent("820000000F000000012B0204", "coll"), resumeToken("8200000019000000010004"), nil)
	assert.ErrorIs(t, err, firstErr)
	assert.ErrorIs(t, o.addEmptyPoll(0, resumeToken("8200000019000000010004")), firstErr)
	_, ok := o.next()
	assert.False(t, ok)
}

func TestMergeOrderSkipsEventsAtOrBeforeStart(t *testing.T) {
	// A stream that starts at the start token's cluster time delivers the
	// start event and its transaction peers again: the start is inclusive.
	o := newTestOrder(t, resumeToken("8200000014000000012B0204"), 10, "820000000A00000001")

	assert.True(t, mustAddEvent(t, o, 0, "820000000A000000012B0204"))
	assert.True(t, mustAddEvent(t, o, 0, "8200000014000000012B0204"))
	mustAddLastEvent(t, o, 0, "820000001E000000012B0204", "8200000028000000010004")

	assert.Equal(t, "820000001E000000012B0204", nextData(o))
	assert.Empty(t, nextData(o))
}

func TestMergeOrderResumeTokenNeverPrecedesStart(t *testing.T) {
	o := newTestOrder(t, resumeToken("8200000014000000012B0204"), 10, "820000000A00000001")

	assert.Equal(t, "8200000014000000012B0204", resumeTokenData(o))
}

func TestMergeOrderResumeTokenWithoutStartIsEarliestOpening(t *testing.T) {
	// Without a start, each stream opens at its own time, so a transaction
	// between two opening times can reach only the streams that opened
	// first. A restart from the earliest opening token returns all of it.
	o := newTestOrder(t, nil, 10, "8200000014000000012B0429", "820000000A000000012B0429")

	assert.Equal(t, "820000000A000000012B0429", resumeTokenData(o))
}

// newTestOrderWithBatchOfTwo returns an order with one batch of two released
// events of sub-stream 0, at T10 and T20. Sub-stream 1 polled empty at T30,
// and sub-stream 0 has not polled past T20.
func newTestOrderWithBatchOfTwo(t *testing.T) *mergeOrder {
	t.Helper()
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B0204")
	mustAddEvent(t, o, 0, "8200000014000000012B0204")
	mustAddEmptyPoll(t, o, 1, "820000001E000000010004")
	return o
}

// TestMergeOrderResumeTokenInsideBatchIsReturnedEvent checks that, while
// released events remain, ResumeToken is the token of the event just
// returned, as the driver's is inside a batch. Low is already past the next
// event, so a restart from low would lose it.
func TestMergeOrderResumeTokenInsideBatchIsReturnedEvent(t *testing.T) {
	o := newTestOrderWithBatchOfTwo(t)

	require.Equal(t, "820000000A000000012B0204", nextData(o))
	require.Equal(t, 1, o.remaining())
	assert.Equal(t, "820000000A000000012B0204", resumeTokenData(o))
}

// TestMergeOrderResumeTokenAfterBatchIsLowestPosition checks that, once every
// released event is returned, ResumeToken is the lowest position of the
// sub-streams, and moves with it.
func TestMergeOrderResumeTokenAfterBatchIsLowestPosition(t *testing.T) {
	o := newTestOrderWithBatchOfTwo(t)
	require.NotEmpty(t, nextData(o))
	require.Equal(t, "8200000014000000012B0204", nextData(o))
	require.Equal(t, 0, o.remaining())

	// The lowest position is the last event of sub-stream 0.
	assert.Equal(t, "8200000014000000012B0204", resumeTokenData(o))

	// Sub-stream 0 polls empty at T30, so both are at T30.
	mustAddEmptyPoll(t, o, 0, "820000001E000000010004")
	assert.Equal(t, "820000001E000000010004", resumeTokenData(o))
}

func TestMergeOrderEndsBatchesAtMaxBatch(t *testing.T) {
	// Several sub-streams can release up to maxBatch events each in one
	// step. The input sends one message batch per batch of the stream, so a
	// batch must not grow with the number of sub-streams.
	o := newTestOrder(t, nil, 2, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B0204")
	mustAddEvent(t, o, 0, "8200000014000000012B0204")
	mustAddLastEvent(t, o, 0, "820000001E000000012B0204", "8200000064000000010004")
	mustAddEvent(t, o, 1, "8200000028000000012B0204")
	mustAddLastEvent(t, o, 1, "8200000032000000012B0204", "8200000064000000010004")

	var remaining []int
	var tokens []string
	for nextData(o) != "" {
		remaining = append(remaining, o.remaining())
		tokens = append(tokens, resumeTokenData(o))
	}
	assert.Equal(t, []int{1, 0, 1, 0, 0}, remaining)
	// At a batch end with released events left, the position is the event
	// just read, not low, which is past the events not returned yet.
	assert.Equal(t, []string{
		"820000000A000000012B0204",
		"8200000014000000012B0204",
		"820000001E000000012B0204",
		"8200000028000000012B0204",
		"8200000064000000010004",
	}, tokens)
}

func TestMergePositionOrder(t *testing.T) {
	tests := []struct {
		name string
		a    bson.Raw
		b    bson.Raw
		want int
	}{
		{
			name: "later cluster time",
			a:    resumeToken("8200000014000000012B0204"),
			b:    resumeToken("820000000A000000012B0204"),
			want: 1,
		},
		{
			name: "earlier op index in one transaction",
			a:    resumeToken("820000000A000000012B0204"),
			b:    resumeToken("820000000A000000012B0404"),
			want: -1,
		},
		{
			name: "post-batch token before events at its cluster time",
			a:    resumeToken("820000000A00000001"),
			b:    resumeToken("820000000A000000012B0004"),
			want: -1,
		},
		{
			name: "hex case does not matter",
			a:    resumeToken("820000000A000000012B0204"),
			b:    resumeToken("820000000a000000012b0204"),
			want: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, err := newMergePosition(tc.a)
			require.NoError(t, err)
			b, err := newMergePosition(tc.b)
			require.NoError(t, err)
			got := 0
			switch {
			case a.after(b):
				got = 1
			case b.after(a):
				got = -1
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestMergeOrderPositionDoesNotKeepEventAlive(t *testing.T) {
	// The position of a stream outlives its last event, which can be
	// megabytes with document images, so the position must not point into
	// the event. The test clears the event, which a caller must not do, to
	// see if the position still has its token.
	o := newTestOrder(t, nil, 10, beforeAll)
	raw := changeEvent("820000000A000000012B0204", "coll")
	_, err := o.addEvent(0, raw, nil, nil)
	require.NoError(t, err)
	_, ok := o.next()
	require.True(t, ok)

	clear(raw)
	assert.Equal(t, "820000000A000000012B0204", resumeTokenData(o))
}

func TestMergeOrderIdlePositionInTransaction(t *testing.T) {
	// A transaction at T writes foo 1, bar 2 and foo 3. Once bar returned 2
	// but did not poll again, the merge releases 1 and 2 and holds 3. An idle
	// position at T would tell the incremental snapshot that every change at
	// T was emitted, while foo 3 is still to come.
	o := newTestOrder(t, nil, 10, beforeAll, beforeAll)
	mustAddEvent(t, o, 0, "820000000A000000012B042C01000000")
	mustAddEvent(t, o, 1, "820000000A000000012B042C01000001")
	mustAddEvent(t, o, 0, "820000000A000000012B042C01000002")
	require.Equal(t, "820000000A000000012B042C01000000", nextData(o))
	require.Equal(t, "820000000A000000012B042C01000001", nextData(o))
	require.Empty(t, nextData(o))

	pos, err := o.idlePosition()
	require.NoError(t, err)
	assert.Equal(t, bson.Timestamp{T: 10, I: 0}, pos)
}

func TestMergeOrderIdlePositionAtStart(t *testing.T) {
	// Before the merge returns an event, it is at the start, which is the
	// token of an event. The other events of its transaction can still come.
	o := newTestOrder(t, resumeToken("820000000A000000012B042C01000000"), 10, beforeAll, beforeAll)

	pos, err := o.idlePosition()
	require.NoError(t, err)
	assert.Equal(t, bson.Timestamp{T: 10, I: 0}, pos)
}
