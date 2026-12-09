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
	"cmp"
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// FuzzMergeOrder checks that mergeOrder returns the same events, in the same
// order, as one database-level change stream does.
//
// Each run plays a random fuzzScenario:
//
//  1. The test writes to an in-memory oplog: single writes, transactions
//     across collections, and writes that no stream watches.
//  2. One fuzzStream per collection reads the oplog, as a collection-level
//     change stream does, and feeds mergeOrder.
//  3. The test reads the merge, and records each ResumeToken.
//
// At the end, the merge must have returned every watched event after the
// start once, in oplog order. A restart from each ResumeToken must neither
// lose nor repeat an event, and a merge restarted from some of them must
// return the rest of the events.
//
// Before the end, every stream reads to the end of the oplog and polls empty
// once, with no later write. The merge may then hold an event only while a
// stream is still at its opening token at the time of that event.
//
// Positions print as T3#1, event 1 of the oplog entry at cluster time 3, and
// T3hwm, a high-water mark at time 3. For example, with 2 watched collections,
// the history [[0 1] [2]] is two entries: T1#0 to c0 and T1#1 to c1 in one
// transaction, then T2#0 to c2, which no stream watches.
//
// fuzzStream.getMore is a model of the server, not a fact the test proves.
// The test is only as good as that model.
//
// The test computes what it expects from fuzzPos, not from the token bytes
// that mergeOrder compares. A run fails on token bytes that sort another way
// only if its scenario hits such a pair, so TestFuzzPosDataSortsLikeCompare
// checks every pair at small times.
//
// A step can drop a watched collection. The stream of that collection then
// returns the drop and an invalidate, and the real collectionChangeStream
// reopens it, so the checks also cover the drop, the empty poll after the
// invalidate, and a restart near the drop. Later writes create the
// collection again.
//
// The test does not check renames, a drop of the database, or token versions
// other than version 2.
//
// CI runs only the seeds. To fuzz:
//
//	go test ./internal/impl/mongodb/cdc/ -run '^$' -fuzz FuzzMergeOrder -fuzztime 5m
func FuzzMergeOrder(f *testing.F) {
	addFuzzMergeSeeds(f)
	f.Fuzz(func(t *testing.T, input []byte) {
		sc := decodeFuzzScenario(input, true)
		r := newOrderFuzzRun(t, sc)
		for _, s := range sc.steps {
			r.step(s)
		}
		r.settle()
		r.checkHeld()
		r.catchUp()
		r.check()
		r.checkRestarts()
	})
}

// addFuzzMergeSeeds adds the seeds of FuzzMergeOrder and
// FuzzMergedChangeStream.
func addFuzzMergeSeeds(f *testing.F) {
	f.Add([]byte{2, 1, 0, 3, 0, 1, 2, 0, 1, 1, 2, 2, 0, 3, 1, 0, 2})
	f.Add([]byte{1, 0, 2, 4, 1, 1, 1, 1, 3, 3, 3, 0, 0, 0, 2, 2, 2, 1})
	f.Add([]byte{3, 2, 1, 2, 3, 3, 1, 0, 2, 1, 3, 0, 2, 3, 1, 1, 0, 2, 3})
	// A restart returns the start event again if the start check keeps it
	// (dropped = o.start.after(pos)). This seed catches that.
	f.Add([]byte("\x02\x01970000100200010"))
	// ResumeToken falls before the last returned event, so a restart repeats
	// it, if resumeToken compares low by its sort key and not by its token.
	// This seed catches that.
	f.Add([]byte("200002010120000110102110200"))
	// Two streams, a batch of one event, three writes to c0, then three
	// polls of c0 that return up to four events. The poll of c0 waits for a
	// credit until the merge releases its first event.
	f.Add([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 3, 1, 0, 3, 1, 0, 3})
	// One stream, a batch of one event, and two empty polls before a read.
	// The second poll waits for the credit of the first, which TryNext
	// returns without an event. FuzzMergedChangeStream fails here if the
	// merge keeps that credit.
	f.Add([]byte("02001001"))
	// Two streams and a transaction T1 to c0 and c1, then nothing. Once
	// both streams poll empty, T1#1 must come out. It waits for a later
	// write if an empty poll that repeats the last event token of c0 keeps
	// c0 at T1#0.
	f.Add([]byte{1, 0, 0, 0, 0, 1, 0, 1})
	// One stream, a write of 4 events to c0, then a drop of c0 and nothing
	// after. The last ResumeToken is the position of the reopened stream. It
	// is the invalidate token, which the server does not resume after, if
	// collectionChangeStream does not report the drop in its place.
	// FuzzMergedChangeStream has no drops and reads the last byte as a poll.
	f.Add(append([]byte("0000070000"), fuzzDropChoice+1))
	// Two streams. A write to c0 and c1, a drop of c0, a write to c0 that
	// creates it again, and a read after each poll. If the stream of c0
	// reopens after the drop event, not after the invalidate, it reads the
	// invalidate again at each poll and never reaches the new write.
	f.Add([]byte{1, 1, 0, 0, 0, 1, 0, 1, 1, 0, 3, 2, 2, fuzzDropChoice, 0, 1, 0, 3, 2, 2, 0, 0, 0, 1, 0, 3, 1, 1, 3, 2, 2})
}

// fuzzScenario is one history that FuzzMergeOrder plays: what is written to
// the oplog, where the merge starts, and in what order the streams poll and
// the merge is read. decodeFuzzScenario reads it from the fuzz input.
type fuzzScenario struct {
	// colls is the number of watched collections, c0 to c(colls-1). Writes to
	// collection colls go to the oplog, but no stream returns them. With
	// colls 2, the streams watch c0 and c1, and c2 is unwatched.
	colls int
	// maxBatch is the most events in one batch of the merge.
	maxBatch int
	// history is the oplog before the start: entry i holds one event per
	// element, written to that collection.
	history [][]int
	// start is the position the merge resumes after, nil on a first start.
	start *fuzzPos
	steps []fuzzStep
}

// fuzzStep is one step of a fuzzScenario.
type fuzzStep struct {
	kind fuzzStepKind
	// write is the collection of each event of a write: one element for a
	// single write, more for a transaction.
	write []int
	// stream is the stream to poll, and batch the most events its getMore
	// returns.
	stream, batch int
	// consume is the most events to read from the merge.
	consume int
	// drop is the watched collection that a fuzzDrop drops.
	drop int
}

type fuzzStepKind int

const (
	// fuzzWrite appends one entry to the oplog.
	fuzzWrite fuzzStepKind = iota
	// fuzzPoll runs one getMore on one stream, and feeds the merge.
	fuzzPoll
	// fuzzConsume reads events from the merge, as the input does.
	fuzzConsume
	// fuzzDrop appends the drop of one watched collection to the oplog.
	fuzzDrop
)

// fuzzDropChoice is the first byte value of a step that chooses fuzzDrop.
// Lower values choose the other steps, modulo 3, so that the seeds keep their
// meaning.
const fuzzDropChoice = 0xF0

// decodeFuzzScenario reads a scenario from the fuzz input. Each byte is one
// choice, taken modulo the number of options, so that every input is a valid
// scenario. The order is: the number of collections, maxBatch, the history,
// the start, then the steps. Once the input is used up, every choice is 0.
//
// With drops, a step byte of fuzzDropChoice or more chooses a fuzzDrop.
// FuzzMergedChangeStream decodes without drops: its fake streams have no
// invalidate, and its inputs keep the scenarios they had.
//
// The seeds of FuzzMergeOrder depend on this order. If you change it, check
// that each seed still catches its bug.
func decodeFuzzScenario(input []byte, drops bool) fuzzScenario {
	in := fuzzBytes(input)
	sc := fuzzScenario{colls: 1 + in.next(4), maxBatch: 1 + in.next(5)}
	for range in.next(6) {
		sc.history = append(sc.history, sc.decodeWrite(&in))
	}

	// The start: none, an event of a watched collection in the history, or a
	// high-water mark at a time of the history, as an empty poll stores.
	var watched []fuzzPos
	for i, entry := range sc.history {
		for op, c := range entry {
			if c < sc.colls {
				watched = append(watched, fuzzPos{ts: uint32(i + 1), op: op})
			}
		}
	}
	switch k := in.next(3); {
	case k == 1 && len(watched) > 0:
		p := watched[in.next(len(watched))]
		sc.start = &p
	case k == 2 && len(sc.history) > 0:
		sc.start = &fuzzPos{ts: uint32(1 + in.next(len(sc.history))), hwm: true}
	}

	for len(in) > 0 {
		if drops && in[0] >= fuzzDropChoice {
			in = in[1:]
			sc.steps = append(sc.steps, fuzzStep{kind: fuzzDrop, drop: in.next(sc.colls)})
			continue
		}
		switch in.next(3) {
		case 0:
			sc.steps = append(sc.steps, fuzzStep{kind: fuzzWrite, write: sc.decodeWrite(&in)})
		case 1:
			stream := in.next(sc.colls)
			sc.steps = append(sc.steps, fuzzStep{kind: fuzzPoll, stream: stream, batch: 1 + in.next(4)})
		case 2:
			sc.steps = append(sc.steps, fuzzStep{kind: fuzzConsume, consume: 1 + in.next(sc.maxBatch+1)})
		}
	}
	return sc
}

// decodeWrite reads one write: up to 4 events, each to any collection.
func (sc fuzzScenario) decodeWrite(in *fuzzBytes) []int {
	colls := make([]int, 1+in.next(4))
	for i := range colls {
		colls[i] = in.next(sc.colls + 1)
	}
	return colls
}

// fuzzBytes hands out the fuzz input one choice at a time, then zeros.
type fuzzBytes []byte

func (b *fuzzBytes) next(n int) int {
	if len(*b) == 0 {
		return 0
	}
	v := int((*b)[0]) % n
	*b = (*b)[1:]
	return v
}

// fuzzRun is the model a merge fuzz test plays a fuzzScenario against: the
// oplog, the streams that read it, and what the merge returned. The merge
// itself is in the run of each test: orderFuzzRun for mergeOrder, and
// mergedFuzzRun for mergedChangeStream.
type fuzzRun struct {
	t       *testing.T
	sc      fuzzScenario
	oplog   fuzzOplog
	streams []*fuzzStream
	// opening is the token each stream opened at.
	opening []fuzzPos
	// out is the events the merge returned, in order.
	out []fuzzPos
	// tokens maps each token _data the run gave the merge to its position, so
	// that the run can read back what the merge returns.
	tokens map[string]fuzzPos
	// resumes is each ResumeToken the run read. The test checks them at the
	// end, once it knows every event that a restart must return.
	resumes []fuzzResume
}

// fuzzResume is a ResumeToken, read after the merge returned some events.
type fuzzResume struct {
	pos fuzzPos
	// raw is the token as the merge returned it.
	raw bson.Raw
	// returned is the number of events the merge returned before the token
	// was read.
	returned int
}

// newFuzzRun writes the history and opens the streams.
func newFuzzRun(t *testing.T, sc fuzzScenario) *fuzzRun {
	t.Logf("watched c0..c%d, unwatched c%d, maxBatch %d, history %v, start %v",
		sc.colls-1, sc.colls, sc.maxBatch, sc.history, sc.start)
	r := &fuzzRun{t: t, sc: sc, tokens: map[string]fuzzPos{}}
	for _, entry := range sc.history {
		r.oplog.write(entry)
	}
	r.openStreams()
	return r
}

// openStreams opens one stream per watched collection, at the start.
func (r *fuzzRun) openStreams() {
	for i := range r.sc.colls {
		s := openFuzzStream(i, &r.oplog, r.sc.start)
		r.streams = append(r.streams, s)
		r.opening = append(r.opening, s.token)
	}
}

// startToken is the token the merge resumes after, nil on a first start.
func (r *fuzzRun) startToken() bson.Raw {
	if r.sc.start == nil {
		return nil
	}
	return r.token(*r.sc.start)
}

// openingTokens is the token each stream opened at.
func (r *fuzzRun) openingTokens() []bson.Raw {
	opening := make([]bson.Raw, len(r.streams))
	for i, s := range r.streams {
		opening[i] = r.token(s.token)
	}
	return opening
}

// returned records an event the merge returned.
func (r *fuzzRun) returned(event bson.Raw) {
	r.out = append(r.out, r.position(event.Lookup("_id").Document()))
}

// readResumeToken records a ResumeToken of the merge.
func (r *fuzzRun) readResumeToken(token bson.Raw) {
	r.resumes = append(r.resumes, fuzzResume{
		pos:      r.position(token),
		raw:      slices.Clone(token),
		returned: len(r.out),
	})
}

// check checks that the merge returned every watched event after the start
// once, in oplog order, and that a restart from each ResumeToken neither
// loses nor repeats an event.
func (r *fuzzRun) check() {
	want := r.watchedEventsAfterStart()
	if !slices.Equal(r.out, want) {
		r.t.Fatalf("merged %v\nwant   %v", r.out, want)
	}
	r.checkResumeTokens(want)
}

// orderFuzzRun plays a fuzzScenario against a mergeOrder, which it calls
// directly, in place of the goroutines of mergedChangeStream.
//
// Each stream goes through a collectionChangeStream, as in production, so
// that a drop runs the real reopen after the invalidate.
type orderFuzzRun struct {
	*fuzzRun
	merge *mergeOrder
	// subs[i] reads streams[i]. After an invalidate, it reopens and replaces
	// streams[i].
	subs []*collectionChangeStream
	// getMoreSize is the most events of the next getMore of a sub-stream.
	// poll sets it before each read. It is on the run, not on a cursor,
	// because a reopen replaces the cursor in the middle of a poll.
	getMoreSize int
}

func newOrderFuzzRun(t *testing.T, sc fuzzScenario) *orderFuzzRun {
	r := &orderFuzzRun{fuzzRun: newFuzzRun(t, sc)}
	r.openSubs()
	var err error
	if r.merge, err = newMergeOrder(r.startToken(), r.openingTokens(), sc.maxBatch); err != nil {
		t.Fatal(err)
	}
	return r
}

// openSubs wraps each stream in a collectionChangeStream.
func (r *orderFuzzRun) openSubs() {
	for i, s := range r.streams {
		r.subs = append(r.subs, &collectionChangeStream{
			changeStream: newFuzzCursor(r, s),
			name:         fmt.Sprintf("c%d", i),
			watch: func(_ context.Context, start *options.ChangeStreamOptionsBuilder) (changeStream, error) {
				return r.reopen(i, start), nil
			},
		})
	}
}

// reopen opens stream i again after the startAfter token of start, as
// collectionChangeStream does after an invalidate, and replaces streams[i].
func (r *orderFuzzRun) reopen(i int, start *options.ChangeStreamOptionsBuilder) changeStream {
	var opts options.ChangeStreamOptions
	for _, set := range start.Opts {
		require.NoError(r.t, set(&opts))
	}
	after, ok := opts.StartAfter.(bson.Raw)
	if !ok {
		r.t.Fatalf("c%d reopened without startAfter", i)
	}
	reopened := reopenFuzzStream(i, &r.oplog, r.position(after))
	r.t.Logf("reopen %d after %v", i, reopened.token)
	r.streams[i] = reopened
	return newFuzzCursor(r, reopened)
}

func (r *orderFuzzRun) step(s fuzzStep) {
	switch s.kind {
	case fuzzWrite:
		r.t.Logf("write %v", s.write)
		r.oplog.write(s.write)
	case fuzzPoll:
		r.poll(s.stream, s.batch)
	case fuzzConsume:
		r.t.Logf("consume %d", s.consume)
		r.consume(s.consume)
	case fuzzDrop:
		r.t.Logf("drop c%d", s.drop)
		r.oplog.drop(s.drop)
	default:
		r.t.Fatalf("unknown step %v", s.kind)
	}
}

// poll runs a getMore on a stream and feeds the result to the merge, as
// subFeed.read does. The merge learns from each call how far the stream is:
//
//   - addEvent for each event, with the post-batch token for the last one of
//     its batch: it can be past the event, when the stream read further and
//     found nothing more for its collection.
//   - addEmptyPoll when TryNext returns false: after an empty batch, or after
//     an invalidate, when collectionChangeStream reopened the stream.
func (r *orderFuzzRun) poll(stream, batch int) {
	sub := r.subs[stream]
	r.getMoreSize = batch
	for sub.TryNext(r.t.Context()) {
		var batchEnd bson.Raw
		if sub.RemainingBatchLength() == 0 {
			batchEnd = slices.Clone(sub.ResumeToken())
		}
		r.t.Logf("poll %d: %v, post-batch %v", stream, r.position(sub.Current().Lookup("_id").Document()), batchEnd)
		if _, err := r.merge.addEvent(stream, slices.Clone(sub.Current()), batchEnd, nil); err != nil {
			r.t.Fatal(err)
		}
		if batchEnd != nil {
			return
		}
	}
	require.NoError(r.t, sub.Err())
	token := sub.ResumeToken()
	r.t.Logf("poll %d: empty at %v", stream, r.position(token))
	if err := r.merge.addEmptyPoll(stream, token); err != nil {
		r.t.Fatal(err)
	}
}

// fuzzCursor is the driver cursor of a fuzzStream: TryNext runs a getMore of
// run.getMoreSize events when the batch is used up, and ResumeToken is the token of
// the current event, or the post-batch token at the end of the batch.
type fuzzCursor struct {
	run    *orderFuzzRun
	stream *fuzzStream
	batch  []fuzzEvent
	// current is the event TryNext returned, and postBatch the post-batch
	// token of the last getMore. Before the first getMore, postBatch is the
	// token the stream opened at, which the driver then reports.
	current   fuzzEvent
	postBatch fuzzPos
}

func newFuzzCursor(run *orderFuzzRun, stream *fuzzStream) *fuzzCursor {
	return &fuzzCursor{run: run, stream: stream, postBatch: stream.token}
}

func (c *fuzzCursor) TryNext(context.Context) bool {
	if len(c.batch) == 0 {
		c.batch, c.postBatch = c.stream.getMore(&c.run.oplog, c.run.getMoreSize)
		if len(c.batch) == 0 {
			return false
		}
	}
	c.current, c.batch = c.batch[0], c.batch[1:]
	return true
}

func (c *fuzzCursor) Current() bson.Raw {
	data := c.run.data(c.current.fuzzPos)
	switch {
	case c.current.invalidate:
		return operationEvent(data, "invalidate")
	case c.current.drop:
		return operationEvent(data, "drop")
	}
	return changeEvent(data, "coll")
}

func (c *fuzzCursor) ResumeToken() bson.Raw {
	if len(c.batch) > 0 {
		return c.run.token(c.current.fuzzPos)
	}
	return c.run.token(c.postBatch)
}

func (c *fuzzCursor) RemainingBatchLength() int { return len(c.batch) }
func (*fuzzCursor) Err() error                  { return nil }
func (*fuzzCursor) Closed() bool                { return false }
func (*fuzzCursor) Close(context.Context) error { return nil }

// consume reads up to n events from the merge, and the ResumeToken after each
// one. It also reads the token once the batch is empty, because the merge can
// then return a later position than the last event.
func (r *orderFuzzRun) consume(n int) {
	for range n {
		if _, ok := r.merge.next(); !ok {
			break
		}
		r.returned(r.merge.current())
		r.readResumeToken(r.merge.resumeToken())
	}
	if r.merge.remaining() == 0 {
		r.readResumeToken(r.merge.resumeToken())
	}
}

// settle lets every stream read to the end of the oplog and poll empty once,
// as the streams of a quiet database do, and then reads the merge to the end.
func (r *orderFuzzRun) settle() {
	// Each poll returns an event, an invalidate, or the end of the oplog, so
	// a stream that takes more polls than that does not move.
	maxPolls := 2
	for _, entry := range r.oplog.entries {
		maxPolls += 2 * len(entry)
	}
	// A drop replaces a stream, so read r.streams[i] at each poll.
	for i := range r.streams {
		for polls := 0; !r.streams[i].caughtUp(&r.oplog); polls++ {
			if polls > maxPolls {
				r.t.Fatalf("stream %d does not read to the end of the oplog", i)
			}
			r.poll(i, 1)
		}
		r.poll(i, 1)
	}
	r.drain()
}

// checkHeld checks the events that the merge still holds after settle. Every
// stream has polled empty at the end of the oplog, so the merge may hold an
// event only while a stream is still at its opening token at the time of
// that event: a later write can still get that time.
func (r *orderFuzzRun) checkHeld() {
	want := r.watchedEventsAfterStart()
	if len(r.out) > len(want) || !slices.Equal(r.out, want[:len(r.out)]) {
		r.t.Fatalf("merged %v\nwant   %v", r.out, want)
	}
	for _, e := range want[len(r.out):] {
		if !r.atOpening(e.ts) {
			r.t.Fatalf("the merge holds %v after every stream polled empty, and no stream is at its opening token at T%d", e, e.ts)
		}
	}
}

// atOpening reports whether a stream is still at its opening token, at
// cluster time ts.
func (r *fuzzRun) atOpening(ts uint32) bool {
	for i, s := range r.streams {
		if s.token == r.opening[i] && s.token.ts == ts {
			return true
		}
	}
	return false
}

// catchUp lets the merge return every event it holds. The merge can hold an
// event at the opening time of a stream, which a later write can still get,
// so the random steps alone can end with events still held.
//
// It writes to the unwatched collection, as the server's periodic no-op
// writes do. Then every stream reads to the end of the oplog and polls empty,
// and the merge is read to the end.
func (r *orderFuzzRun) catchUp() {
	r.oplog.write([]int{r.sc.colls})
	r.settle()
}

// drain reads the merge until it returns no more events.
func (r *orderFuzzRun) drain() {
	for {
		n := len(r.out)
		r.consume(1)
		if len(r.out) == n && r.merge.remaining() == 0 {
			return
		}
	}
}

// watchedEventsAfterStart is what a database-level stream returns: every
// event of a watched collection after the start, in oplog order. With no
// start, the streams open after the history, so it is every watched event
// written after the history.
func (r *fuzzRun) watchedEventsAfterStart() []fuzzPos {
	var want []fuzzPos
	for i, entry := range r.oplog.entries {
		if r.sc.start == nil && i < len(r.sc.history) {
			continue
		}
		for _, e := range entry {
			if e.coll < r.sc.colls && (r.sc.start == nil || e.compare(*r.sc.start) > 0) {
				want = append(want, e.fuzzPos)
			}
		}
	}
	return want
}

// checkResumeTokens checks that a restart from each ResumeToken returns the
// rest of want. A restart returns the events after the token. So the token
// must be at or after the last returned event, or that event comes again,
// and before the next one, or that event is lost.
func (r *fuzzRun) checkResumeTokens(want []fuzzPos) {
	for _, c := range r.resumes {
		if c.pos.invalidate {
			r.t.Fatalf("ResumeToken %v after %d events is an invalidate token, and the server does not resume after one", c.pos, c.returned)
		}
		if c.returned > 0 && c.pos.compare(want[c.returned-1]) < 0 {
			r.t.Fatalf("ResumeToken %v after %d events is before the last returned event %v", c.pos, c.returned, want[c.returned-1])
		}
		if c.returned < len(want) && c.pos.compare(want[c.returned]) >= 0 {
			r.t.Fatalf("ResumeToken %v after %d events is not before the next event %v", c.pos, c.returned, want[c.returned])
		}
	}
}

// checkRestarts restarts a merge from up to 4 of the ResumeTokens the merge
// returned, as the input does from its checkpoint, on the same oplog. Each
// restart must return the events after the token, once, in oplog order, and
// its own ResumeTokens must pass checkResumeTokens.
func (r *orderFuzzRun) checkRestarts() {
	want := r.watchedEventsAfterStart()
	step := max(1, len(r.resumes)/4)
	for i := 0; i < len(r.resumes); i += step {
		c := r.resumes[i]
		restart := r.restart(c)
		if got := restart.out; !slices.Equal(got, want[c.returned:]) {
			r.t.Fatalf("restart from ResumeToken %v after %d events merged %v\nwant   %v", c.pos, c.returned, got, want[c.returned:])
		}
		restart.checkResumeTokens(want[c.returned:])
	}
}

// restart plays a merge that starts at ResumeToken c on a copy of the oplog,
// and reads it to the end.
func (r *orderFuzzRun) restart(c fuzzResume) *orderFuzzRun {
	sc := r.sc
	sc.start = &c.pos
	restart := &orderFuzzRun{fuzzRun: &fuzzRun{
		t:      r.t,
		sc:     sc,
		oplog:  fuzzOplog{entries: slices.Clone(r.oplog.entries)},
		tokens: r.tokens,
	}}
	restart.openStreams()
	restart.openSubs()
	var err error
	if restart.merge, err = newMergeOrder(c.raw, restart.openingTokens(), sc.maxBatch); err != nil {
		r.t.Fatal(err)
	}
	restart.catchUp()
	return restart
}

// data returns the token _data of p, and records it for parse.
func (r *fuzzRun) data(p fuzzPos) string {
	d := p.data()
	r.tokens[d] = p
	return d
}

func (r *fuzzRun) token(p fuzzPos) bson.Raw { return resumeToken(r.data(p)) }

// position returns the position of a token the run gave the merge.
func (r *fuzzRun) position(token bson.Raw) fuzzPos {
	return r.parse(token.Lookup("_data").StringValue())
}

// parse returns the position of a token _data the run gave the merge.
func (r *fuzzRun) parse(data string) fuzzPos {
	p, ok := r.tokens[data]
	if !ok {
		r.t.Fatalf("the merge returned token _data %q, which the run never gave it", data)
	}
	return p
}

// fuzzPos is a position in the fuzz oplog. It prints as T3#1 for event 1 of
// the entry at cluster time 3.
//
// A high-water mark (T3hwm) is the token a stream gives when it read the
// oplog up to time 3 and has no event to return. It sorts before every event
// at its time, as on the server.
type fuzzPos struct {
	ts uint32
	// hwm is true for a high-water mark.
	hwm bool
	// op is the index of the event in its oplog entry, 0 for a high-water
	// mark.
	op int
	// invalidate is true for the invalidate after the drop at op - 1. Like on
	// the server, it sorts after the drop and before the next oplog entry.
	invalidate bool
}

// data is the token _data of p, in the layout of a real version 2 token: 82
// and the cluster time, the version, then the token type (event 2C0100,
// high-water mark 29) and, for an event, its index in the oplog entry. For
// example:
//
//	T3#1   82 00000003 000000012B04 2C0100 0001
//	T3hwm  82 00000003 000000012B04 29
func (p fuzzPos) data() string {
	if p.invalidate {
		return fmt.Sprintf("82%08X000000012B042C0100%04X01", p.ts, p.op)
	}
	if p.hwm {
		return fmt.Sprintf("82%08X000000012B0429", p.ts)
	}
	return fmt.Sprintf("82%08X000000012B042C0100%04X", p.ts, p.op)
}

// compare orders positions as a database-level stream does: by cluster time,
// then the high-water mark before the events, then by op index.
func (p fuzzPos) compare(q fuzzPos) int {
	if c := cmp.Compare(p.ts, q.ts); c != 0 {
		return c
	}
	if p.hwm != q.hwm {
		if p.hwm {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(p.op, q.op); c != 0 {
		return c
	}
	if p.invalidate != q.invalidate {
		if p.invalidate {
			return 1
		}
		return -1
	}
	return 0
}

// TestFuzzPosDataSortsLikeCompare checks that the token bytes, which
// mergeOrder compares, sort as the model does. FuzzMergeOrder computes what
// it expects from the model, and a run sees a pair that sorts another way only
// if its scenario hits that pair.
func TestFuzzPosDataSortsLikeCompare(t *testing.T) {
	var all []fuzzPos
	for ts := uint32(1); ts <= 16; ts++ {
		all = append(all, fuzzPos{ts: ts, hwm: true})
		for op := range 4 {
			all = append(all, fuzzPos{ts: ts, op: op})
		}
		all = append(all, fuzzPos{ts: ts, op: 1, invalidate: true})
	}
	for _, p := range all {
		for _, q := range all {
			pk, err := resumeTokenKeyString(resumeToken(p.data()))
			require.NoError(t, err)
			qk, err := resumeTokenKeyString(resumeToken(q.data()))
			require.NoError(t, err)
			assert.Equal(t, p.compare(q), bytes.Compare(pk, qk), "%v vs %v", p, q)
		}
	}
}

func (p fuzzPos) String() string {
	if p.invalidate {
		return fmt.Sprintf("T%dinv", p.ts)
	}
	if p.hwm {
		return fmt.Sprintf("T%dhwm", p.ts)
	}
	return fmt.Sprintf("T%d#%d", p.ts, p.op)
}

// fuzzEvent is an event of collection coll.
type fuzzEvent struct {
	fuzzPos
	coll int
	// drop is true for the drop of coll.
	drop bool
}

func (e fuzzEvent) String() string {
	if e.drop {
		return fmt.Sprintf("%v@c%d drop", e.fuzzPos, e.coll)
	}
	return fmt.Sprintf("%v@c%d", e.fuzzPos, e.coll)
}

// fuzzOplog is the oplog the fuzzed streams read. Entry i is at cluster time
// i+1, and holds the events of one write or one transaction.
type fuzzOplog struct {
	entries [][]fuzzEvent
}

// write appends an entry with one event per element of colls, written to
// that collection.
func (l *fuzzOplog) write(colls []int) {
	ts := uint32(len(l.entries) + 1)
	entry := make([]fuzzEvent, len(colls))
	for i, c := range colls {
		entry[i] = fuzzEvent{ts: ts, op: i, coll: c}
	}
	l.entries = append(l.entries, entry)
}

// drop appends an entry with the drop of coll. A drop does not run in a
// transaction, so it is the only event of its entry.
func (l *fuzzOplog) drop(coll int) {
	ts := uint32(len(l.entries) + 1)
	l.entries = append(l.entries, []fuzzEvent{{ts: ts, coll: coll, drop: true}})
}

// fuzzStream reads the events of one collection from the oplog, as a
// collection-level change stream does. A getMore returns up to batch events,
// and a post-batch token: the position from which the stream can resume.
// That token is the last event's. If the stream read past its last event, it
// is a high-water mark at the last entry it read.
//
// This is a model of the server, which FuzzMergeOrder takes as true:
// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/pipeline/plan_executor_pipeline.cpp#L185-L196
// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/exec/collection_scan.cpp#L302-L304
type fuzzStream struct {
	coll int
	// read is the number of oplog entries the stream read, and pending the
	// events of the entry it read last that it did not return yet.
	read    int
	pending []fuzzEvent
	// token is the post-batch token.
	token fuzzPos
	// closed is set once the stream returned an invalidate: the server
	// closes the cursor after it.
	closed bool
}

// openFuzzStream opens a stream on coll as the merged stream does: at the
// cluster time of the start, inclusive. So the stream returns the events at
// that time again, and the merge must drop those at or before the start.
// With no start, the stream opens after the last entry. Its opening token is
// a high-water mark at the time it opened at. With no start, that is the time
// of the next entry, as on the server: it opens at the current cluster time,
// and the next write can get that time.
func openFuzzStream(coll int, l *fuzzOplog, start *fuzzPos) *fuzzStream {
	if start == nil {
		at := len(l.entries)
		return &fuzzStream{coll: coll, read: at, token: fuzzPos{ts: uint32(at + 1), hwm: true}}
	}
	return &fuzzStream{coll: coll, read: int(start.ts) - 1, token: fuzzPos{ts: start.ts, hwm: true}}
}

// reopenFuzzStream opens a stream on coll with startAfter at a token of that
// collection. It returns the events after the token. Until it reads further,
// its token is the startAfter token, as with the driver.
func reopenFuzzStream(coll int, l *fuzzOplog, after fuzzPos) *fuzzStream {
	s := &fuzzStream{coll: coll, read: int(after.ts) - 1, token: after}
	s.readEntry(l)
	s.pending = slices.DeleteFunc(s.pending, func(e fuzzEvent) bool { return e.compare(after) <= 0 })
	return s
}

// caughtUp reports whether the stream read every entry of the oplog and
// returned every event it read.
func (s *fuzzStream) caughtUp(l *fuzzOplog) bool {
	return s.read == len(l.entries) && len(s.pending) == 0
}

// getMore returns the events of the next batch, and the post-batch token.
func (s *fuzzStream) getMore(l *fuzzOplog, batch int) ([]fuzzEvent, fuzzPos) {
	var events []fuzzEvent
	for len(events) < batch {
		if len(s.pending) > 0 {
			e := s.pending[0]
			s.pending = s.pending[1:]
			events = append(events, e)
			s.token = e.fuzzPos
			if e.invalidate {
				s.closed = true
			}
			continue
		}
		if s.closed {
			break
		}
		if s.read == len(l.entries) {
			// The end of the oplog: a high-water mark if the stream read
			// further than its last token.
			if uint32(s.read) > s.token.ts {
				s.token = fuzzPos{ts: uint32(s.read), hwm: true}
			}
			break
		}
		s.readEntry(l)
	}
	return events, s.token
}

// readEntry reads the next oplog entry into pending: the events of coll,
// and an invalidate after its drop.
func (s *fuzzStream) readEntry(l *fuzzOplog) {
	for _, e := range l.entries[s.read] {
		if e.coll != s.coll {
			continue
		}
		s.pending = append(s.pending, e)
		if e.drop {
			s.pending = append(s.pending, fuzzEvent{ts: e.ts, op: e.op + 1, invalidate: true, coll: s.coll})
		}
	}
	s.read++
}
