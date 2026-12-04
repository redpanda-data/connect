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
	"fmt"
	"slices"
	"strconv"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// fuzzOplog is the oplog the fuzzed streams read. Entry i is at cluster time
// i+1, and holds the events of one write or one transaction.
type fuzzOplog struct {
	entries [][]fuzzEvent
}

// fuzzEvent is an event of collection coll.
type fuzzEvent struct {
	coll  int
	token string
}

// Token _data in the layout of a real version 2 token: 82 and the cluster
// time, the version, then the token type (event 2C0100, high-water mark 29)
// and, for an event, its index in the oplog entry.
func fuzzEventToken(ts uint32, i int) string {
	return fmt.Sprintf("82%08X000000012B042C0100%04X", ts, i)
}
func fuzzHighWaterMark(ts uint32) string { return fmt.Sprintf("82%08X000000012B0429", ts) }

func (l *fuzzOplog) write(colls []int) {
	ts := uint32(len(l.entries) + 1)
	entry := make([]fuzzEvent, len(colls))
	for i, c := range colls {
		entry[i] = fuzzEvent{coll: c, token: fuzzEventToken(ts, i)}
	}
	l.entries = append(l.entries, entry)
}

// fuzzStream reads the events of one collection from the oplog like a
// collection-level stream: a getMore returns up to batch events, and its
// post-batch token is the last event's, or a high-water mark at the last
// entry read once it read past the last event. This is a model of the
// server, which FuzzMergeOrder takes as true:
// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/pipeline/plan_executor_pipeline.cpp#L185-L196
// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/db/exec/collection_scan.cpp#L302-L304
type fuzzStream struct {
	coll int
	// read is the number of oplog entries the stream read, and pending the
	// events of the entry it read last that it did not return yet.
	read    int
	pending []fuzzEvent
	// token is the post-batch token, and latest the cluster time it is at.
	token  string
	latest uint32
}

// getMore returns the events of the next batch, and the post-batch token.
func (s *fuzzStream) getMore(l *fuzzOplog, batch int) ([]fuzzEvent, string) {
	var events []fuzzEvent
	for len(events) < batch {
		if len(s.pending) > 0 {
			e := s.pending[0]
			s.pending = s.pending[1:]
			events = append(events, e)
			s.token, s.latest = e.token, uint32(s.read)
			continue
		}
		if s.read == len(l.entries) {
			// The end of the oplog: a high-water mark if the stream read
			// further than its last token.
			if uint32(s.read) > s.latest {
				s.token, s.latest = fuzzHighWaterMark(uint32(s.read)), uint32(s.read)
			}
			break
		}
		for _, e := range l.entries[s.read] {
			if e.coll == s.coll {
				s.pending = append(s.pending, e)
			}
		}
		s.read++
	}
	return events, s.token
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

// FuzzMergeOrder checks mergeOrder against a database-level change stream.
// It builds a random oplog (single writes, transactions across collections,
// writes to unwatched collections) and a random start, and reads it through
// one fuzzStream per collection. The merge must return every watched event
// after the start once, in token order. Each ResumeToken must be at or after
// the last returned event and before the next one, so that a restart neither
// loses nor repeats an event.
//
// fuzzStream.getMore is a model of the server, not a fact the test proves.
// The test is only as good as that model.
//
// Each input byte is one choice, taken modulo the number of options: the
// number of collections, maxPending, the history before the start, the kind
// of start, then a sequence of write, poll and consume steps. When the input
// is used up, every choice is 0.
//
// The test does not check latency, invalidate events, or token versions other
// than version 2.
//
// CI runs only the seeds. To fuzz:
//
//	go test ./internal/impl/mongodb/cdc/ -run '^$' -fuzz FuzzMergeOrder -fuzztime 5m
func FuzzMergeOrder(f *testing.F) {
	f.Add([]byte{2, 1, 0, 3, 0, 1, 2, 0, 1, 1, 2, 2, 0, 3, 1, 0, 2})
	f.Add([]byte{1, 0, 2, 4, 1, 1, 1, 1, 3, 3, 3, 0, 0, 0, 2, 2, 2, 1})
	f.Add([]byte{3, 2, 1, 2, 3, 3, 1, 0, 2, 1, 3, 0, 2, 3, 1, 1, 0, 2, 3})
	// Catches a start check that keeps the start event
	// (dropped = o.start.after(pos)).
	f.Add([]byte("\x02\x01970000100200010"))
	// Catches a resumeToken guard that compares low by its sort key, not its
	// token, and so returns a token before the last returned event.
	f.Add([]byte("200002010120000110102110200"))
	f.Fuzz(func(t *testing.T, input []byte) {
		in := fuzzBytes(input)
		colls := 1 + in.next(4)
		maxPending := 1 + in.next(5)
		write := func(l *fuzzOplog) {
			defer func() { t.Logf("write ts %d: %v", len(l.entries), l.entries[len(l.entries)-1]) }()
			// One write, a transaction over up to 4 collections, or a write
			// to a collection no stream watches.
			n := 1 + in.next(4)
			entry := make([]int, n)
			for i := range entry {
				entry[i] = in.next(colls + 1)
			}
			l.write(entry)
		}

		// A history before the start, and the start: an event or a
		// high-water mark at a random point of it, or none.
		var l fuzzOplog
		for range in.next(6) {
			write(&l)
		}
		var start bson.Raw
		var startTS uint32
		var dbOrder []string
		for _, entry := range l.entries {
			for _, e := range entry {
				if e.coll < colls {
					dbOrder = append(dbOrder, e.token)
				}
			}
		}
		switch k := in.next(3); {
		case k == 1 && len(dbOrder) > 0:
			tok := dbOrder[in.next(len(dbOrder))]
			start = resumeToken(tok)
			ts, err := strconv.ParseUint(tok[2:10], 16, 32)
			if err != nil {
				t.Fatal(err)
			}
			startTS = uint32(ts)
		case k == 2 && len(l.entries) > 0:
			startTS = uint32(1 + in.next(len(l.entries)))
			start = resumeToken(fuzzHighWaterMark(startTS))
		}

		// Each stream starts at the start's cluster time, inclusive. Without
		// a start, they start after the end of the oplog.
		openAt := len(l.entries)
		streams := make([]*fuzzStream, colls)
		opening := make([]bson.Raw, colls)
		for i := range streams {
			read := max(int(startTS)-1, 0)
			if start == nil {
				read = len(l.entries)
			}
			streams[i] = &fuzzStream{coll: i, read: read, latest: uint32(max(int(startTS), read)), token: fuzzHighWaterMark(uint32(max(int(startTS), read)))}
			opening[i] = resumeToken(streams[i].token)
		}
		t.Logf("colls %d, maxPending %d, start %v, opening %v", colls, maxPending, start, opening)
		o, err := newMergeOrder(start, opening, maxPending)
		if err != nil {
			t.Fatal(err)
		}

		var out []string
		type check struct {
			resume  string
			emitted int
		}
		var checks []check
		poll := func(s int) {
			st := streams[s]
			events, postBatch := st.getMore(&l, 1+in.next(4))
			t.Logf("poll %d: %d events %v, post-batch %s", s, len(events), events, postBatch)
			for i, e := range events {
				raw := changeEvent(e.token, "coll")
				if _, err := o.addEvent(s, raw, raw.Lookup("_id").Document()); err != nil {
					t.Fatal(err)
				}
				if i == len(events)-1 && postBatch != e.token {
					if err := o.addPosition(s, resumeToken(postBatch)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if len(events) == 0 {
				if err := o.addEmptyPoll(s, resumeToken(postBatch)); err != nil {
					t.Fatal(err)
				}
			}
		}
		consume := func() {
			for range 1 + in.next(maxPending+1) {
				if _, ok := o.next(); !ok {
					break
				}
				out = append(out, o.current().Lookup("_id", "_data").StringValue())
				checks = append(checks, check{resumeTokenData(o), len(out)})
			}
			if o.remaining() == 0 {
				checks = append(checks, check{resumeTokenData(o), len(out)})
			}
		}

		for len(in) > 0 {
			switch in.next(3) {
			case 0:
				write(&l)
			case 1:
				poll(in.next(colls))
			case 2:
				consume()
			}
		}
		// Catch up: a write no stream watches, as the server's periodic no-op
		// writes are, then every stream reads to the end of the oplog and
		// polls empty, which releases every event.
		l.write([]int{colls})
		for s, st := range streams {
			for st.read < len(l.entries) || len(st.pending) > 0 {
				poll(s)
			}
			poll(s)
		}
		for {
			n := len(out)
			consume()
			if len(out) == n && o.remaining() == 0 {
				break
			}
		}

		// The database-level stream: every watched event after the start.
		key := func(data string) []byte {
			ks, err := resumeTokenKeyString(resumeToken(data))
			if err != nil {
				t.Fatal(err)
			}
			return ks
		}
		var want []string
		for i, entry := range l.entries {
			if start == nil && i < openAt {
				continue
			}
			for _, e := range entry {
				if e.coll < colls && (start == nil || bytes.Compare(key(e.token), key(start.Lookup("_data").StringValue())) > 0) {
					want = append(want, e.token)
				}
			}
		}
		if !slices.Equal(out, want) {
			t.Fatalf("merged %v\nwant   %v", out, want)
		}
		// A restart from each ResumeToken drops the events at or before it:
		// it must be at or after the last returned event, and before the
		// next one.
		for _, c := range checks {
			r := key(c.resume)
			if c.emitted > 0 && bytes.Compare(r, key(want[c.emitted-1])) < 0 {
				t.Fatalf("ResumeToken %s after %d events is before the last returned event %s", c.resume, c.emitted, want[c.emitted-1])
			}
			if c.emitted < len(want) && bytes.Compare(r, key(want[c.emitted])) >= 0 {
				t.Fatalf("ResumeToken %s after %d events is not before the next event %s", c.resume, c.emitted, want[c.emitted])
			}
		}
	})
}
