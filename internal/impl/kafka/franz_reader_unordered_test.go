// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kafka

import (
	"context"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// committedRecord captures the topic/partition/offset of a record that the
// reader decided to commit, so tests can assert exactly what was (and was not)
// committed.
type committedRecord struct {
	topic     string
	partition int32
	offset    int64
}

type commitRecorder struct {
	mu         sync.Mutex
	committed  []committedRecord
	commitFunc func(r *kgo.Record)
}

func newCommitRecorder() *commitRecorder {
	c := &commitRecorder{}
	c.commitFunc = func(r *kgo.Record) {
		c.mu.Lock()
		c.committed = append(c.committed, committedRecord{r.Topic, r.Partition, r.Offset})
		c.mu.Unlock()
	}
	return c
}

func (c *commitRecorder) offsetsFor(topic string, partition int32) []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []int64
	for _, r := range c.committed {
		if r.topic == topic && r.partition == partition {
			out = append(out, r.offset)
		}
	}
	return out
}

// drainBatches collects every batch currently available on the channel without
// acking them, so tests can control ack ordering relative to a revoke.
func drainBatches(ch <-chan batchWithAckFn, n int) []batchWithAckFn {
	out := make([]batchWithAckFn, 0, n)
	for range n {
		out = append(out, <-ch)
	}
	return out
}

func unorderedRecord(topic string, partition int32, offset int64) *msgWithRecord {
	return &msgWithRecord{
		msg: service.NewMessage([]byte("hello")),
		r:   &kgo.Record{Topic: topic, Partition: partition, Offset: offset},
	}
}

// TestUnorderedRevokedPartitionBlocksCommit verifies that once a partition is
// revoked, a late ack for an in-flight batch of that partition does not commit
// its offset, while other partitions are unaffected.
func TestUnorderedRevokedPartitionBlocksCommit(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 100)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, false, false)

	ctx := context.Background()
	const limit = 1024

	// Three records on each of two partitions. With a noop batch policy each
	// record is dispatched as its own batch immediately.
	for i := range int64(3) {
		ct.addRecord(ctx, unorderedRecord("t", 0, i), 0, limit)
		ct.addRecord(ctx, unorderedRecord("t", 1, i), 0, limit)
	}

	batches := drainBatches(batchChan, 6)

	// Revoke partition 0 only.
	ct.removeTopicPartitions(ctx, map[string][]int32{"t": {0}})

	// Ack everything in flight, after the revoke.
	for _, b := range batches {
		b.onAck()
	}

	assert.Empty(t, rec.offsetsFor("t", 0), "revoked partition 0 must not commit any offsets")
	assert.Equal(t, []int64{0, 1, 2}, rec.offsetsFor("t", 1), "partition 1 should commit normally")
}

// TestUnorderedReassignedPartitionUsesFreshTracker is the critical test for the
// per-tracker design: after a partition is revoked and then reassigned, a new
// tracker object is created and commits resume for it, while a stale ack still
// holding the old (revoked) tracker can never commit. A design using a shared
// revoked-set keyed by topic/partition (cleared on reassignment) would fail
// this test, because the stale ack would slip through after the clear.
func TestUnorderedReassignedPartitionUsesFreshTracker(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 100)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, false, false)

	ctx := context.Background()
	const limit = 1024

	// Old generation: a record on t/0 at offset 5, left in flight (not acked).
	ct.addRecord(ctx, unorderedRecord("t", 0, 5), 0, limit)
	oldBatch := <-batchChan

	// Revoke t/0.
	ct.removeTopicPartitions(ctx, map[string][]int32{"t": {0}})

	// Reassignment: a new record on t/0 at offset 100 creates a fresh tracker.
	ct.addRecord(ctx, unorderedRecord("t", 0, 100), 0, limit)
	newBatch := <-batchChan

	// Ack the new generation: commit must go through.
	newBatch.onAck()
	assert.Equal(t, []int64{100}, rec.offsetsFor("t", 0), "reassigned partition should commit via fresh tracker")

	// Ack the stale old-generation batch: must NOT commit.
	oldBatch.onAck()
	assert.Equal(t, []int64{100}, rec.offsetsFor("t", 0), "stale ack from revoked tracker must not commit")
	assert.NotContains(t, rec.offsetsFor("t", 0), int64(5), "old offset 5 must never be committed")
}

// TestUnorderedRevokeRaceNoCommitLeak exercises concurrent acks racing against a
// revoke under the race detector. The invariant checked is that committed
// offsets are always a subset of delivered offsets and that no data race occurs
// on the revoked flag or the tracker maps.
func TestUnorderedRevokeRaceNoCommitLeak(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 1000)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, false, false)

	ctx := context.Background()
	const limit = 1 << 20
	const n = 200

	delivered := map[int64]struct{}{}
	for i := range int64(n) {
		ct.addRecord(ctx, unorderedRecord("t", 0, i), 0, limit)
		delivered[i] = struct{}{}
	}
	batches := drainBatches(batchChan, n)

	var wg sync.WaitGroup
	wg.Go(func() {
		ct.removeTopicPartitions(ctx, map[string][]int32{"t": {0}})
	})
	for _, b := range batches {
		wg.Go(func() {
			b.onAck()
		})
	}
	wg.Wait()

	for _, off := range rec.offsetsFor("t", 0) {
		_, ok := delivered[off]
		require.True(t, ok, "committed offset %d was never delivered", off)
	}
}

// TestUnorderedTimedFlushTracksInOffsetOrder checks that a batch flushed by
// the batching period and a batch flushed by a new record reach the
// checkpointer in the order they left the batcher. When they are registered the
// other way around, acknowledging the later batch commits its offset while the
// earlier batch is still unacknowledged, and a restart then skips that batch.
//
// Each round leaves a small record pending in the batcher and then, right as
// the batching period expires, adds a record large enough to flush on its own,
// so that both flush paths run at once. Acknowledging the batches in offset
// order must commit the last offset of each batch, in that order: any batch
// registered out of order shows up as a missing or repeated commit.
func TestUnorderedTimedFlushTracksInOffsetOrder(t *testing.T) {
	const (
		rounds = 2000
		period = time.Millisecond
		limit  = 1 << 20
	)

	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, rounds*2)
	batcher, err := service.BatchPolicy{ByteSize: 64, Period: period.String()}.NewBatcher(service.MockResources())
	require.NoError(t, err)

	pt := newPartitionTracker(batcher, batchChan, rec.commitFunc)
	t.Cleanup(func() {
		require.NoError(t, pt.close(context.Background()))
	})

	ctx := t.Context()
	small, large := []byte("a"), make([]byte, 128)
	add := func(offset int64, payload []byte) {
		msg := service.NewMessage(payload)
		msg.MetaSetMut("offset", offset)
		pt.add(ctx, &msgWithRecord{
			msg: msg,
			r:   &kgo.Record{Topic: "t", Offset: offset},
		}, limit)
	}

	// Keep the checkpointer lock busy, as acknowledgements do in a running
	// pipeline, so that neither flush path can count on registering its batch
	// the moment it has flushed it.
	stopContending := make(chan struct{})
	var contending sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		contending.Go(func() {
			for {
				select {
				case <-stopContending:
					return
				default:
					pt.pauseFetch(limit)
				}
			}
		})
	}

	for i := range int64(rounds) {
		start := time.Now()
		add(i*2, small)
		// Spin rather than sleep: the large record has to arrive within a few
		// microseconds of the timed flush, and the offset into the period is
		// varied so that scheduling jitter on either side is covered.
		for wait := period - time.Duration(i%40)*time.Microsecond; time.Since(start) < wait; {
		}
		add(i*2+1, large)
	}
	close(stopContending)
	contending.Wait()

	type flushed struct {
		first, last int64
		ack         func()
	}
	var batches []flushed
	for n := 0; n < rounds*2; {
		select {
		case b := <-batchChan:
			first, _ := b.batch[0].MetaGetMut("offset")
			last, _ := b.batch[len(b.batch)-1].MetaGetMut("offset")
			batches = append(batches, flushed{first: first.(int64), last: last.(int64), ack: b.onAck})
			n += len(b.batch)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "timed out waiting for batches", "received %d of %d records", n, rounds*2)
		}
	}
	slices.SortFunc(batches, func(a, b flushed) int { return int(a.first - b.first) })

	expected := make([]int64, 0, len(batches))
	for _, b := range batches {
		b.ack()
		expected = append(expected, b.last)
	}
	assert.Equal(t, expected, rec.offsetsFor("t", 0),
		"acknowledging batches in offset order must commit each batch's last offset in turn")
}

// TestUnorderedRecordsOfRevokedPartitionAreDropped covers records that were
// polled just before their partition was revoked and reach the tracker after
// the revoke callback ran. They must not be delivered: a tracker created for
// them is not flagged as revoked, so acknowledging them would commit an offset
// for a partition that another group member may already own.
func TestUnorderedRecordsOfRevokedPartitionAreDropped(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 100)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, true, false)

	ctx := t.Context()
	const limit = 1024

	// Nothing is assigned yet, so nothing is tracked.
	assert.False(t, ct.addRecord(ctx, unorderedRecord("t", 0, 0), 0, limit))
	require.Empty(t, batchChan)

	ct.assignTopicPartitions(map[string][]int32{"t": {0, 1}})
	epoch := ct.assignmentEpoch()
	ct.addRecord(ctx, unorderedRecord("t", 0, 5), epoch, limit)
	(<-batchChan).onAck()
	require.Equal(t, []int64{5}, rec.offsetsFor("t", 0))

	// Partition 0 moves to another member while offsets 6 and 7 of the last
	// poll are still waiting to be added.
	ct.removeTopicPartitions(ctx, map[string][]int32{"t": {0}})
	assert.False(t, ct.addRecord(ctx, unorderedRecord("t", 0, 6), epoch, limit))
	assert.False(t, ct.addRecord(ctx, unorderedRecord("t", 0, 7), epoch, limit))
	ct.addRecord(ctx, unorderedRecord("t", 1, 3), epoch, limit)

	batches := drainBatches(batchChan, 1)
	require.Empty(t, batchChan, "records of the revoked partition must not be delivered")
	batches[0].onAck()

	assert.Equal(t, []int64{5}, rec.offsetsFor("t", 0), "no offset may be committed for the revoked partition")
	assert.Equal(t, []int64{3}, rec.offsetsFor("t", 1), "the partition still assigned commits normally")
	assert.False(t, ct.pauseFetch("t", 0, 1), "no tracker may be left behind for the revoked partition")

	// Once the partition is assigned to this member again its records flow.
	ct.assignTopicPartitions(map[string][]int32{"t": {0}})
	ct.addRecord(ctx, unorderedRecord("t", 0, 6), ct.assignmentEpoch(), limit)
	(<-batchChan).onAck()
	assert.Equal(t, []int64{5, 6}, rec.offsetsFor("t", 0))
}

// TestUnorderedRecordsPolledBeforeReassignmentAreDropped covers a partition
// that is revoked and assigned back to this member while records of a poll
// from before the revoke are still waiting to be added. They must not go into
// the tracker of the new assignment: acknowledging them there would commit
// past records still in flight in the revoked tracker.
func TestUnorderedRecordsPolledBeforeReassignmentAreDropped(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 100)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, true, false)

	ctx := t.Context()
	const limit = 1024

	ct.assignTopicPartitions(map[string][]int32{"t": {0, 1}})
	oldEpoch := ct.assignmentEpoch()
	ct.addRecord(ctx, unorderedRecord("t", 0, 7), oldEpoch, limit)
	inFlight := <-batchChan

	// An eager rebalance revokes both partitions and gives them back.
	ct.removeTopicPartitions(ctx, map[string][]int32{"t": {0, 1}})
	ct.assignTopicPartitions(map[string][]int32{"t": {0, 1}})

	// Offset 8 of the old poll arrives after the reassignment.
	assert.False(t, ct.addRecord(ctx, unorderedRecord("t", 0, 8), oldEpoch, limit))
	require.Empty(t, batchChan, "records polled before the reassignment must not be delivered")

	// The new assignment refetches from the committed offset and commits.
	newEpoch := ct.assignmentEpoch()
	ct.addRecord(ctx, unorderedRecord("t", 0, 7), newEpoch, limit)
	ct.addRecord(ctx, unorderedRecord("t", 0, 8), newEpoch, limit)
	for _, b := range drainBatches(batchChan, 2) {
		b.onAck()
	}
	inFlight.onAck()
	assert.Equal(t, []int64{7, 8}, rec.offsetsFor("t", 0), "only the refetched records commit")

	// A cooperative assignment of another partition keeps the epoch of the
	// partitions still assigned, so their records of an earlier poll flow.
	ct.assignTopicPartitions(map[string][]int32{"t": {2}})
	ct.addRecord(ctx, unorderedRecord("t", 1, 3), newEpoch, limit)
	(<-batchChan).onAck()
	assert.Equal(t, []int64{3}, rec.offsetsFor("t", 1))
}

// TestUnorderedUnmanagedPartitionsAreAlwaysTracked checks that without a
// consumer group, where no assignment is ever announced, every partition is
// tracked.
func TestUnorderedUnmanagedPartitionsAreAlwaysTracked(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 100)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, false, false)

	ct.addRecord(t.Context(), unorderedRecord("t", 0, 5), 0, 1024)
	(<-batchChan).onAck()
	assert.Equal(t, []int64{5}, rec.offsetsFor("t", 0))
}

// TestUnorderedTrackersFollowTheAssignment checks that the tracker of a
// partition is built by the first record accepted after its assignment, never
// by the assignment or the poll loop alone, and goes away with the fetch start
// when the partition is revoked.
func TestUnorderedTrackersFollowTheAssignment(t *testing.T) {
	rec := newCommitRecorder()
	batchChan := make(chan batchWithAckFn, 100)
	ct := newCheckpointTracker(service.MockResources(), batchChan, rec.commitFunc, service.BatchPolicy{}, true, true)
	t.Cleanup(ct.close)

	ctx := t.Context()
	const limit = 1024
	parts := map[string][]int32{"t": {0}}

	ct.assignTopicPartitions(parts)
	_, held := ct.owned.tracker("t", 0)
	assert.False(t, held, "the assignment builds no tracker")
	assert.False(t, ct.pauseFetch("t", 0, limit))

	epoch := ct.assignmentEpoch()
	ct.addRecord(ctx, unorderedRecord("t", 0, 7), epoch, limit)
	first, held := ct.owned.tracker("t", 0)
	require.True(t, held, "the first record builds the tracker")
	ct.addRecord(ctx, unorderedRecord("t", 0, 8), epoch, limit)
	start, ok := ct.owned.fetchStart("t", 0)
	require.True(t, ok)
	assert.Equal(t, int64(7), start)

	// Revoked and assigned back: no tracker and no start, which the rest of
	// the old poll must not set.
	ct.removeTopicPartitions(ctx, parts)
	ct.assignTopicPartitions(parts)
	assert.False(t, ct.addRecord(ctx, unorderedRecord("t", 0, 9), epoch, limit))
	_, held = ct.owned.tracker("t", 0)
	assert.False(t, held, "a record polled before the reassignment builds no tracker")
	_, ok = ct.owned.fetchStart("t", 0)
	assert.False(t, ok, "a record polled before the reassignment sets no start")

	ct.addRecord(ctx, unorderedRecord("t", 0, 7), ct.assignmentEpoch(), limit)
	second, held := ct.owned.tracker("t", 0)
	require.True(t, held)
	assert.NotSame(t, first, second)
	start, ok = ct.owned.fetchStart("t", 0)
	require.True(t, ok)
	assert.Equal(t, int64(7), start)
	assert.Len(t, batchChan, 3, "the dropped record was not delivered")
}
