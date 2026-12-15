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
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/dispatch"
)

func TestPartitionCacheOrdering(t *testing.T) {
	var commitOffset int64 = -1
	pCache := newPartitionCache(func(r *kgo.Record) {
		atomic.StoreInt64(&commitOffset, r.Offset)
	})

	batches, batchSize := 100000, 10

	go func() {
		for bid := range batches {
			var bwr batchWithRecords

			for i := range batchSize {
				mid := int64((bid * batchSize) + i)
				bwr.b = append(bwr.b, &messageWithRecord{
					m:    service.NewMessage(strconv.AppendInt(nil, mid, 10)),
					r:    &kgo.Record{Offset: mid},
					size: 1,
				})
				bwr.size++
			}
			require.False(t, pCache.push(uint64(batches*10), uint64(batchSize), &bwr))
		}
	}()

	assert.Equal(t, int64(-1), atomic.LoadInt64(&commitOffset))

	workers := 10
	workerBatchChan := make(chan *batchWithAckFn, workers)
	outputBatchChan := make(chan *batchWithAckFn, 1)

	// These workers simulate processing pipelines that naturally want to tangle
	// the ordering of messages.
	for range workers {
		go func() {
			for {
				nextBatch, open := <-workerBatchChan
				if !open {
					return
				}

				// time.Sleep(time.Duration(rand.Intn(100) + 1))
				outputBatchChan <- nextBatch
			}
		}()
	}

	// This routine simulates an input pulling data out as fast as possible
	go func() {
		for range batches {
			var nextBatch *batchWithAckFn
			for nextBatch == nil {
				nextBatch = pCache.pop()
			}

			select {
			case workerBatchChan <- nextBatch:
			case <-t.Context().Done():
				t.Error(t.Context().Err())
			}
		}
		close(workerBatchChan)
	}()

	// This loop simulates an output that expects ordered messages
	var n int

	for range batches {
		select {
		case nextBatch, open := <-outputBatchChan:
			if !open {
				return
			}

			require.Len(t, nextBatch.batch, batchSize)

			for _, m := range nextBatch.batch {
				mBytes, err := m.AsBytes()
				assert.NoError(t, err)

				require.Equal(t, strconv.Itoa(n), string(mBytes))
				n++

				// Immediately trigger the next batch flush
				dispatch.TriggerSignal(m.Context())
			}

			// time.Sleep(time.Duration(rand.Intn(100) + 1))
			nextBatch.onAck()
		case <-t.Context().Done():
			t.Error(t.Context().Err())
			return
		}
	}
}

func TestPartitionCacheBatching(t *testing.T) {
	pCache := newPartitionCache(func(*kgo.Record) {})
	bufSize, batchSize := uint64(1_000_000), uint64(10)

	var i int64
	testBatchIn := func(msgs ...string) *batchWithRecords {
		b := &batchWithRecords{}
		for _, m := range msgs {
			b.b = append(b.b, &messageWithRecord{
				m:    service.NewMessage([]byte(m)),
				r:    &kgo.Record{Offset: i},
				size: uint64(len(m)),
			})
			b.size += uint64(len(m))
			i++
		}
		return b
	}

	popOutStrs := func(pCache *partitionCache) (outStrs []string) {
		tmp := pCache.pop()
		if tmp == nil {
			return
		}

		tmp.onAck()
		for _, m := range tmp.batch {
			outBytes, err := m.AsBytes()
			require.NoError(t, err)

			outStrs = append(outStrs, string(outBytes))
		}
		return
	}

	// Ensure big batches are broken down
	assert.False(t, pCache.push(bufSize, batchSize, testBatchIn(
		"aaaa",
		"bbbb",
		"cccc",
		"dd",
		"ee",
		"ffff",
	)))

	assert.Equal(t, []string{"aaaa", "bbbb"}, popOutStrs(pCache))

	assert.Equal(t, []string{"cccc", "dd", "ee"}, popOutStrs(pCache))

	assert.Equal(t, []string{"ffff"}, popOutStrs(pCache))

	assert.Equal(t, []string(nil), popOutStrs(pCache))

	// Ensure small batches get messages appended to them
	assert.False(t, pCache.push(bufSize, batchSize, testBatchIn(
		"aaaa",
		"bbbb",
	)))

	assert.False(t, pCache.push(bufSize, batchSize, testBatchIn(
		"cc",
		"dddd",
		"eeee",
		"ffff",
	)))

	assert.False(t, pCache.push(bufSize, batchSize, testBatchIn(
		"gg",
		"hh",
	)))

	assert.False(t, pCache.push(bufSize, batchSize, testBatchIn(
		"iiiiiiii",
	)))

	assert.Equal(t, []string{"aaaa", "bbbb", "cc"}, popOutStrs(pCache))

	assert.Equal(t, []string{"dddd", "eeee"}, popOutStrs(pCache))

	assert.Equal(t, []string{"ffff", "gg", "hh"}, popOutStrs(pCache))

	assert.Equal(t, []string{"iiiiiiii"}, popOutStrs(pCache))

	assert.Equal(t, []string(nil), popOutStrs(pCache))
}

// orderedBatch builds a batchWithRecords of `count` sequential records starting
// at `startOffset` for the given topic/partition.
func orderedBatch(topic string, partition int32, startOffset, count int64) *batchWithRecords {
	b := &batchWithRecords{}
	for i := startOffset; i < startOffset+count; i++ {
		b.b = append(b.b, &messageWithRecord{
			m:    service.NewMessage([]byte("x")),
			r:    &kgo.Record{Topic: topic, Partition: partition, Offset: i},
			size: 1,
		})
		b.size++
	}
	return b
}

// TestOrderedCacheRevokedBlocksCommit verifies that a partitionCache flagged as
// revoked does not commit a late ack, while an equivalent non-revoked cache
// does. This is the ordered-reader analogue of the unordered data-loss fix:
// without the guard a late MarkCommitRecords after a revoke would advance the
// committed offset past records the new owner has not processed.
func TestOrderedCacheRevokedBlocksCommit(t *testing.T) {
	rec := newCommitRecorder()

	pc := newPartitionCache(rec.commitFunc)
	require.False(t, pc.push(1<<20, 10, orderedBatch("t", 0, 0, 3)))
	ack := pc.pop()
	require.NotNil(t, ack)

	pc.markRevoked()
	ack.onAck()
	assert.Empty(t, rec.offsetsFor("t", 0), "revoked cache must not commit any offset")

	// Control: a non-revoked cache commits the head of its batch as normal.
	pc2 := newPartitionCache(rec.commitFunc)
	require.False(t, pc2.push(1<<20, 10, orderedBatch("t", 1, 0, 3)))
	ack2 := pc2.pop()
	require.NotNil(t, ack2)
	ack2.onAck()
	assert.Equal(t, []int64{2}, rec.offsetsFor("t", 1), "non-revoked cache commits the batch head offset")
}

// TestOrderedReassignedPartitionUsesFreshCache proves the per-cache design is
// immune to the same-member reassignment race: after revoke and reassignment a
// fresh partitionCache is created and commits resume, while a stale ack still
// referencing the old (revoked) cache can never commit.
func TestOrderedReassignedPartitionUsesFreshCache(t *testing.T) {
	rec := newCommitRecorder()
	ps := newPartitionState(rec.commitFunc, false, false)
	const bufSize, maxBatch = uint64(1 << 20), uint64(10)

	// Old generation: a record on t/0 at offset 5, left in flight (not acked).
	require.False(t, ps.addRecords("t", 0, orderedBatch("t", 0, 5, 1), 0, bufSize, maxBatch))
	oldAck := ps.pop()
	require.NotNil(t, oldAck)

	// Revoke t/0.
	ps.removeTopicPartitions(map[string][]int32{"t": {0}})

	// Reassignment: a new record on t/0 at offset 100 creates a fresh cache.
	require.False(t, ps.addRecords("t", 0, orderedBatch("t", 0, 100, 1), 0, bufSize, maxBatch))
	newAck := ps.pop()
	require.NotNil(t, newAck)

	// New generation commits.
	newAck.onAck()
	assert.Equal(t, []int64{100}, rec.offsetsFor("t", 0), "reassigned partition commits via fresh cache")

	// Stale old-generation ack must not commit.
	oldAck.onAck()
	assert.Equal(t, []int64{100}, rec.offsetsFor("t", 0), "stale ack from revoked cache must not commit")
	assert.NotContains(t, rec.offsetsFor("t", 0), int64(5), "old offset 5 must never be committed")
}

// TestOrderedRecordsOfRevokedPartitionAreDropped covers records that were
// polled just before their partition was revoked and reach the partition state
// after the revoke callback ran. They must not be delivered: a cache created
// for them is not flagged as revoked, so acknowledging them would commit an
// offset for a partition that another group member may already own.
func TestOrderedRecordsOfRevokedPartitionAreDropped(t *testing.T) {
	rec := newCommitRecorder()
	ps := newPartitionState(rec.commitFunc, true, false)
	const bufSize, maxBatch = uint64(1 << 20), uint64(10)

	// Nothing is assigned yet, so nothing is cached.
	assert.False(t, ps.addRecords("t", 0, orderedBatch("t", 0, 0, 1), 0, bufSize, maxBatch))
	require.Nil(t, ps.pop())

	ps.assignTopicPartitions(map[string][]int32{"t": {0, 1}})
	epoch := ps.assignmentEpoch()
	ps.addRecords("t", 0, orderedBatch("t", 0, 5, 1), epoch, bufSize, maxBatch)
	ack := ps.pop()
	require.NotNil(t, ack)
	ack.onAck()
	require.Equal(t, []int64{5}, rec.offsetsFor("t", 0))

	// Partition 0 moves to another member while offsets 6 and 7 of the last
	// poll are still waiting to be added.
	ps.removeTopicPartitions(map[string][]int32{"t": {0}})
	assert.False(t, ps.addRecords("t", 0, orderedBatch("t", 0, 6, 2), epoch, 1, maxBatch))
	ps.addRecords("t", 1, orderedBatch("t", 1, 3, 1), epoch, bufSize, maxBatch)

	ack = ps.pop()
	require.NotNil(t, ack)
	require.Len(t, ack.batch, 1)
	ack.onAck()
	require.Nil(t, ps.pop(), "records of the revoked partition must not be delivered")

	assert.Equal(t, []int64{5}, rec.offsetsFor("t", 0), "no offset may be committed for the revoked partition")
	assert.Equal(t, []int64{3}, rec.offsetsFor("t", 1), "the partition still assigned commits normally")
	assert.Equal(t, 1, ps.tallyActivePartitions(nil), "no cache may be left behind for the revoked partition")

	// Losing the last partition of a topic leaves nothing behind either.
	ps.removeTopicPartitions(map[string][]int32{"t": {1}})
	assert.False(t, ps.addRecords("t", 1, orderedBatch("t", 1, 4, 1), epoch, bufSize, maxBatch))
	assert.Equal(t, 0, ps.tallyActivePartitions(nil))

	// Once the partition is assigned to this member again its records flow.
	ps.assignTopicPartitions(map[string][]int32{"t": {0}})
	ps.addRecords("t", 0, orderedBatch("t", 0, 6, 1), ps.assignmentEpoch(), bufSize, maxBatch)
	ack = ps.pop()
	require.NotNil(t, ack)
	ack.onAck()
	assert.Equal(t, []int64{5, 6}, rec.offsetsFor("t", 0))
}

// TestOrderedRecordsPolledBeforeReassignmentAreDropped covers a partition that
// is revoked and assigned back to this member while records of a poll from
// before the revoke are still waiting to be added. They must not go into the
// cache of the new assignment: acknowledging them there would commit past
// records still in flight in the revoked cache.
func TestOrderedRecordsPolledBeforeReassignmentAreDropped(t *testing.T) {
	rec := newCommitRecorder()
	ps := newPartitionState(rec.commitFunc, true, false)
	const bufSize, maxBatch = uint64(1 << 20), uint64(10)

	ps.assignTopicPartitions(map[string][]int32{"t": {0, 1}})
	oldEpoch := ps.assignmentEpoch()
	ps.addRecords("t", 0, orderedBatch("t", 0, 7, 1), oldEpoch, bufSize, maxBatch)
	inFlight := ps.pop()
	require.NotNil(t, inFlight)

	// An eager rebalance revokes both partitions and gives them back.
	ps.removeTopicPartitions(map[string][]int32{"t": {0, 1}})
	ps.assignTopicPartitions(map[string][]int32{"t": {0, 1}})

	// Offset 8 of the old poll arrives after the reassignment.
	assert.False(t, ps.addRecords("t", 0, orderedBatch("t", 0, 8, 1), oldEpoch, bufSize, maxBatch))
	require.Nil(t, ps.pop(), "records polled before the reassignment must not be delivered")

	// The new assignment refetches from the committed offset and commits.
	newEpoch := ps.assignmentEpoch()
	ps.addRecords("t", 0, orderedBatch("t", 0, 7, 2), newEpoch, bufSize, maxBatch)
	ack := ps.pop()
	require.NotNil(t, ack)
	ack.onAck()
	inFlight.onAck()
	assert.Equal(t, []int64{8}, rec.offsetsFor("t", 0), "only the refetched records commit")

	// A cooperative assignment of another partition keeps the epoch of the
	// partitions still assigned, so their records of an earlier poll flow.
	ps.assignTopicPartitions(map[string][]int32{"t": {2}})
	ps.addRecords("t", 1, orderedBatch("t", 1, 3, 1), newEpoch, bufSize, maxBatch)
	ack = ps.pop()
	require.NotNil(t, ack)
	ack.onAck()
	assert.Equal(t, []int64{3}, rec.offsetsFor("t", 1))
}

// TestOrderedCachesFollowTheAssignment checks that the cache of a partition is
// built by the first records accepted after its assignment, never by the
// assignment or the poll loop alone, and goes away with the fetch start when
// the partition is revoked.
func TestOrderedCachesFollowTheAssignment(t *testing.T) {
	rec := newCommitRecorder()
	ps := newPartitionState(rec.commitFunc, true, true)
	const bufSize, maxBatch = uint64(1 << 20), uint64(10)
	parts := map[string][]int32{"t": {0}}

	ps.assignTopicPartitions(parts)
	_, held := ps.owned.tracker("t", 0)
	assert.False(t, held, "the assignment builds no cache")
	assert.Equal(t, 1, ps.tallyActivePartitions(nil), "a partition with no cache yet is active")

	epoch := ps.assignmentEpoch()
	ps.addRecords("t", 0, orderedBatch("t", 0, 7, 2), epoch, bufSize, maxBatch)
	first, held := ps.owned.tracker("t", 0)
	require.True(t, held, "the first records build the cache")
	start, ok := ps.owned.fetchStart("t", 0)
	require.True(t, ok)
	assert.Equal(t, int64(7), start)

	// Revoked and assigned back: no cache and no start, which the rest of the
	// old poll must not set.
	ps.removeTopicPartitions(parts)
	ps.assignTopicPartitions(parts)
	assert.False(t, ps.addRecords("t", 0, orderedBatch("t", 0, 9, 1), epoch, 1, maxBatch))
	_, held = ps.owned.tracker("t", 0)
	assert.False(t, held, "records polled before the reassignment build no cache")
	_, ok = ps.owned.fetchStart("t", 0)
	assert.False(t, ok, "records polled before the reassignment set no start")
	assert.Nil(t, ps.pop(), "the dropped records were not cached")

	ps.addRecords("t", 0, orderedBatch("t", 0, 7, 1), ps.assignmentEpoch(), bufSize, maxBatch)
	second, held := ps.owned.tracker("t", 0)
	require.True(t, held)
	assert.NotSame(t, first, second)
	start, ok = ps.owned.fetchStart("t", 0)
	require.True(t, ok)
	assert.Equal(t, int64(7), start)
	assert.NotNil(t, ps.pop())
}
