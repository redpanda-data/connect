// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kafka

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ownershipTestTracker is the tracker of one assignment of a partition.
type ownershipTestTracker struct {
	id       int
	released atomic.Bool
	records  []int64
}

// newOwnershipUnderTest returns a registry whose trackers are numbered in the
// order they were created.
func newOwnershipUnderTest(groupManaged bool) (owned *partitionOwnership[*ownershipTestTracker], created *int) {
	created = new(int)
	return newPartitionOwnership(groupManaged, true, func() *ownershipTestTracker {
		*created++
		return &ownershipTestTracker{id: *created}
	}, func(_ context.Context, tracker *ownershipTestTracker) {
		tracker.released.Store(true)
	}), created
}

func TestPartitionOwnershipLifecycle(t *testing.T) {
	owned, created := newOwnershipUnderTest(true)
	add := func(partition int32, epoch uint64, offset int64) partitionOwnershipState {
		return owned.use("t", partition, epoch, offset, func(tracker *ownershipTestTracker) {
			tracker.records = append(tracker.records, offset)
		})
	}

	// The poll loop creates nothing.
	assert.Equal(t, partitionNotAssigned, add(0, owned.pollEpoch(), 1))
	assert.Zero(t, *created)
	_, held := owned.tracker("t", 0)
	assert.False(t, held)

	// The assignment holds the partitions but builds no tracker.
	owned.assign(map[string][]int32{"t": {0, 1}, "empty": {}})
	assert.Zero(t, *created)
	_, held = owned.tracker("t", 0)
	assert.False(t, held, "no tracker before a record is accepted")
	counts := map[string]int{}
	owned.eachTopic(func(topic string, partitions int) { counts[topic] = partitions })
	assert.Equal(t, map[string]int{"t": 2}, counts, "a topic with no partitions is not held")

	// The first accepted record builds it.
	epoch := owned.pollEpoch()
	assert.Equal(t, partitionOwned, add(0, epoch, 7))
	assert.Equal(t, 1, *created)
	first, held := owned.tracker("t", 0)
	require.True(t, held)
	assert.Equal(t, partitionOwned, add(0, epoch, 8))
	assert.Equal(t, 1, *created)
	start, ok := owned.fetchStart("t", 0)
	require.True(t, ok)
	assert.Equal(t, int64(7), start, "the first record is the start")

	// A cooperative assignment of another partition keeps everything of the
	// ones already held, and records polled before it stay valid.
	owned.assign(map[string][]int32{"t": {0, 2}})
	same, _ := owned.tracker("t", 0)
	assert.Same(t, first, same)
	assert.Equal(t, partitionOwned, add(0, epoch, 9))
	assert.Equal(t, partitionReassigned, add(2, epoch, 1), "partition 2 was assigned after that poll")
	assert.Equal(t, 1, *created, "a rejected record builds no tracker")
	assert.Equal(t, []int64{7, 8, 9}, first.records)

	// A revoke releases the tracker and takes the start with it. Partition 1
	// never had a tracker, so there is nothing to release.
	owned.revoke(t.Context(), map[string][]int32{"t": {0, 1}, "unknown": {3}})
	assert.True(t, first.released.Load())
	assert.Equal(t, partitionNotAssigned, add(0, epoch, 10))
	assert.Equal(t, partitionNotAssigned, add(1, epoch, 1))
	_, ok = owned.fetchStart("t", 0)
	assert.False(t, ok)

	// Assigned back, the partition starts afresh, and what was polled before
	// stays out.
	owned.assign(map[string][]int32{"t": {0}})
	assert.Equal(t, partitionReassigned, add(0, epoch, 10))
	_, held = owned.tracker("t", 0)
	assert.False(t, held)
	_, ok = owned.fetchStart("t", 0)
	assert.False(t, ok, "a rejected record sets no start")
	assert.Equal(t, partitionOwned, add(0, owned.pollEpoch(), 7))
	second, held := owned.tracker("t", 0)
	require.True(t, held)
	assert.NotSame(t, first, second)
	assert.False(t, second.released.Load())
	assert.Equal(t, []int64{7}, second.records)
	assert.Equal(t, []int64{7, 8, 9}, first.records, "nothing reaches a released tracker")

	// each skips partitions without a tracker (partition 2) and stops when
	// told to.
	seen := 0
	owned.each(func(*ownershipTestTracker) bool { seen++; return false })
	assert.Equal(t, 1, seen)
	assert.Equal(t, partitionOwned, add(2, owned.pollEpoch(), 1))
	owned.each(func(*ownershipTestTracker) bool { seen++; return false })
	assert.Equal(t, 2, seen)
	owned.each(func(*ownershipTestTracker) bool { seen++; return true })
	assert.Equal(t, 4, seen)
}

func TestPartitionOwnershipUnmanaged(t *testing.T) {
	owned, created := newOwnershipUnderTest(false)
	assert.Nil(t, owned.fetchStartFn(), "no lag to correct without a consumer group")

	// Nothing announces a partition, so the first records of it create it,
	// whatever the epoch.
	for range 2 {
		assert.Equal(t, partitionOwned, owned.use("t", 0, 0, 5, func(*ownershipTestTracker) {}))
	}
	assert.Equal(t, 1, *created)
	_, held := owned.tracker("t", 0)
	assert.True(t, held)
	_, ok := owned.fetchStart("t", 0)
	assert.False(t, ok)
}

// TestPartitionOwnershipConcurrentRebalance runs a poll loop against rebalance
// callbacks that keep revoking and reassigning the same partition. No record
// may ever reach a tracker that was released, since use holds off the revoke.
func TestPartitionOwnershipConcurrentRebalance(t *testing.T) {
	owned, _ := newOwnershipUnderTest(true)
	parts := map[string][]int32{"t": {0}}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			owned.assign(parts)
			owned.revoke(context.Background(), parts)
		}
	})

	var accepted, toReleased int
	for i := range 20000 {
		epoch := owned.pollEpoch()
		if owned.use("t", 0, epoch, int64(i), func(tracker *ownershipTestTracker) {
			if tracker.released.Load() {
				toReleased++
			}
		}) == partitionOwned {
			accepted++
		}
	}
	close(stop)
	wg.Wait()

	assert.Zero(t, toReleased)
	t.Logf("accepted %v of 20000 records", accepted)
}

// TestPartitionOwnershipFetchStartDoesNotWaitForUse covers the unordered
// reader under backpressure, where use blocks until the pipeline accepts a
// record. The lag refresh reads the fetch starts meanwhile.
func TestPartitionOwnershipFetchStartDoesNotWaitForUse(t *testing.T) {
	owned, _ := newOwnershipUnderTest(true)
	owned.assign(map[string][]int32{"t": {0}})

	inUse, unblock := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		owned.use("t", 0, owned.pollEpoch(), 7, func(*ownershipTestTracker) {
			close(inUse)
			<-unblock
		})
	})
	<-inUse

	start, ok := owned.fetchStart("t", 0)
	assert.True(t, ok)
	assert.Equal(t, int64(7), start)

	close(unblock)
	wg.Wait()
}
