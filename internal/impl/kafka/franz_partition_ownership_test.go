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
func newOwnershipUnderTest(groupManaged bool) (ownership *partitionOwnership[ownershipTestTracker], created *int) {
	created = new(int)
	group := ""
	if groupManaged {
		group = "g"
	}
	return newPartitionOwnership(nil, !groupManaged, newFetchStarts(group, false), func() *ownershipTestTracker {
		*created++
		return &ownershipTestTracker{id: *created}
	}, func(_ context.Context, tracker *ownershipTestTracker) {
		tracker.released.Store(true)
	}), created
}

func TestPartitionOwnershipLifecycle(t *testing.T) {
	ownership, created := newOwnershipUnderTest(true)
	admit := func(partition int32, epoch uint64, offset int64) bool {
		return ownership.admit("t", partition, epoch, offset, func(tracker *ownershipTestTracker) {
			tracker.records = append(tracker.records, offset)
		})
	}

	// The poll loop creates nothing.
	assert.False(t, admit(0, ownership.pollEpoch(), 1), "not assigned")
	assert.Zero(t, *created)
	assert.Nil(t, ownership.tracker("t", 0))

	// The assignment holds the partitions but builds no tracker.
	ownership.assign(map[string][]int32{"t": {0, 1}, "empty": {}})
	assert.Zero(t, *created)
	assert.Nil(t, ownership.tracker("t", 0), "no tracker before a record is accepted")
	assert.Equal(t, map[string]int{"t": 2}, ownership.partitionsPerTopic(), "a topic with no partitions is not held")

	// The first accepted record builds it.
	epoch := ownership.pollEpoch()
	assert.True(t, admit(0, epoch, 7))
	assert.Equal(t, 1, *created)
	first := ownership.tracker("t", 0)
	require.NotNil(t, first)
	assert.True(t, admit(0, epoch, 8))
	assert.Equal(t, 1, *created)
	start, ok := ownership.starts.get("t", 0)
	require.True(t, ok)
	assert.Equal(t, int64(7), start, "the first record is the start")

	// A cooperative assignment of another partition keeps everything of the
	// ones already held, and records polled before it stay valid.
	ownership.assign(map[string][]int32{"t": {0, 2}})
	assert.Same(t, first, ownership.tracker("t", 0))
	assert.True(t, admit(0, epoch, 9))
	assert.False(t, admit(2, epoch, 1), "partition 2 was assigned after that poll")
	assert.Equal(t, 1, *created, "a rejected record builds no tracker")
	assert.Equal(t, []int64{7, 8, 9}, first.records)

	// A revoke releases the tracker and takes the start with it. Partition 1
	// never had a tracker, so there is nothing to release.
	ownership.revoke(t.Context(), map[string][]int32{"t": {0, 1}, "unknown": {3}})
	assert.True(t, first.released.Load())
	assert.False(t, admit(0, epoch, 10), "not assigned")
	assert.False(t, admit(1, epoch, 1), "not assigned")
	_, ok = ownership.starts.get("t", 0)
	assert.False(t, ok)

	// Assigned back, the partition starts afresh, and what was polled before
	// stays out.
	ownership.assign(map[string][]int32{"t": {0}})
	assert.False(t, admit(0, epoch, 10), "assigned again after the poll")
	assert.Nil(t, ownership.tracker("t", 0))
	_, ok = ownership.starts.get("t", 0)
	assert.False(t, ok, "a rejected record sets no start")
	assert.True(t, admit(0, ownership.pollEpoch(), 7))
	second := ownership.tracker("t", 0)
	require.NotNil(t, second)
	assert.NotSame(t, first, second)
	assert.False(t, second.released.Load())
	assert.Equal(t, []int64{7}, second.records)
	assert.Equal(t, []int64{7, 8, 9}, first.records, "nothing reaches a released tracker")

	// trackers skips partitions without a tracker (partition 2) and stops
	// when the loop does.
	count := func(stop bool) (seen int) {
		for range ownership.trackers() {
			seen++
			if stop {
				break
			}
		}
		return seen
	}
	assert.Equal(t, 1, count(false))
	assert.True(t, admit(2, ownership.pollEpoch(), 1))
	assert.Equal(t, 1, count(true))
	assert.Equal(t, 2, count(false))
}

func TestPartitionOwnershipUnmanaged(t *testing.T) {
	ownership, created := newOwnershipUnderTest(false)
	assert.Nil(t, ownership.starts, "no lag to correct without a consumer group")

	// Nothing announces a partition, so the first records of it create it,
	// whatever the epoch.
	for range 2 {
		assert.True(t, ownership.admit("t", 0, 0, 5, func(*ownershipTestTracker) {}))
	}
	assert.Equal(t, 1, *created)
	assert.NotNil(t, ownership.tracker("t", 0))
}

// TestPartitionOwnershipConcurrentRebalance runs a poll loop against rebalance
// callbacks that keep revoking and reassigning the same partition. No record
// may ever reach a tracker that was released, since admit holds off the revoke.
func TestPartitionOwnershipConcurrentRebalance(t *testing.T) {
	ownership, _ := newOwnershipUnderTest(true)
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
			ownership.assign(parts)
			ownership.revoke(context.Background(), parts)
		}
	})

	var accepted, toReleased int
	for i := range 20000 {
		epoch := ownership.pollEpoch()
		if ownership.admit("t", 0, epoch, int64(i), func(tracker *ownershipTestTracker) {
			if tracker.released.Load() {
				toReleased++
			}
		}) {
			accepted++
		}
	}
	close(stop)
	wg.Wait()

	assert.Zero(t, toReleased)
	t.Logf("accepted %v of 20000 records", accepted)
}

// TestPartitionOwnershipFetchStartDoesNotWaitForAdmit covers the unordered
// reader under backpressure, where admit blocks until the pipeline accepts a
// record. The lag refresh reads the fetch starts meanwhile.
func TestPartitionOwnershipFetchStartDoesNotWaitForAdmit(t *testing.T) {
	ownership, _ := newOwnershipUnderTest(true)
	ownership.assign(map[string][]int32{"t": {0}})

	inAdmit, unblock := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		ownership.admit("t", 0, ownership.pollEpoch(), 7, func(*ownershipTestTracker) {
			close(inAdmit)
			<-unblock
		})
	})
	<-inAdmit

	start, ok := ownership.starts.get("t", 0)
	assert.True(t, ok)
	assert.Equal(t, int64(7), start)

	close(unblock)
	wg.Wait()
}
