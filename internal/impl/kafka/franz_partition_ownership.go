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
	"iter"
	"sync"

	"github.com/redpanda-data/benthos/v4/public/service"
)

//------------------------------------------------------------------------------

// partitionOwnership is the single record of the partitions an input holds.
// The poll loop and the rebalance callbacks run concurrently, so a polled
// record is no proof that this member still owns its partition. Every
// structure the poll loop feeds per partition therefore hangs off this
// registry, and is reached only through admit, which checks ownership first.
//
// When a consumer group hands out the partitions, assign, called from the
// OnPartitionsAssigned callback, starts holding a partition, and revoke,
// called from the OnPartitionsRevoked and OnPartitionsLost callbacks, stops.
// The poll loop never starts holding one. Without a consumer group nothing
// announces or revokes a partition, so admit holds a partition from its first
// record on, see holdOnFirstRecord.
//
// The tracker of a partition is built by admit, on the first records it
// accepts, not by assign: building one for every assigned partition would
// slow the rebalance and keep trackers of idle partitions.
//
// Epochs: each call to assign starts a new epoch, and a partition it starts
// holding carries that epoch. The poll loop reads pollEpoch right after a poll
// returns, not before: PollFetches can block across an assignment and return
// records of the new partitions. admit rejects records of a partition that is
// not held, or that carries a later epoch than the poll, as it was assigned
// again after the poll. Those records were polled before their partition was
// revoked or lost, and the rebalance callback ran before they got here.
// Tracking them would put them in a tracker that is not released: either a
// new one for a partition that another member may already own, or the one of
// a later assignment, where their ack could commit past records still in
// flight in the released tracker. They were never committed, so whoever owns
// the partition now reads them again. franz-go drops buffered fetches of
// revoked partitions, so a poll that returns after an assignment holds only
// records of it. What the epoch does not cover is a whole rebalance that
// completes between a poll returning and the pollEpoch call.
//
// The registry is also the only writer of the input's fetch starts, if it
// keeps any: admit notes the first record it accepts under an assignment, and
// revoke forgets the start. The lag refresh reads them from fetchStarts
// without waiting for admit.
type partitionOwnership[T any] struct {
	log    *service.Logger
	starts *fetchStarts

	mut sync.Mutex
	// holdOnFirstRecord is set when no consumer group hands out the
	// partitions, so nothing calls assign. admit then holds a partition from
	// its first record on, where it would otherwise reject the record.
	holdOnFirstRecord bool
	// epoch counts the calls to assign.
	epoch uint64
	held  map[partitionKey]*ownedPartition[T]

	// create builds the tracker of a partition the first time admit accepts
	// records of it, and release disposes of the tracker of one that was just
	// revoked or lost. release must leave the tracker unable to commit
	// offsets, as the partition may already be owned by another member. Both
	// are called with mut held.
	create  func() *T
	release func(ctx context.Context, tracker *T)
}

// ownedPartition is everything an input keeps about a partition it holds. It
// lives exactly as long as the partition is held, so nothing in it can
// outlive a revoke.
type ownedPartition[T any] struct {
	// tracker holds the records of the partition that are in flight. It is
	// nil until admit accepts records of the partition, so a partition that
	// gets none costs nothing beyond this struct.
	tracker *T
	// epoch is the partitionOwnership epoch at which the partition was
	// assigned to this member.
	epoch uint64
}

//------------------------------------------------------------------------------

// newPartitionOwnership creates a partitionOwnership. starts is nil when the
// input keeps no fetch starts.
func newPartitionOwnership[T any](
	log *service.Logger,
	holdOnFirstRecord bool,
	starts *fetchStarts,
	create func() *T,
	release func(ctx context.Context, tracker *T),
) *partitionOwnership[T] {
	return &partitionOwnership[T]{
		log:               log,
		starts:            starts,
		holdOnFirstRecord: holdOnFirstRecord,
		held:              map[partitionKey]*ownedPartition[T]{},
		create:            create,
		release:           release,
	}
}

// assign starts holding the partitions the consumer group assigned to this
// member, under a new epoch. It must be called from the OnPartitionsAssigned
// callback, which franz-go runs before it fetches from the new partitions. A
// partition that is already held keeps its tracker and epoch, as its records
// in flight remain valid.
func (o *partitionOwnership[T]) assign(m map[string][]int32) {
	o.mut.Lock()
	defer o.mut.Unlock()

	o.epoch++
	for topic, parts := range m {
		for _, partition := range parts {
			key := partitionKey{topic, partition}
			if _, exists := o.held[key]; !exists {
				o.held[key] = &ownedPartition[T]{epoch: o.epoch}
			}
		}
	}
}

// revoke stops holding partitions, releases their trackers and forgets their
// fetch starts. It must be called from the OnPartitionsRevoked and
// OnPartitionsLost callbacks, so that no tracker can commit once franz-go has
// cleaned up its own state of the partition. The starts are forgotten with
// mut held, so a later assignment of the partition cannot set its start
// first and then lose it. Should a partition come back, it starts afresh.
func (o *partitionOwnership[T]) revoke(ctx context.Context, m map[string][]int32) {
	o.mut.Lock()
	defer o.mut.Unlock()

	for topic, parts := range m {
		for _, partition := range parts {
			key := partitionKey{topic, partition}
			if owned, exists := o.held[key]; exists {
				if owned.tracker != nil {
					o.release(ctx, owned.tracker)
				}
				delete(o.held, key)
			}
		}
	}
	o.starts.forget(m)
}

//------------------------------------------------------------------------------

// pollEpoch is taken right after a poll returns and passed to admit for its
// records, see the epoch rule on partitionOwnership.
func (o *partitionOwnership[T]) pollEpoch() uint64 {
	o.mut.Lock()
	defer o.mut.Unlock()
	return o.epoch
}

// admit calls fn with the tracker of a partition, for records that a poll
// with the given epoch returned and of which the first has the given offset.
// It builds the tracker when the partition has none yet, and holds mut
// meanwhile, so the partition cannot be revoked between the ownership check
// and fn returning.
//
// It returns false, without calling fn, when the epoch rule on
// partitionOwnership rejects the records, which must then be discarded.
func (o *partitionOwnership[T]) admit(topic string, partition int32, epoch uint64, offset int64, fn func(tracker *T)) bool {
	o.mut.Lock()
	defer o.mut.Unlock()

	key := partitionKey{topic, partition}
	owned, exists := o.held[key]
	if !exists {
		if !o.holdOnFirstRecord {
			o.logDrop(topic, partition, offset, "the partition is not assigned to this member")
			return false
		}
		owned = &ownedPartition[T]{epoch: o.epoch}
		o.held[key] = owned
	}
	if owned.epoch > epoch {
		o.logDrop(topic, partition, offset, "the partition was assigned again after the records were polled")
		return false
	}

	if owned.tracker == nil {
		// These are the first records accepted under this assignment, so
		// they also give its fetch start.
		owned.tracker = o.create()
		o.starts.note(topic, partition, offset)
	}
	fn(owned.tracker)
	return true
}

func (o *partitionOwnership[T]) logDrop(topic string, partition int32, offset int64, reason string) {
	o.log.Debugf("Dropping records of topic %v partition %v from offset %v: %v", topic, partition, offset, reason)
}

//------------------------------------------------------------------------------

// tracker returns the tracker of a partition, or nil if the partition is not
// held or admit has not built its tracker yet.
func (o *partitionOwnership[T]) tracker(topic string, partition int32) *T {
	o.mut.Lock()
	defer o.mut.Unlock()

	if owned, exists := o.held[partitionKey{topic, partition}]; exists {
		return owned.tracker
	}
	return nil
}

// trackers yields the tracker of every held partition that has one, in no
// particular order. It holds mut while the loop runs.
func (o *partitionOwnership[T]) trackers() iter.Seq[*T] {
	return func(yield func(*T) bool) {
		o.mut.Lock()
		defer o.mut.Unlock()

		for _, owned := range o.held {
			if owned.tracker != nil && !yield(owned.tracker) {
				return
			}
		}
	}
}

// partitionsPerTopic returns how many partitions of each topic are held,
// counting those that have no tracker yet.
func (o *partitionOwnership[T]) partitionsPerTopic() map[string]int {
	o.mut.Lock()
	defer o.mut.Unlock()

	counts := map[string]int{}
	for key := range o.held {
		counts[key.topic]++
	}
	return counts
}
