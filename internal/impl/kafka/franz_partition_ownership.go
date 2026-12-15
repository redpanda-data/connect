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
// record on, see createOnFirstRecord.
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
// The registry also keeps, for each held partition, the offset of the first
// record accepted under its current assignment. The lag refresh reads it
// through fetchStart without waiting for admit.
type partitionOwnership[T any] struct {
	log *service.Logger

	mut sync.Mutex
	// createOnFirstRecord is set when no consumer group hands out the
	// partitions, so nothing calls assign. admit then holds a partition from
	// its first record on, where it would otherwise reject the record.
	createOnFirstRecord bool
	// trackFetchStarts is set when the fetch start of each partition is kept,
	// see tracksFetchStarts.
	trackFetchStarts bool
	// epoch counts the calls to assign.
	epoch  uint64
	topics map[string]map[int32]*ownedPartition[T]

	// fetchStarts holds the fetch start of each held partition that has one.
	// It is written with mut held, so it follows the partitions in topics,
	// but has a lock of its own for reading: admit can hold mut for as long
	// as the pipeline takes to accept a record, and the lag refresh that
	// reads the starts must not wait for that.
	fetchStartsMut sync.Mutex
	fetchStarts    map[partitionKey]int64

	// create builds the tracker of a partition the first time admit accepts
	// records of it, and release disposes of the tracker of one that was just
	// revoked or lost. release must leave the tracker unable to commit
	// offsets, as the partition may already be owned by another member. Both
	// are called with mut held.
	create  func() T
	release func(ctx context.Context, tracker T)
}

// ownedPartition is everything an input keeps about a partition it holds. It
// lives exactly as long as the partition is held, so nothing in it can
// outlive a revoke.
type ownedPartition[T any] struct {
	// tracker holds the records of the partition that are in flight. It is
	// built only once admit accepts records of the partition, so a partition
	// that gets none costs nothing beyond this struct.
	tracker T
	// created is set once tracker is built. T is generic, so a nil check
	// cannot tell.
	created bool
	// epoch is the partitionOwnership epoch at which the partition was
	// assigned to this member.
	epoch uint64
	// hasFetchStart is set once the partition has an entry in fetchStarts.
	hasFetchStart bool
}

//------------------------------------------------------------------------------

func newPartitionOwnership[T any](
	log *service.Logger,
	createOnFirstRecord, trackFetchStarts bool,
	create func() T,
	release func(ctx context.Context, tracker T),
) *partitionOwnership[T] {
	return &partitionOwnership[T]{
		log:                 log,
		createOnFirstRecord: createOnFirstRecord,
		trackFetchStarts:    trackFetchStarts,
		topics:              map[string]map[int32]*ownedPartition[T]{},
		fetchStarts:         map[partitionKey]int64{},
		create:              create,
		release:             release,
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
			if _, exists := o.topics[topic][partition]; !exists {
				o.hold(topic, partition)
			}
		}
	}
}

// hold starts holding a partition under the current epoch, without a tracker
// yet. It must be called with mut held.
func (o *partitionOwnership[T]) hold(topic string, partition int32) *ownedPartition[T] {
	parts := o.topics[topic]
	if parts == nil {
		parts = map[int32]*ownedPartition[T]{}
		o.topics[topic] = parts
	}
	owned := &ownedPartition[T]{epoch: o.epoch}
	parts[partition] = owned
	return owned
}

// revoke stops holding partitions and releases their trackers. It must be
// called from the OnPartitionsRevoked and OnPartitionsLost callbacks, so that
// no tracker can commit once franz-go has cleaned up its own state of the
// partition. Should a partition come back, it starts afresh.
func (o *partitionOwnership[T]) revoke(ctx context.Context, m map[string][]int32) {
	o.mut.Lock()
	defer o.mut.Unlock()

	for topic, parts := range m {
		held, exists := o.topics[topic]
		if !exists {
			continue
		}
		for _, partition := range parts {
			if owned, exists := held[partition]; exists {
				if owned.created {
					o.release(ctx, owned.tracker)
				}
				delete(held, partition)
				if owned.hasFetchStart {
					o.fetchStartsMut.Lock()
					delete(o.fetchStarts, partitionKey{topic, partition})
					o.fetchStartsMut.Unlock()
				}
			}
		}
		if len(held) == 0 {
			delete(o.topics, topic)
		}
	}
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
// with the given epoch returned and of which the first has the given offset
// (pass a negative offset when there are none). It builds the tracker when
// the partition has none yet, and holds mut meanwhile, so the partition
// cannot be revoked between the ownership check and fn returning.
//
// It returns false, without calling fn, when the epoch rule on
// partitionOwnership rejects the records, which must then be discarded.
func (o *partitionOwnership[T]) admit(topic string, partition int32, epoch uint64, offset int64, fn func(tracker T)) bool {
	o.mut.Lock()
	defer o.mut.Unlock()

	owned, exists := o.topics[topic][partition]
	if !exists {
		if !o.createOnFirstRecord {
			o.logDrop(topic, partition, offset, "the partition is not assigned to this member")
			return false
		}
		owned = o.hold(topic, partition)
	}
	if owned.epoch > epoch {
		o.logDrop(topic, partition, offset, "the partition was assigned again after the records were polled")
		return false
	}

	if !owned.created {
		owned.tracker = o.create()
		owned.created = true
	}
	if o.trackFetchStarts && !owned.hasFetchStart && offset >= 0 {
		owned.hasFetchStart = true
		o.fetchStartsMut.Lock()
		o.fetchStarts[partitionKey{topic, partition}] = offset
		o.fetchStartsMut.Unlock()
	}
	fn(owned.tracker)
	return true
}

func (o *partitionOwnership[T]) logDrop(topic string, partition int32, offset int64, reason string) {
	if offset >= 0 {
		o.log.Debugf("Dropping records of topic %v partition %v from offset %v: %v", topic, partition, offset, reason)
	}
}

//------------------------------------------------------------------------------

// tracker returns the tracker of a partition, if it is held and admit has
// built its tracker.
func (o *partitionOwnership[T]) tracker(topic string, partition int32) (tracker T, held bool) {
	o.mut.Lock()
	defer o.mut.Unlock()

	owned, exists := o.topics[topic][partition]
	if !exists || !owned.created {
		return tracker, false
	}
	return owned.tracker, true
}

// each calls fn with the tracker of every held partition that has one, in no
// particular order, until fn returns false. It holds mut meanwhile.
func (o *partitionOwnership[T]) each(fn func(tracker T) bool) {
	o.mut.Lock()
	defer o.mut.Unlock()

	for _, parts := range o.topics {
		for _, owned := range parts {
			if owned.created && !fn(owned.tracker) {
				return
			}
		}
	}
}

// eachTopic calls fn with every topic that has held partitions and how many,
// counting those that have no tracker yet.
func (o *partitionOwnership[T]) eachTopic(fn func(topic string, partitions int)) {
	o.mut.Lock()
	defer o.mut.Unlock()

	for topic, parts := range o.topics {
		fn(topic, len(parts))
	}
}

//------------------------------------------------------------------------------

// tracksFetchStarts reports whether an input needs the offset of the first
// record it fetched from each partition it holds. It does not when it has no
// consumer group, or reads a partition with no commit from its log start, as
// the brokers' lag is then right as it is.
func tracksFetchStarts(consumerGroup string, uncommittedFromLogStart bool) bool {
	return consumerGroup != "" && !uncommittedFromLogStart
}

// fetchStart returns the offset of the first record the input fetched from a
// partition since it was assigned, if fetch starts are kept, the partition is
// held and a record of it was fetched. It does not wait for admit.
func (o *partitionOwnership[T]) fetchStart(topic string, partition int32) (int64, bool) {
	o.fetchStartsMut.Lock()
	defer o.fetchStartsMut.Unlock()

	offset, exists := o.fetchStarts[partitionKey{topic, partition}]
	return offset, exists
}

// fetchStartFn returns fetchStart for a ConsumerLag, or nil when fetch starts
// are not kept.
func (o *partitionOwnership[T]) fetchStartFn() fetchStartFn {
	if !o.trackFetchStarts {
		return nil
	}
	return o.fetchStart
}
