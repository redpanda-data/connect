// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package dynamodb

// Accessors that only tests use, kept out of the production build.

// TrackedShardCount returns the number of shards holding tracker state.
// Exported for testing.
func (b *RecordBatcher) TrackedShardCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.shards)
}

// PendingCheckpoints returns, per shard, the highest contiguous acked
// sequence that has not been persisted yet (what a Flush would write).
// Exported for testing and diagnostics.
func (b *RecordBatcher) PendingCheckpoints() map[string]CheckpointValue {
	b.mu.Lock()
	defer b.mu.Unlock()

	checkpoints := make(map[string]CheckpointValue, len(b.shards))
	for shardID, st := range b.shards {
		if st.hasUnpersistedFrontier() {
			checkpoints[shardID] = CheckpointValue{
				SequenceNumber:     st.frontier,
				ApproxCreationTime: st.frontierTime,
			}
		}
	}
	return checkpoints
}

// PendingCount returns the count of acked-but-not-persisted messages for a
// shard. Exported for testing.
func (b *RecordBatcher) PendingCount(shardID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.shards[shardID]; ok {
		return st.pending
	}
	return 0
}

// InFlightCount returns the total number of in-flight (tracked and reserved)
// messages. Exported for testing and diagnostics.
func (b *RecordBatcher) InFlightCount() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inFlightCountLocked()
}

// ShardInFlightCount returns the in-flight (tracked and reserved) message count
// for a specific shard. Exported for testing and diagnostics.
func (b *RecordBatcher) ShardInFlightCount(shardID string) int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.shardInFlightLocked(shardID)
}

// TrackedMessageCount returns the number of tracked messages. Exported for testing.
func (b *RecordBatcher) TrackedMessageCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.trackedMessages
}

// LastCheckpoint returns the highest contiguous acked sequence for a shard.
// Exported for testing.
func (b *RecordBatcher) LastCheckpoint(shardID string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.shards[shardID]; ok {
		return st.frontier
	}
	return ""
}

// LastCheckpointsCount returns the number of shards with an unpersisted
// frontier. Exported for testing.
func (b *RecordBatcher) LastCheckpointsCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, st := range b.shards {
		if st.hasUnpersistedFrontier() {
			n++
		}
	}
	return n
}

func (s *snapshotSequenceBuffer) Size() int {
	return int(s.totalCount.Load())
}
