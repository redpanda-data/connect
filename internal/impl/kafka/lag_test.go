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
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
)

type partLag struct {
	member string
	lag    int64
	err    error
	// uncommitted marks a partition the group has no commit for.
	uncommitted bool
	end         int64
}

func groupLags(lags map[string]map[int32]partLag) kadm.DescribedGroupLags {
	return groupLagsInState(groupStateStable, lags)
}

// groupLagsInState builds a described group lag whose members are every
// member named by a partition, plus "me", since a client that has joined is
// listed even when it holds no partitions.
func groupLagsInState(state string, lags map[string]map[int32]partLag) kadm.DescribedGroupLags {
	gl := kadm.GroupLag{}
	members := map[string]struct{}{"me": {}}
	for topic, parts := range lags {
		gl[topic] = map[int32]kadm.GroupMemberLag{}
		for p, pl := range parts {
			ml := kadm.GroupMemberLag{Topic: topic, Partition: p, Lag: pl.lag, Err: pl.err}
			if pl.uncommitted {
				ml.Commit.At = -1
			}
			ml.End.Offset = pl.end
			if pl.member != "" {
				ml.Member = &kadm.DescribedGroupMember{MemberID: pl.member}
				members[pl.member] = struct{}{}
			}
			gl[topic][p] = ml
		}
	}
	described := kadm.DescribedGroupLag{Group: "g", State: state, Lag: gl}
	for m := range members {
		described.Members = append(described.Members, kadm.DescribedGroupMember{MemberID: m})
	}
	return kadm.DescribedGroupLags{"g": described}
}

// fetching returns a fetcher that serves the given lag.
func fetching(lags kadm.DescribedGroupLags) groupLagFetcher {
	return func(context.Context) (kadm.DescribedGroupLags, error) { return lags, nil }
}

// gaugeRecorder records every value set on a gauge.
type gaugeRecorder struct {
	mut  sync.Mutex
	sets []int64
}

func (g *gaugeRecorder) Set(v int64, _ ...string) {
	g.mut.Lock()
	defer g.mut.Unlock()
	g.sets = append(g.sets, v)
}

func (g *gaugeRecorder) values() []int64 {
	g.mut.Lock()
	defer g.mut.Unlock()
	return slices.Clone(g.sets)
}

func newTestConsumerLag(t *testing.T, fetch groupLagFetcher) (*ConsumerLag, *gaugeRecorder) {
	t.Helper()
	return newTestConsumerLagFrom(t, fetch, true)
}

func newTestConsumerLagFrom(t *testing.T, fetch groupLagFetcher, uncommittedFromLogStart bool) (*ConsumerLag, *gaugeRecorder) {
	t.Helper()
	cl, pending, _ := newTestConsumerLagOwning(t, fetch, uncommittedFromLogStart)
	return cl, pending
}

// newTestOwnership returns the registry of an input in the consumer group "g".
func newTestOwnership(uncommittedFromLogStart bool) *partitionOwnership[struct{}] {
	return newPartitionOwnership(nil, false, tracksFetchStarts("g", uncommittedFromLogStart),
		func() struct{} { return struct{}{} }, func(context.Context, struct{}) {})
}

// fetched stands in for the poll loop handing over records it just polled
// from a partition, the first of which has the given offset.
func fetched(ownership *partitionOwnership[struct{}], topic string, partition int32, offset int64) bool {
	return ownership.admit(topic, partition, ownership.pollEpoch(), offset, func(struct{}) {})
}

func newTestConsumerLagOwning(t *testing.T, fetch groupLagFetcher, uncommittedFromLogStart bool) (*ConsumerLag, *gaugeRecorder, *partitionOwnership[struct{}]) {
	t.Helper()
	pending := &gaugeRecorder{}
	ownership := newTestOwnership(uncommittedFromLogStart)
	cl := newConsumerLag(fetch, func() string { return "me" }, service.MockResources().Logger(),
		&gaugeRecorder{}, pending, time.Hour, ownership.fetchStartFn())
	return cl, pending, ownership
}

func TestConsumerLagSnapshot(t *testing.T) {
	cl, pending := newTestConsumerLag(t, nil)
	assert.Zero(t, cl.Load("a", 0))

	cl.apply(groupLags(map[string]map[int32]partLag{
		"a": {0: {member: "me", lag: 5}, 1: {member: "me", lag: 7}, 2: {member: "other", lag: 100}},
		"b": {0: {member: "me", lag: -3}}, // franz-go reports a negative lag for an unknown offset
		"c": {0: {lag: 50}},               // a committed offset on a partition no member holds
	}), "me")
	assert.Equal(t, []int64{12}, pending.values(), "the pending gauge is this member's share")
	assert.Equal(t, int64(7), cl.Load("a", 1))
	assert.Equal(t, int64(100), cl.Load("a", 2), "per partition lag covers the whole group")
	assert.Zero(t, cl.Load("b", 0))

	// A partition that left the group drops out of the snapshot and its gauge
	// series is zeroed.
	gauge := cl.gauge.(*gaugeRecorder)
	before := len(gauge.values())
	cl.apply(groupLags(map[string]map[int32]partLag{"a": {0: {member: "me", lag: 2}}}), "me")
	assert.Equal(t, []int64{12, 2}, pending.values())
	assert.Zero(t, cl.Load("a", 1))
	assert.Len(t, gauge.values(), before+1+4, "one set for a/0 and four zeroes for the departed partitions")

	// An empty group is a known zero, not an unknown.
	cl.apply(kadm.DescribedGroupLags{}, "me")
	assert.Equal(t, []int64{12, 2, 0}, pending.values())
}

func TestConsumerLagErrorsKeepLastSnapshot(t *testing.T) {
	cl, pending := newTestConsumerLag(t, nil)
	cl.apply(groupLags(map[string]map[int32]partLag{"a": {0: {member: "me", lag: 9}}}), "me")

	// A describe error on the group leaves everything alone.
	bad := groupLags(map[string]map[int32]partLag{"a": {0: {member: "me", lag: 0}}})
	g := bad["g"]
	g.DescribeErr = errors.New("coordinator loading")
	bad["g"] = g
	cl.fetch = fetching(bad)
	cl.refresh(t.Context())
	assert.Equal(t, []int64{9}, pending.values())
	assert.Equal(t, int64(9), cl.Load("a", 0))
}

func TestConsumerLagPartitionErrors(t *testing.T) {
	cl, pending := newTestConsumerLag(t, nil)

	// An offset error on another member's partition, such as a committed
	// offset on a deleted topic, is left out and doesn't affect our total.
	cl.apply(groupLags(map[string]map[int32]partLag{
		"a":    {0: {member: "me", lag: 6}},
		"gone": {0: {member: "other", lag: -1, err: errors.New("unknown topic")}},
	}), "me")
	assert.Equal(t, []int64{6}, pending.values())
	assert.Zero(t, cl.Load("gone", 0))

	// On one of our own partitions it makes the total unknown, so the pending
	// gauge keeps its last value, while the other partitions' lag is still
	// refreshed.
	cl.apply(groupLags(map[string]map[int32]partLag{
		"a": {0: {member: "me", lag: 8}, 1: {member: "me", lag: -1, err: errors.New("list offsets")}},
	}), "me")
	assert.Equal(t, []int64{6}, pending.values())
	assert.Equal(t, int64(8), cl.Load("a", 0))
}

func TestConsumerLagUnknownWhileRebalancing(t *testing.T) {
	cl, pending := newTestConsumerLag(t, nil)

	cl.apply(groupLagsInState("PreparingRebalance", map[string]map[int32]partLag{
		"a": {0: {lag: 1000}},
	}), "me")
	assert.Empty(t, pending.values(), "no member holds assignments during a rebalance")
	assert.Equal(t, int64(1000), cl.Load("a", 0), "per partition lag is still published")

	// Before this client has joined it has no member ID.
	cl.apply(groupLags(map[string]map[int32]partLag{"a": {0: {member: "someone", lag: 5}}}), "")
	assert.Empty(t, pending.values())

	// A member ID the broker handed out before the join completed is not
	// among the group's members yet, so a stable group holding no partition
	// for it is not a known zero.
	notYetJoined := groupLags(map[string]map[int32]partLag{"a": {0: {member: "someone", lag: 5}}})
	g := notYetJoined["g"]
	g.Members = []kadm.DescribedGroupMember{{MemberID: "someone"}}
	notYetJoined["g"] = g
	cl.apply(notYetJoined, "me")
	assert.Empty(t, pending.values())

	// A member ID that changed between the fetch and the apply means the
	// described assignments are not ours any more.
	ids := []string{"me", "me2"}
	cl.memberID = func() string { id := ids[0]; ids = ids[1:]; return id }
	cl.fetch = fetching(groupLags(map[string]map[int32]partLag{"a": {0: {member: "me", lag: 5}}}))
	cl.refresh(t.Context())
	assert.Empty(t, pending.values())
}

func TestConsumerLagRefreshKeepsLastOnFetchError(t *testing.T) {
	var fail bool
	fetch := func(context.Context) (kadm.DescribedGroupLags, error) {
		if fail {
			return nil, errors.New("nope")
		}
		return groupLags(map[string]map[int32]partLag{"a": {0: {member: "me", lag: 9}}}), nil
	}
	cl, pending := newTestConsumerLag(t, fetch)

	cl.refresh(t.Context())
	assert.Equal(t, []int64{9}, pending.values())

	fail = true
	cl.refresh(t.Context())
	assert.Equal(t, []int64{9}, pending.values(), "a failed refresh changes nothing")
	assert.Equal(t, int64(9), cl.Load("a", 0))
}

func TestConsumerLagStartRefreshesImmediately(t *testing.T) {
	fetch := func(context.Context) (kadm.DescribedGroupLags, error) {
		return groupLags(map[string]map[int32]partLag{"a": {0: {member: "me", lag: 3}}}), nil
	}
	cl, pending := newTestConsumerLag(t, fetch) // an hour between periodic refreshes
	cl.Start()
	cl.Stop() // waits for the start-up refresh

	assert.Equal(t, []int64{3, 0}, pending.values(), "an immediate refresh, then Stop zeroes the gauge")
}

func TestConsumerLagUncommittedPartitions(t *testing.T) {
	// The brokers count a/0 from its log start at 0, and the end is 300.
	uncommitted := groupLags(map[string]map[int32]partLag{
		"a": {0: {member: "me", lag: 300, end: 300, uncommitted: true}, 1: {member: "me", lag: 4, end: 900}},
	})

	// Starting at the log start, that lag is what the input will read.
	parts := map[string][]int32{"a": {0, 1}}
	cl, pending, ownership := newTestConsumerLagOwning(t, nil, true)
	ownership.assign(parts)
	fetched(ownership, "a", 0, 290)
	cl.apply(uncommitted, "me")
	assert.Equal(t, []int64{304}, pending.values())

	// Starting anywhere else, the partition adds nothing before the input
	// fetched from it, then counts from the first record it fetched.
	cl, pending, ownership = newTestConsumerLagOwning(t, nil, false)
	ownership.assign(parts)
	cl.apply(uncommitted, "me")
	fetched(ownership, "a", 0, 290)
	fetched(ownership, "a", 0, 295)
	cl.apply(uncommitted, "me")
	assert.Equal(t, []int64{4, 14}, pending.values(), "the first fetched offset is the start")
	assert.Equal(t, int64(300), cl.Load("a", 0), "per partition lag is the brokers' lag")

	// A revoked partition starts afresh if it comes back without a commit.
	ownership.revoke(t.Context(), map[string][]int32{"a": {0}})
	ownership.assign(map[string][]int32{"a": {0}})
	cl.apply(uncommitted, "me")
	assert.Equal(t, []int64{4, 14, 4}, pending.values())

	// An idle uncommitted partition gained in a rebalance must not freeze the
	// total while the rest drains, and another member's partition is not ours.
	cl.apply(groupLags(map[string]map[int32]partLag{
		"a":     {0: {member: "me", lag: 300, end: 300, uncommitted: true}, 1: {member: "me", lag: 0, end: 904}},
		"other": {0: {member: "other", lag: 50, end: 50, uncommitted: true}},
	}), "me")
	assert.Equal(t, []int64{4, 14, 4, 0}, pending.values())

	// Once the partition has a commit the brokers' lag is used again.
	fetched(ownership, "a", 0, 290)
	cl.apply(groupLags(map[string]map[int32]partLag{
		"a": {0: {member: "me", lag: 2, end: 300}, 1: {member: "me", lag: 0, end: 904}},
	}), "me")
	assert.Equal(t, []int64{4, 14, 4, 0, 2}, pending.values())
}

func TestFetchStartsNotKeptWhenNotNeeded(t *testing.T) {
	assert.False(t, tracksFetchStarts("g", true), "reading from the log start")
	assert.False(t, tracksFetchStarts("", false), "no consumer group")
	assert.True(t, tracksFetchStarts("g", false))

	ownership := newTestOwnership(true)
	assert.Nil(t, ownership.fetchStartFn())
	ownership.assign(map[string][]int32{"a": {0}})
	assert.True(t, fetched(ownership, "a", 0, 1))
	_, ok := ownership.fetchStart("a", 0)
	assert.False(t, ok)
}

func TestFetchStartsIgnoreRecordsPolledBeforeRevoke(t *testing.T) {
	ownership := newTestOwnership(false)
	parts := map[string][]int32{"a": {0}}
	ownership.assign(parts)
	epoch := ownership.pollEpoch()

	// Revoked after the poll: the records set no start.
	ownership.revoke(t.Context(), parts)
	assert.False(t, ownership.admit("a", 0, epoch, 100, func(struct{}) {}), "not assigned")
	_, ok := ownership.fetchStart("a", 0)
	assert.False(t, ok, "a poll from before the revoke sets no start")

	// Assigned again after the poll: still none, as the input may resume
	// the partition somewhere else.
	ownership.assign(parts)
	assert.False(t, ownership.admit("a", 0, epoch, 100, func(struct{}) {}), "assigned again after the poll")
	_, ok = ownership.fetchStart("a", 0)
	assert.False(t, ok, "a poll from before the reassignment sets no start")

	assert.True(t, fetched(ownership, "a", 0, 200))
	v, ok := ownership.fetchStart("a", 0)
	assert.True(t, ok)
	assert.Equal(t, int64(200), v)
}

// TestFetchStartsOfPartitionsAssignedDuringPoll covers a poll that blocks
// across a rebalance and returns records of a partition assigned meanwhile.
// Their first offset is the partition's start, even though another partition
// was revoked during the same poll.
func TestFetchStartsOfPartitionsAssignedDuringPoll(t *testing.T) {
	ownership := newTestOwnership(false)
	ownership.assign(map[string][]int32{"a": {0}})

	// The poll starts here, and returns after the rebalance.
	ownership.revoke(t.Context(), map[string][]int32{"a": {0}})
	ownership.assign(map[string][]int32{"a": {1}})

	assert.True(t, fetched(ownership, "a", 1, 40))
	v, ok := ownership.fetchStart("a", 1)
	assert.True(t, ok, "records of the new assignment set its start")
	assert.Equal(t, int64(40), v)
}

func TestReadsUncommittedFromLogStart(t *testing.T) {
	spec := service.NewConfigSpec().Fields(FranzConsumerFields()...)
	for offset, want := range map[string]bool{"earliest": true, "latest": false, "committed": false, "timestamp\nstart_timestamp: 2026-12-07T10:00:00Z": false} {
		conf, err := spec.ParseYAML("topics: [ foo ]\nstart_offset: "+offset, nil)
		require.NoError(t, err)
		assert.Equal(t, want, readsUncommittedFromLogStart(conf), offset)
	}

	conf, err := service.NewConfigSpec().ParseYAML("{}", nil)
	require.NoError(t, err)
	assert.True(t, readsUncommittedFromLogStart(conf), "a config without the field keeps the default")
}

// TestReadersTakeStartOffset builds the redpanda (ordered and unordered) and
// kafka_franz readers the way their inputs do and checks they picked up
// start_offset.
func TestReadersTakeStartOffset(t *testing.T) {
	res := service.MockResources()
	noOpts := func() ([]kgo.Opt, error) { return nil, nil }
	uncommittedFromLogStart := func(r service.BatchInput) bool {
		switch r := r.(type) {
		case *FranzReaderOrdered:
			return r.uncommittedFromLogStart
		case *FranzReaderUnordered:
			return r.uncommittedFromLogStart
		}
		t.Fatalf("unexpected reader %T", r)
		return false
	}

	for _, unordered := range []bool{false, true} {
		for offset, want := range map[string]bool{"earliest": true, "latest": false, "committed": false, "timestamp\nstart_timestamp: 2026-12-07T10:00:00Z": false} {
			conf, err := redpandaInputConfig().ParseYAML(fmt.Sprintf(`
seed_brokers: [ localhost:9092 ]
topics: [ foo ]
consumer_group: g
start_offset: %s
unordered_processing:
  enabled: %t
`, offset, unordered), nil)
			require.NoError(t, err)
			r, err := NewFranzReaderToggledFromConfig(conf, res, noOpts)
			require.NoError(t, err)
			assert.Equal(t, want, uncommittedFromLogStart(r), "redpanda unordered=%t start_offset=%s", unordered, offset)
		}
	}

	for offset, want := range map[string]bool{"earliest": true, "latest": false, "committed": false, "timestamp\nstart_timestamp: 2026-12-07T10:00:00Z": false} {
		conf, err := franzKafkaInputConfig().ParseYAML(fmt.Sprintf(`
seed_brokers: [ localhost:9092 ]
topics: [ foo ]
consumer_group: g
start_offset: %s
`, offset), nil)
		require.NoError(t, err)
		r, err := NewFranzReaderUnorderedFromConfig(conf, res)
		require.NoError(t, err)
		assert.Equal(t, want, uncommittedFromLogStart(r), "kafka_franz start_offset=%s", offset)
	}
}
