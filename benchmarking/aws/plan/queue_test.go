// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package plan

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestQueue(api S3API, now *time.Time, lanes int) *Queue {
	q := NewQueue(NewS3Objects(api, "bucket"), lanes)
	q.SetClock(func() time.Time { return *now })
	return q
}

func TestQueueFirstComeFirstServed(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()

	ok, err := q.Acquire(ctx, "holder", time.Hour) // someone already on the bench
	require.NoError(t, err)
	require.True(t, ok)

	for _, h := range []string{"early", "late"} {
		require.NoError(t, q.Join(ctx, h, 10*time.Minute, true))
		now = now.Add(time.Second)
	}
	pos, err := q.Position(ctx, "late")
	require.NoError(t, err)
	require.Equal(t, 2, pos)

	require.NoError(t, q.Release(ctx, "holder"))

	ok, err = q.Acquire(ctx, "late", time.Hour)
	require.NoError(t, err)
	require.False(t, ok, "late must not jump ahead of early")

	ok, err = q.Acquire(ctx, "early", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	pos, err = q.Position(ctx, "late")
	require.NoError(t, err)
	require.Equal(t, 1, pos, "early left the queue when it took the lane")
	require.Contains(t, string(api.objs["locks/shared-stack"]), `"holder":"early"`, "lane 0 is the old lock key")
}

func TestQueueHolderOutsideQueueStillBlocks(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	ctx := context.Background()
	// A run on the old code takes the lock without a ticket.
	ok, err := newTestLock(api, &now).Acquire(ctx, "old-code", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)

	q := newTestQueue(api, &now, 1)
	require.NoError(t, q.Join(ctx, "new", 10*time.Minute, true))
	ok, err = q.Acquire(ctx, "new", time.Hour)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestQueueExpiredTicketDropsOut(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	ok, err := q.Acquire(ctx, "holder", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, q.Join(ctx, "crashed", 5*time.Minute, true))
	now = now.Add(time.Second)
	require.NoError(t, q.Join(ctx, "alive", 5*time.Minute, true))
	pos, err := q.Position(ctx, "alive")
	require.NoError(t, err)
	require.Equal(t, 2, pos)

	// "alive" keeps refreshing; "crashed" stops.
	for range 3 {
		now = now.Add(2 * time.Minute)
		require.NoError(t, q.Join(ctx, "alive", 5*time.Minute, true))
	}
	pos, err = q.Position(ctx, "alive")
	require.NoError(t, err)
	require.Equal(t, 1, pos, "an expired ticket no longer counts")

	require.NoError(t, q.Release(ctx, "holder"))
	ok, err = q.Acquire(ctx, "alive", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestQueueRefreshKeepsPlace(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	ok, err := q.Acquire(ctx, "holder", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, q.Join(ctx, "a", 10*time.Minute, true))
	now = now.Add(time.Second)
	require.NoError(t, q.Join(ctx, "b", 10*time.Minute, true))
	now = now.Add(time.Minute)
	require.NoError(t, q.Join(ctx, "a", 10*time.Minute, true), "a refresh, not a new ticket")
	pos, err := q.Position(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, 1, pos)
}

func TestQueueLeave(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	require.NoError(t, q.Join(ctx, "a", 10*time.Minute, true))
	now = now.Add(time.Second)
	require.NoError(t, q.Join(ctx, "b", 10*time.Minute, true))
	require.NoError(t, q.Leave(ctx, "a"))
	pos, err := q.Position(ctx, "b")
	require.NoError(t, err)
	require.Equal(t, 1, pos)
	pos, err = q.Position(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, 0, pos, "0 means not waiting")
	require.NoError(t, q.Leave(ctx, "a"), "leaving twice is fine")
}

func TestQueueAcquireWithoutTicketWaitsBehindQueue(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	require.NoError(t, q.Join(ctx, "waiting", 10*time.Minute, true))
	ok, err := q.Acquire(ctx, "no-ticket", time.Hour)
	require.NoError(t, err)
	require.False(t, ok, "a caller that never joined goes behind everyone waiting")
	ok, err = q.Acquire(ctx, "waiting", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestQueueLanes(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := &Queue{objs: NewS3Objects(api, "bucket"), lanes: 2, now: func() time.Time { return now }} // past MaxLanes, for the test
	ctx := context.Background()
	for _, h := range []string{"a", "b", "c"} {
		require.NoError(t, q.Join(ctx, h, 10*time.Minute, true))
		now = now.Add(time.Second)
	}
	ok, err := q.Acquire(ctx, "b", time.Hour)
	require.NoError(t, err)
	require.True(t, ok, "2nd in line gets the 2nd free lane")
	ok, err = q.Acquire(ctx, "c", time.Hour)
	require.NoError(t, err)
	require.False(t, ok, "3rd in line waits: one lane left, and a is ahead")
	ok, err = q.Acquire(ctx, "a", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)

	st, err := q.State(ctx)
	require.NoError(t, err)
	require.Len(t, st.Lanes, 2)
	require.ElementsMatch(t, []string{"a", "b"}, []string{st.Lanes[0].Holder, st.Lanes[1].Holder})
	require.Equal(t, []Waiter{{Holder: "c", EnqueuedAt: time.Unix(1700000002, 0).UTC(), Position: 1, Ready: true}}, st.Waiting)

	require.NoError(t, q.Release(ctx, "b"))
	ok, err = q.Acquire(ctx, "c", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestQueueRejectsBadInput(t *testing.T) {
	q := NewQueue(NewS3Objects(newFakeS3(), "bucket"), 1)
	ctx := context.Background()
	require.Error(t, q.Join(ctx, "", time.Minute, true))
	require.Error(t, q.Join(ctx, "a/b", time.Minute, true), "holder becomes part of a key")
	require.Error(t, q.Join(ctx, "a", 0, true))
	_, err := q.Acquire(ctx, "a", 0)
	require.Error(t, err)
	require.Panics(t, func() { NewQueue(NewS3Objects(newFakeS3(), "bucket"), MaxLanes+1) })
	require.Panics(t, func() { NewQueue(NewS3Objects(newFakeS3(), "bucket"), 0) })
}

func TestQueueStateReportsHolderTimes(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	ok, err := q.Acquire(ctx, "soak-1", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	st, err := q.State(ctx)
	require.NoError(t, err)
	require.Equal(t, []Lane{{Lane: 0, Holder: "soak-1", AcquiredAt: now.UTC(), ExpiresAt: now.Add(time.Hour).UTC()}}, st.Lanes)
	require.Empty(t, st.Waiting)

	now = now.Add(2 * time.Hour)
	st, err = q.State(ctx)
	require.NoError(t, err)
	require.Equal(t, []Lane{{Lane: 0}}, st.Lanes, "an expired holder shows as a free lane")
}

func TestQueueSameHolderNeverGetsASecondLane(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	ok, err := q.Acquire(ctx, "soak-7", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = q.Acquire(ctx, "soak-7", time.Hour)
	require.NoError(t, err)
	require.False(t, ok, "a second job with the same holder id waits like anyone else")
}

// failingDeletes fails every delete under prefix, as a transient S3 error
// would.
type failingDeletes struct {
	Objects
	prefix string
}

func (f failingDeletes) Delete(ctx context.Context, key, etag string) error {
	if strings.HasPrefix(key, f.prefix) {
		return errors.New("s3: transient delete failure")
	}
	return f.Objects.Delete(ctx, key, etag)
}

func TestQueueAcquireSucceedsWhenLeavingTheLineFails(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := &Queue{objs: failingDeletes{Objects: NewS3Objects(api, "bucket"), prefix: QueueKeyPrefix}, lanes: 1, now: func() time.Time { return now }}
	ctx := context.Background()
	require.NoError(t, q.Join(ctx, "a", 5*time.Minute, true))
	ok, err := q.Acquire(ctx, "a", time.Hour)
	require.NoError(t, err, "the lane is held: a leftover ticket is not a failure")
	require.True(t, ok)
	require.Contains(t, string(api.objs["locks/shared-stack"]), `"holder":"a"`)

	now = now.Add(6 * time.Minute)
	pos, err := q.Position(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, 0, pos, "the leftover ticket expires on its own")
}

func TestQueueEarlyPlaceDoesNotBlockAFreeLane(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	// "building" joined early and is still building (or died); "polling"
	// joined later and is waiting for a lane.
	require.NoError(t, q.Join(ctx, "building", 90*time.Minute, false))
	now = now.Add(time.Second)
	require.NoError(t, q.Join(ctx, "polling", 5*time.Minute, true))
	pos, err := q.Position(ctx, "polling")
	require.NoError(t, err)
	require.Equal(t, 2, pos, "the early place still counts for the reported position")

	ok, err := q.Acquire(ctx, "polling", time.Hour)
	require.NoError(t, err)
	require.True(t, ok, "a run that is not polling yet does not hold up a free lane")

	pos, err = q.Position(ctx, "building")
	require.NoError(t, err)
	require.Equal(t, 1, pos, "it keeps its place for the next lane")
}

func TestQueueEarlyPlaceKeepsOrderOnceReady(t *testing.T) {
	api := newFakeS3()
	now := time.Unix(1700000000, 0)
	q := newTestQueue(api, &now, 1)
	ctx := context.Background()
	ok, err := q.Acquire(ctx, "holder", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, q.Join(ctx, "early", 90*time.Minute, false))
	now = now.Add(time.Second)
	require.NoError(t, q.Join(ctx, "late", 5*time.Minute, true))
	now = now.Add(time.Minute)
	require.NoError(t, q.Join(ctx, "early", 5*time.Minute, true), "early starts polling")
	require.NoError(t, q.Release(ctx, "holder"))
	ok, err = q.Acquire(ctx, "late", time.Hour)
	require.NoError(t, err)
	require.False(t, ok, "once polling, the early place is ahead")
	ok, err = q.Acquire(ctx, "early", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
}
