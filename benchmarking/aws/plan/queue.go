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
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// MaxLanes is how many runs may use the bench at once. It stays 1 until
// each run gets its own isolated stack: today every run shares one stack
// (one Terraform state, fixed resource names, one Snowflake warehouse), and
// secret isolation depends on a single holder.
const MaxLanes = 1

// QueueKeyPrefix holds one ticket per waiting run:
// locks/queue/<enqueued unix nanos, 20 digits>-<holder>. Keys sort in
// arrival order.
const QueueKeyPrefix = "locks/queue/"

var holderPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

// Queue hands the bench's lanes to waiting runs first come, first served.
// A run can join early, before it is ready to use a lane (a Bench Bot run
// joins at approval, then builds and lints for several minutes): that place
// counts for the order, but a run that is not ready never holds up a free
// lane. Once ready, a run refreshes its ticket every poll (a ticket that is
// not refreshed expires, so a crashed waiter drops out) and takes a lane
// only when it is within the first free-lane-count ready runs in line. Lane
// 0 is StackLockKey, so a holder that took the lock without a ticket still
// blocks the queue.
type Queue struct {
	objs  Objects
	lanes int
	now   func() time.Time
}

// NewQueue returns a queue over objs with lanes lanes. It panics unless
// 1 <= lanes <= MaxLanes.
func NewQueue(objs Objects, lanes int) *Queue {
	if lanes < 1 || lanes > MaxLanes {
		panic(fmt.Sprintf("queue lanes %d outside 1..%d", lanes, MaxLanes))
	}
	return &Queue{objs: objs, lanes: lanes, now: time.Now}
}

// SetClock replaces the queue's clock; for tests.
func (q *Queue) SetClock(now func() time.Time) { q.now = now }

// Lane is one bench lane. Holder is empty when the lane is free (or its
// holder's lock has expired). AcquiredAt is zero for a lock taken by code
// that did not record it.
type Lane struct {
	Lane       int       `json:"lane"`
	Holder     string    `json:"holder,omitempty"`
	AcquiredAt time.Time `json:"acquired_at,omitzero"`
	ExpiresAt  time.Time `json:"expires_at,omitzero"`
}

// Waiter is one run in line; Position counts from 1 over every waiter.
// Ready is false for a run that joined early and is not yet waiting for a
// lane.
type Waiter struct {
	Holder     string    `json:"holder"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	Position   int       `json:"position"`
	Ready      bool      `json:"ready"`
}

// QueueState is who is on the bench and who is waiting, in order.
type QueueState struct {
	Lanes   []Lane   `json:"lanes"`
	Waiting []Waiter `json:"waiting"`
}

type ticketBody struct {
	Holder     string    `json:"holder"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Ready      bool      `json:"ready,omitempty"`
}

func laneKey(i int) string {
	if i == 0 {
		return StackLockKey
	}
	return StackLockKey + "-" + strconv.Itoa(i)
}

func (q *Queue) lane(i int) *objectLock {
	return &objectLock{objs: q.objs, now: q.now, key: laneKey(i)}
}

// ValidHolder reports whether holder can name a lock holder and a ticket.
func ValidHolder(holder string) bool { return holderPattern.MatchString(holder) }

func checkHolder(holder string) error {
	if !holderPattern.MatchString(holder) {
		return fmt.Errorf("queue holder %q must be 1-128 letters, digits, '.', '_' or '-'", holder)
	}
	return nil
}

// ticketHolder parses a ticket key; ok is false for a key that is not one.
func ticketHolder(key string) (holder string, ok bool) {
	ts, holder, ok := strings.Cut(strings.TrimPrefix(key, QueueKeyPrefix), "-")
	if !ok || len(ts) != 20 || strings.Trim(ts, "0123456789") != "" || holder == "" {
		return "", false
	}
	return holder, true
}

func (q *Queue) ticketKeys(ctx context.Context, holder string) ([]string, error) {
	keys, err := q.objs.List(ctx, QueueKeyPrefix)
	if err != nil {
		return nil, fmt.Errorf("listing the bench queue: %w", err)
	}
	var out []string
	for _, k := range keys {
		if h, ok := ticketHolder(k); ok && h == holder {
			out = append(out, k)
		}
	}
	return out, nil
}

// Join puts holder in line, or refreshes its ticket for another ttl while
// keeping its place. ready marks the run as waiting for a lane; once set it
// stays set.
func (q *Queue) Join(ctx context.Context, holder string, ttl time.Duration, ready bool) error {
	if err := checkHolder(holder); err != nil {
		return err
	}
	if ttl <= 0 {
		return errors.New("queue ticket ttl must be positive")
	}
	keys, err := q.ticketKeys(ctx, holder)
	if err != nil {
		return err
	}
	now := q.now().UTC()
	for _, k := range keys {
		raw, etag, err := q.objs.Get(ctx, k)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("reading queue ticket: %w", err)
		}
		var t ticketBody
		if err := json.Unmarshal(raw, &t); err != nil {
			continue
		}
		t.ExpiresAt = now.Add(ttl)
		t.Ready = t.Ready || ready
		body, err := json.Marshal(t)
		if err != nil {
			return err
		}
		switch err := q.objs.Replace(ctx, k, body, etag); {
		case err == nil:
			return nil
		case errors.Is(err, ErrConflict):
			continue // removed as expired meanwhile: take a new place below
		default:
			return fmt.Errorf("refreshing queue ticket: %w", err)
		}
	}
	body, err := json.Marshal(ticketBody{Holder: holder, EnqueuedAt: now, ExpiresAt: now.Add(ttl), Ready: ready})
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s%020d-%s", QueueKeyPrefix, now.UnixNano(), holder)
	if err := q.objs.Create(ctx, key, body); err != nil && !errors.Is(err, ErrConflict) {
		return fmt.Errorf("joining the bench queue: %w", err)
	}
	return nil
}

// Leave takes holder out of line. Not being in line is not an error.
func (q *Queue) Leave(ctx context.Context, holder string) error {
	if err := checkHolder(holder); err != nil {
		return err
	}
	keys, err := q.ticketKeys(ctx, holder)
	if err != nil {
		return err
	}
	for _, k := range keys {
		_, etag, err := q.objs.Get(ctx, k)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("reading queue ticket: %w", err)
		}
		if err := q.objs.Delete(ctx, k, etag); err != nil && !errors.Is(err, ErrConflict) {
			return fmt.Errorf("leaving the bench queue: %w", err)
		}
	}
	return nil
}

// State reports the lanes and the live tickets in arrival order. Expired
// tickets are left out and deleted on the way.
func (q *Queue) State(ctx context.Context) (QueueState, error) {
	now := q.now()
	st := QueueState{Lanes: make([]Lane, 0, q.lanes), Waiting: []Waiter{}}
	for i := range q.lanes {
		ln := Lane{Lane: i}
		raw, _, err := q.objs.Get(ctx, laneKey(i))
		switch {
		case errors.Is(err, ErrNotFound):
		case err != nil:
			return QueueState{}, fmt.Errorf("reading bench lane %d: %w", i, err)
		default:
			var b lockBody
			if err := json.Unmarshal(raw, &b); err != nil {
				return QueueState{}, fmt.Errorf("parsing bench lane %d: %w", i, err)
			}
			if now.Before(b.ExpiresAt) {
				ln.Holder, ln.AcquiredAt, ln.ExpiresAt = b.Holder, b.AcquiredAt.UTC(), b.ExpiresAt.UTC()
			}
		}
		st.Lanes = append(st.Lanes, ln)
	}

	keys, err := q.objs.List(ctx, QueueKeyPrefix)
	if err != nil {
		return QueueState{}, fmt.Errorf("listing the bench queue: %w", err)
	}
	sort.Strings(keys)
	seen := map[string]bool{}
	for _, k := range keys {
		holder, ok := ticketHolder(k)
		if !ok || seen[holder] {
			continue
		}
		raw, etag, err := q.objs.Get(ctx, k)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return QueueState{}, fmt.Errorf("reading queue ticket: %w", err)
		}
		var t ticketBody
		if err := json.Unmarshal(raw, &t); err != nil || !now.Before(t.ExpiresAt) {
			_ = q.objs.Delete(ctx, k, etag) // best effort: an expired waiter drops out
			continue
		}
		seen[holder] = true
		st.Waiting = append(st.Waiting, Waiter{Holder: holder, EnqueuedAt: t.EnqueuedAt.UTC(), Position: len(st.Waiting) + 1, Ready: t.Ready})
	}
	return st, nil
}

// Position is holder's place in line, from 1, or 0 when it is not waiting.
func (q *Queue) Position(ctx context.Context, holder string) (int, error) {
	st, err := q.State(ctx)
	if err != nil {
		return 0, err
	}
	for _, w := range st.Waiting {
		if w.Holder == holder {
			return w.Position, nil
		}
	}
	return 0, nil
}

// Acquire takes a lane for ttl when holder is within the first
// free-lane-count ready runs in line, and then leaves the line (best
// effort). A holder with no ticket counts as last in line; runs that are
// not ready are skipped. It returns false, with no error, when it
// is not holder's turn or another run won the free lane.
func (q *Queue) Acquire(ctx context.Context, holder string, ttl time.Duration) (bool, error) {
	if err := checkHolder(holder); err != nil {
		return false, err
	}
	if ttl <= 0 {
		return false, errors.New("lock ttl must be positive")
	}
	st, err := q.State(ctx)
	if err != nil {
		return false, err
	}
	// holder's place among the ready runs; without a ticket, after them.
	pos, ahead := 0, 0
	for _, w := range st.Waiting {
		if w.Holder == holder {
			pos = ahead + 1
			break
		}
		if w.Ready {
			ahead++
		}
	}
	if pos == 0 {
		pos = ahead + 1
	}
	var free []int
	// A lane holder already has is not free, even for holder: two runs
	// sharing a holder id (a soak's matrix jobs) must not share the stack.
	for _, ln := range st.Lanes {
		if ln.Holder == "" {
			free = append(free, ln.Lane)
		}
	}
	if pos > len(free) {
		return false, nil
	}
	for _, i := range free {
		ok, err := q.lane(i).Acquire(ctx, holder, ttl)
		if err != nil {
			return false, err
		}
		if ok {
			// The lane is held, so this acquire succeeded whatever happens to
			// the ticket: a ticket left behind by a failed Leave expires
			// within its ttl and State deletes it. Reporting the error would
			// make the caller give up a lane it holds.
			_ = q.Leave(ctx, holder)
			return true, nil
		}
	}
	return false, nil
}

// Release frees any lane holder holds and takes it out of line.
func (q *Queue) Release(ctx context.Context, holder string) error {
	for i := range q.lanes {
		if err := q.lane(i).Release(ctx, holder); err != nil {
			return err
		}
	}
	return q.Leave(ctx, holder)
}
