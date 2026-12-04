// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

// subStreamReserve is the number of credits that only one sub-stream can use.
const subStreamReserve = 10

// mergeCredits holds one credit per update in the merge: from its poll until
// TryNext applies it, or for an event that order keeps, until order returns
// it.
//
// All sub-streams share a pool of maxPending credits, so that a busy
// collection can use all of it while the others are idle. With one budget
// per sub-stream instead, the memory of the merge would grow with each
// collection, and an even split would shrink the batches of a busy one.
//
// Each sub-stream also has a reserve that only it can use. The sub-stream
// that holds the merge back has no update in the merge while TryNext waits:
// its events are all released. So its reserve is free, and it can hand over
// the update that moves the merge, also when the others hold the whole pool.
// A pool without reserves would deadlock there.
type mergeCredits struct {
	pool chan struct{}
	// reserve[i] holds the credits sub-stream i took from its reserve.
	reserve []chan struct{}
}

func newMergeCredits(n, maxPending int) mergeCredits {
	c := mergeCredits{
		pool:    make(chan struct{}, maxPending),
		reserve: make([]chan struct{}, n),
	}
	for i := range c.reserve {
		c.reserve[i] = make(chan struct{}, min(subStreamReserve, maxPending))
	}
	return c
}

// acquire takes a credit for sub-stream i, from the pool if one is free, so
// that the reserve stays free for when sub-stream i holds the merge back. It
// returns false if stop closes first.
func (c mergeCredits) acquire(i int, stop <-chan struct{}) bool {
	select {
	case c.pool <- struct{}{}:
		return true
	default:
	}
	select {
	case c.pool <- struct{}{}:
	case c.reserve[i] <- struct{}{}:
	case <-stop:
		return false
	}
	return true
}

// release gives back a credit of sub-stream i, to its reserve first. The
// credits are alike, so this keeps the count of each right, and it frees the
// reserve first.
func (c mergeCredits) release(i int) {
	select {
	case <-c.reserve[i]:
	default:
		<-c.pool
	}
}
