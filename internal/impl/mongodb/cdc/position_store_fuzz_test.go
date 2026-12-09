// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// FuzzPositionStore plays a sequence of operations on a positionStore, over a
// cache whose writes can fail and whose entries can expire. The fuzzer picks
// the operations. The test has no second implementation of the store: after
// each operation it checks the rules that the callers of the store rely on.
//
//   - Order: each write of a token comes directly after a write of the
//     progress recorded for it, in the same operation. So the cache never
//     gets a token before its progress, and a cache with a TTL gets both
//     together.
//   - Epoch: a position with a superseded epoch changes nothing, in the store
//     or in the cache. A new epoch starts with no progress: the cache gets
//     only progress that was committed in the current epoch.
//   - Convergence: after a flush or a save with no error, the cache holds the
//     token and the progress of the store. After a flush, an entry that
//     expired since its last write can stay out: flush does not write an
//     unchanged position again.
//   - Breaker: only a commit with the current epoch resets the recovery
//     count. The count stops at its limit, and a refused recovery opens no
//     epoch.
//
// The test does not see a write that goes around the store, as Connect does
// when it clears a corrupt entry. It runs on one goroutine.
//
// CI runs only the seeds. To fuzz:
//
//	go test ./internal/impl/mongodb/cdc/ -run '^$' -fuzz FuzzPositionStore -fuzztime 5m
func FuzzPositionStore(f *testing.F) {
	// The arguments: deferWrites, then one operation for each byte.
	//
	// The writes of checkpoint_interval: 0, then the last save.
	f.Add(false, []byte{posCommitProgress, posCommit, posCommitProgress, posSave})
	// The periodic flusher, with a progress write that fails.
	f.Add(true, []byte{posCommitProgress, posFlush, posCommit, posFailProgress, posFlush, posFlush, posSave})
	// A token write that fails, then a new epoch before the next flush.
	f.Add(true, []byte{posCommitProgress, posFailToken, posFlush, posBeginLoaded, posCommit, posFlush})
	// A late acknowledgement after each kind of new epoch.
	f.Add(false, []byte{posCommit, posBegin, posCommitOldEpoch, posBeginRecovery, posCommitOldEpoch, posSnapshotStoreOldEpoch})
	// The snapshot ends, then the stream moves.
	f.Add(true, []byte{posSnapshotStore, posFlush, posCommitProgress, posFlush})
	// Recoveries up to the limit, a commit, then recoveries again.
	f.Add(false, []byte{posBeginRecovery, posClear, posBeginRecovery, posClear, posBeginRecovery, posCommit, posBeginRecovery, posClear})
	// A cache with a TTL loses the entries between two writes.
	f.Add(true, []byte{posCommitProgress, posFlush, posExpireToken, posExpireProgress, posFlush, posCommit, posFlush, posSave})
	// A clear, then the same token again.
	f.Add(true, []byte{posCommitProgress, posFlush, posClear, posFlush})
	// A token write that fails, then a flush with no new position.
	f.Add(true, []byte{posCommitProgress, posFailToken, posFlush, posFlush})
	// A recovery, then the snapshot that it starts ends.
	f.Add(false, []byte{posBeginRecovery, posClear, posSnapshotStore, posBeginRecovery})

	logger := service.MockResources().Logger()
	f.Fuzz(func(t *testing.T, deferWrites bool, ops []byte) {
		r := newPositionFuzzRun(t, logger, deferWrites)
		for _, op := range ops {
			r.step(op % posOps)
		}
	})
}

// The operations of FuzzPositionStore.
const (
	// posCommit commits a new token with the current epoch, and
	// posCommitProgress commits new progress with it.
	posCommit byte = iota
	posCommitProgress
	posCommitOldEpoch
	posFlush
	posSave
	posSnapshotStore
	posSnapshotStoreOldEpoch
	// posBegin opens an epoch with no token, and posBeginLoaded opens one
	// with the token in the cache, as a connect does.
	posBegin
	posBeginLoaded
	posBeginRecovery
	posClear
	// posFailToken and posFailProgress make the next write of that entry
	// fail.
	posFailToken
	posFailProgress
	// posExpireToken and posExpireProgress remove the entry, as a TTL does.
	posExpireToken
	posExpireProgress
	posOps
)

// positionFuzzRun plays the operations of FuzzPositionStore on one store.
type positionFuzzRun struct {
	t     *testing.T
	p     *positionStore
	cache *positionFuzzCache
	// epoch is the current epoch, and oldEpoch the one before it.
	epoch, oldEpoch uint64
	// seq numbers the positions, so that each token and each progress is
	// new.
	seq int
	// progress is the progress committed last in the current epoch, nil if
	// there is none. It is what the store must write before a token.
	progress []byte
	// recoveries is the recovery count that the store must have.
	recoveries int
}

func newPositionFuzzRun(t *testing.T, logger *service.Logger, deferWrites bool) *positionFuzzRun {
	cache := &positionFuzzCache{entries: map[string][]byte{}, failNext: map[string]bool{}, expired: map[string]bool{}}
	p := &positionStore{
		logger:       logger,
		tokens:       &checkpointCache{cacheEntry{resources: cache, cacheKey: posTokenKey}},
		progress:     &incStateCache{cacheEntry{resources: cache, cacheKey: posProgressKey}},
		deferWrites:  deferWrites,
		writeTimeout: defaultCheckpointWriteTimeout,
	}
	r := &positionFuzzRun{t: t, p: p, cache: cache}
	r.oldEpoch = p.beginTokenEpoch(nil)
	r.epoch = p.beginTokenEpoch(nil)
	return r
}

// next returns a token and progress that the run did not use before.
func (r *positionFuzzRun) next() (bson.Raw, []byte) {
	r.seq++
	return testToken(r.t, strconv.Itoa(r.seq)), fmt.Appendf(nil, `{"version":1,"seq":%d}`, r.seq)
}

func (r *positionFuzzRun) step(op byte) {
	t, p, ctx := r.t, r.p, r.t.Context()
	// A snapshot with every batch acknowledged.
	noAcksPending := checkpoint.NewCapped[streamPosition](1)
	firstWrite, failed := len(r.cache.writes), r.cache.failed

	switch op {
	case posCommit, posCommitProgress:
		token, progress := r.next()
		pos := streamPosition{token: token}
		if op == posCommitProgress {
			pos.incState = progress
			r.progress = progress
		}
		err := p.commitPosition(ctx, r.epoch, pos)
		r.recoveries = 0
		require.Equal(t, token, p.currentToken())
		if p.deferWrites {
			require.NoError(t, err)
			require.Len(t, r.cache.writes, firstWrite, "a flusher owns the writes")
			break
		}
		r.requireFailure(failed, err)
		if err == nil {
			r.requireStored(true)
		}

	case posCommitOldEpoch:
		token, progress := r.next()
		r.requireNoChange(func() {
			require.NoError(t, p.commitPosition(ctx, r.oldEpoch, streamPosition{token: token, incState: progress}))
		})

	case posFlush, posSave:
		var err error
		if op == posFlush {
			err = p.flush(ctx)
		} else {
			err = p.save(ctx)
		}
		r.requireFailure(failed, err)
		if err == nil {
			r.requireStored(op == posSave)
		}

	case posSnapshotStore:
		token, _ := r.next()
		require.True(t, p.storeSnapshotCheckpoint(ctx, r.epoch, noAcksPending, token))
		require.Equal(t, token, p.currentToken())
		if r.cache.failed == failed {
			r.requireStored(true)
		}

	case posSnapshotStoreOldEpoch:
		token, _ := r.next()
		r.requireNoChange(func() {
			require.True(t, p.storeSnapshotCheckpoint(ctx, r.oldEpoch, noAcksPending, token))
		})

	case posBegin, posBeginLoaded:
		var token bson.Raw
		if op == posBeginLoaded {
			token = r.cache.token(t, p)
		}
		epoch := p.beginTokenEpoch(token)
		require.Greater(t, epoch, r.epoch)
		r.oldEpoch, r.epoch, r.progress = r.epoch, epoch, nil
		require.Equal(t, token, p.currentToken())

	case posBeginRecovery:
		token := p.currentToken()
		recoveries, ok := p.beginRecoveryEpoch()
		r.recoveries = min(r.recoveries+1, maxConsecutiveUnresumableRecoveries)
		require.Equal(t, r.recoveries, recoveries)
		require.Equal(t, r.recoveries < maxConsecutiveUnresumableRecoveries, ok)
		if !ok {
			require.Equal(t, r.epoch, p.epoch, "a refused recovery opened an epoch")
			require.Equal(t, token, p.currentToken())
			break
		}
		require.Equal(t, r.epoch+1, p.epoch)
		r.oldEpoch, r.epoch, r.progress = r.epoch, p.epoch, nil
		require.Nil(t, p.currentToken())

	case posClear:
		p.clear(ctx)
		require.Empty(t, r.cache.entries)
		clear(r.cache.expired)

	case posFailToken:
		r.cache.failNext[posTokenKey] = true
	case posFailProgress:
		r.cache.failNext[posProgressKey] = true

	case posExpireToken:
		r.cache.expire(posTokenKey)
	case posExpireProgress:
		r.cache.expire(posProgressKey)
	}

	require.Equal(t, r.recoveries, p.recoveryCount(), "breaker")
	for i := firstWrite; i < len(r.cache.writes); i++ {
		if w := r.cache.writes[i]; w.key == posProgressKey {
			require.Equal(t, string(r.progress), w.value, "epoch: the progress written is not the progress of this epoch")
			continue
		}
		if r.progress == nil {
			continue
		}
		// Order: the progress is in the cache directly before each token.
		require.Greater(t, i, firstWrite, "order: a token was written with no write of its progress")
		require.Equal(t, positionFuzzWrite{key: posProgressKey, value: string(r.progress)}, r.cache.writes[i-1], "order")
	}
}

// requireFailure checks that the operation returned an error if, and only
// if, a cache write failed in it. failed is the count before the operation.
func (r *positionFuzzRun) requireFailure(failed int, err error) {
	r.t.Helper()
	if r.cache.failed > failed {
		require.Error(r.t, err, "a cache write failed and the operation did not report it")
		return
	}
	require.NoError(r.t, err)
}

// requireStored checks the Convergence rule after a write with no error.
// rewritten is true when the operation writes an unchanged position again,
// so that an entry that expired is also back.
func (r *positionFuzzRun) requireStored(rewritten bool) {
	r.t.Helper()
	token := r.p.currentToken()
	if token == nil {
		return
	}
	if rewritten || !r.cache.expired[posTokenKey] {
		require.Equal(r.t, token, r.cache.token(r.t, r.p), "convergence: the token")
	}
	if r.progress != nil && (rewritten || !r.cache.expired[posProgressKey]) {
		require.Equal(r.t, string(r.progress), string(r.cache.entries[posProgressKey]), "convergence: the progress")
	}
}

// requireNoChange checks the Epoch rule: op changes nothing in the store or
// in the cache.
func (r *positionFuzzRun) requireNoChange(op func()) {
	r.t.Helper()
	token, epoch := r.p.currentToken(), r.p.epoch
	entries, writes := maps.Clone(r.cache.entries), len(r.cache.writes)
	failNext := maps.Clone(r.cache.failNext)
	op()
	require.Equal(r.t, token, r.p.currentToken(), "epoch: the token of the store changed")
	require.Equal(r.t, epoch, r.p.epoch)
	require.Equal(r.t, entries, r.cache.entries, "epoch: the cache changed")
	require.Len(r.t, r.cache.writes, writes, "epoch: the cache got a write")
	require.Equal(r.t, failNext, r.cache.failNext)
}

// The cache keys of the two entries of a positionFuzzRun.
const (
	posTokenKey    = "token"
	posProgressKey = "progress"
)

// positionFuzzWrite is one write that the cache accepted.
type positionFuzzWrite struct{ key, value string }

// positionFuzzCache is the cache of a positionFuzzRun. It is the
// cacheAccessor of the two entries, and the service.Cache that they access.
type positionFuzzCache struct {
	entries map[string][]byte
	// writes is each Set that the cache accepted, in order.
	writes []positionFuzzWrite
	// failNext[key] makes the next Set of key fail, and failed counts the
	// Sets that failed.
	failNext map[string]bool
	failed   int
	// expired[key] is true from the time the entry expired until its next
	// Set.
	expired map[string]bool
}

func (c *positionFuzzCache) AccessCache(_ context.Context, _ string, fn func(service.Cache)) error {
	fn(c)
	return nil
}

func (c *positionFuzzCache) Get(_ context.Context, key string) ([]byte, error) {
	value, ok := c.entries[key]
	if !ok {
		return nil, service.ErrKeyNotFound
	}
	return value, nil
}

func (c *positionFuzzCache) Set(_ context.Context, key string, value []byte, _ *time.Duration) error {
	if c.failNext[key] {
		delete(c.failNext, key)
		c.failed++
		return errors.New("the cache write failed")
	}
	// The progress is the bytes of the caller. The token is its extended
	// JSON, which only token decodes.
	c.entries[key] = value
	c.writes = append(c.writes, positionFuzzWrite{key: key, value: string(value)})
	delete(c.expired, key)
	return nil
}

func (c *positionFuzzCache) Add(ctx context.Context, key string, value []byte, ttl *time.Duration) error {
	if _, ok := c.entries[key]; ok {
		return service.ErrKeyAlreadyExists
	}
	return c.Set(ctx, key, value, ttl)
}

func (c *positionFuzzCache) Delete(_ context.Context, key string) error {
	delete(c.entries, key)
	return nil
}

func (*positionFuzzCache) Close(context.Context) error { return nil }

// expire removes the entry of key, as its TTL does.
func (c *positionFuzzCache) expire(key string) {
	if _, ok := c.entries[key]; ok {
		delete(c.entries, key)
		c.expired[key] = true
	}
}

// token returns the token in the cache, as the store loads it.
func (*positionFuzzCache) token(t *testing.T, p *positionStore) bson.Raw {
	t.Helper()
	token, err := p.tokens.Load(t.Context())
	require.NoError(t, err)
	return token
}
