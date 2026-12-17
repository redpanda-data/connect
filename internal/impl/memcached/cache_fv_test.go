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

package memcached

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/cenkalti/backoff/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvBackOff is a back off that waits 300ms before each retry, for 2s.
func fvBackOff() *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = 300 * time.Millisecond
	b.RandomizationFactor = 0
	b.MaxElapsedTime = 2 * time.Second
	return b
}

// fvMemcachedServer is a memcached server that gives the reply of reply to
// each line that it reads.
func fvMemcachedServer(t *testing.T, reply func(line string) string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if _, err := io.WriteString(conn, reply(line)); err != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// TestFV_Finding_K228: a key that memcached cannot take (a space, a control
// character, more than 250 bytes) fails at once. A retry cannot change the
// key, and each retry waits for the back off.
func TestFV_Finding_K228(t *testing.T) {
	addr := fvMemcachedServer(t, func(string) string { return "ERROR\r\n" })
	c, err := newMemcachedCache([]string{addr}, "", time.Minute, fvBackOff())
	require.NoError(t, err)
	for _, key := range []string{"a b", "a\nb", strings.Repeat("k", 251)} {
		start := time.Now()
		_, err := c.Get(t.Context(), key)
		assert.ErrorIs(t, err, memcache.ErrMalformedKey)
		assert.Less(t, time.Since(start), 200*time.Millisecond, "get of %q retried", key)
		start = time.Now()
		assert.ErrorIs(t, c.Set(t.Context(), key, []byte("v"), nil), memcache.ErrMalformedKey)
		assert.Less(t, time.Since(start), 200*time.Millisecond, "set of %q retried", key)
	}
}

// TestFV_Finding_K227: a delete that memcached accepts ends the Delete. A
// second delete waits for the back off, and it can remove a value that
// another writer set in the meantime.
func TestFV_Finding_K227(t *testing.T) {
	var deletes atomic.Int32
	addr := fvMemcachedServer(t, func(line string) string {
		if !strings.HasPrefix(line, "delete ") {
			return "ERROR\r\n"
		}
		if deletes.Add(1) == 1 {
			return "DELETED\r\n"
		}
		return "NOT_FOUND\r\n"
	})
	c, err := newMemcachedCache([]string{addr}, "", time.Minute, fvBackOff())
	require.NoError(t, err)
	require.NoError(t, c.Delete(t.Context(), "k"))
	assert.Equal(t, int32(1), deletes.Load(), "an accepted delete was sent again")
}

// TestMemcachedMalformedKeyAddDelete shows that Add and Delete of a key that
// memcached cannot take fail at once, as Get and Set do.
func TestMemcachedMalformedKeyAddDelete(t *testing.T) {
	addr := fvMemcachedServer(t, func(string) string { return "ERROR\r\n" })
	c, err := newMemcachedCache([]string{addr}, "", time.Minute, fvBackOff())
	require.NoError(t, err)

	start := time.Now()
	require.ErrorIs(t, c.Add(t.Context(), "a b", []byte("v"), nil), memcache.ErrMalformedKey)
	assert.Less(t, time.Since(start), 200*time.Millisecond, "add retried")

	start = time.Now()
	require.ErrorIs(t, c.Delete(t.Context(), "a b"), memcache.ErrMalformedKey)
	assert.Less(t, time.Since(start), 200*time.Millisecond, "delete retried")
}

// TestMemcachedCallResultTable pins the result of callResult for each call
// and each error that it knows.
func TestMemcachedCallResultTable(t *testing.T) {
	netErr := errors.New("dial tcp 127.0.0.1:11211: connect: connection refused")
	for _, op := range []cacheOp{opGet, opSet, opAdd, opDelete} {
		res, done := callResult(op, nil)
		assert.True(t, done, "%v nil", op)
		assert.NoError(t, res, "%v nil", op)

		res, done = callResult(op, memcache.ErrMalformedKey)
		assert.True(t, done, "%v malformed key", op)
		assert.ErrorIs(t, res, memcache.ErrMalformedKey, "%v malformed key", op)

		res, done = callResult(op, netErr)
		assert.False(t, done, "%v network error", op)
		assert.ErrorIs(t, res, netErr, "%v network error", op)
	}

	for _, tc := range []struct {
		op   cacheOp
		err  error
		res  error
		done bool
	}{
		{op: opGet, err: memcache.ErrCacheMiss, res: service.ErrKeyNotFound, done: true},
		{op: opSet, err: memcache.ErrCacheMiss, res: memcache.ErrCacheMiss},
		{op: opAdd, err: memcache.ErrCacheMiss, res: memcache.ErrCacheMiss},
		{op: opDelete, err: memcache.ErrCacheMiss, res: nil, done: true},
		{op: opGet, err: memcache.ErrNotStored, res: memcache.ErrNotStored},
		{op: opSet, err: memcache.ErrNotStored, res: memcache.ErrNotStored},
		{op: opAdd, err: memcache.ErrNotStored, res: service.ErrKeyAlreadyExists, done: true},
		{op: opDelete, err: memcache.ErrNotStored, res: memcache.ErrNotStored},
	} {
		res, done := callResult(tc.op, tc.err)
		assert.Equal(t, tc.done, done, "%v %v", tc.op, tc.err)
		if tc.res == nil {
			assert.NoError(t, res, "%v %v", tc.op, tc.err)
		} else {
			assert.ErrorIs(t, res, tc.res, "%v %v", tc.op, tc.err)
		}
	}
}
