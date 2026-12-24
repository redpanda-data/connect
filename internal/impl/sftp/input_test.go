// Copyright 2024 Redpanda Data, Inc.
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

package sftp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// newTestSFTPReader returns an sftp input that reads paths, or "*.txt" when
// no paths are given, from srv.
func newTestSFTPReader(t *testing.T, srv *testSFTPServer, watcher bool, paths ...string) *sftpReader {
	t.Helper()

	if len(paths) == 0 {
		paths = []string{"*.txt"}
	}
	var pathsConf strings.Builder
	for _, p := range paths {
		fmt.Fprintf(&pathsConf, "  - %q\n", p)
	}

	conf := fmt.Sprintf(`
address: %s
paths:
%scredentials:
  username: blobfish
  password: secret
  host_public_key: %s
scanner:
  to_the_end: {}
watcher:
  enabled: %t
  minimum_age: 0s
  poll_interval: 50ms
  cache: files_memory
`, srv.address, pathsConf.String(), srv.hostKey, watcher)

	parsed, err := sftpInputSpec().ParseYAML(conf, nil)
	require.NoError(t, err)
	r, err := newSFTPReaderFromParsed(parsed, service.MockResources(service.MockResourcesOptAddCache("files_memory")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	return r
}

// readUnacked reads one single-message batch the way benthos drives an
// input: on service.ErrNotConnected it reconnects and reads again. It returns
// the error of the last attempt, and the ack function of the batch.
func readUnacked(ctx context.Context, r *sftpReader) (string, service.AckFunc, error) {
	var err error
	for range 3 {
		var batch service.MessageBatch
		var ackFn service.AckFunc
		batch, ackFn, err = r.ReadBatch(ctx)
		if errors.Is(err, service.ErrNotConnected) {
			if err = r.Connect(ctx); err != nil {
				return "", nil, err
			}
			continue
		}
		if err != nil {
			return "", nil, err
		}
		if len(batch) != 1 {
			return "", nil, fmt.Errorf("expected a batch of 1 message, got %d", len(batch))
		}
		content, err := batch[0].AsBytes()
		if err != nil {
			return "", nil, err
		}
		return string(content), ackFn, nil
	}
	return "", nil, err
}

// readLikeInput reads and acks one single-message batch, as readUnacked.
func readLikeInput(ctx context.Context, r *sftpReader) (string, error) {
	content, ackFn, err := readUnacked(ctx, r)
	if err != nil {
		return "", err
	}
	return content, ackFn(ctx, nil)
}

// connectLikeInput connects the way benthos does: it retries a failed
// Connect.
func connectLikeInput(t *testing.T, r *sftpReader) {
	t.Helper()

	var err error
	for range 3 {
		if err = r.Connect(t.Context()); err == nil {
			return
		}
	}
	require.NoError(t, err)
}

// waitForSSHClose waits until the reader has seen its connection close, as
// happens when the server drops an idle connection.
func waitForSSHClose(t *testing.T, r *sftpReader) {
	t.Helper()

	r.stateLock.Lock()
	closed := r.sshClosed
	r.stateLock.Unlock()
	require.Eventually(t, func() bool { return isClosed(closed) }, 5*time.Second, 10*time.Millisecond)
}

// After the SFTP server dropped the connection, the input never reconnected:
// it kept the dead SSH client, so static paths not read yet were skipped as
// unopenable and the watcher logged "Failed to acquire SFTP client" on every
// poll forever.
func TestSFTPInputReconnectsAfterConnectionDrop(t *testing.T) {
	for _, watcher := range []bool{false, true} {
		for _, waitForClose := range []bool{true, false} {
			t.Run(fmt.Sprintf("watcher=%t/wait_for_close=%t", watcher, waitForClose), func(t *testing.T) {
				srv := startTestSFTPServer(t)
				want := map[string]bool{"a": true, "b": true, "c": true}
				for name := range want {
					srv.writeFile(t, name+".txt", name)
				}

				r := newTestSFTPReader(t, srv, watcher)
				ctx := t.Context()
				require.NoError(t, r.Connect(ctx))

				got := map[string]int{}
				// The file being read when the connection drops may be read
				// again after reconnecting.
				first, err := readLikeInput(ctx, r)
				require.NoError(t, err)
				got[first]++

				srv.dropConnections()
				if waitForClose {
					waitForSSHClose(t, r)
				}

				// Read until every file has been seen. A read may fail while
				// the reader finds out the connection is gone, but it must
				// not stick.
				for i := 0; len(got) < len(want); i++ {
					require.Less(t, i, 10, "reads never recovered after the connection dropped, got %v", got)

					readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
					content, err := readLikeInput(readCtx, r)
					cancel()
					if errors.Is(err, service.ErrEndOfInput) {
						require.Fail(t, "input ended without reading every file", "got %v", got)
					}
					if err == nil {
						got[content]++
					}
				}

				for name := range want {
					assert.Positive(t, got[name], "file %s was never read", name)
				}
				if !watcher {
					// Reconnecting must not expand the static paths again
					// and read the remaining files twice.
					_, err := readLikeInput(ctx, r)
					require.ErrorIs(t, err, service.ErrEndOfInput)
					for name, n := range got {
						if name != first {
							assert.Equal(t, 1, n, "file %s read more than once", name)
						}
					}
				}
			})
		}
	}
}

// A connection lost while the first Connect expanded the static paths used to
// leave the paths not expanded yet unread: Connect reported success, and
// reconnecting does not expand the paths again.
func TestSFTPInputStaticPathsConnectionDropWhileExpanding(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "a")
	srv.writeFile(t, "b.txt", "b")

	// Each path is expanded with one directory listing. Drop the connection
	// at the second one, on the first connection only.
	var openDirs atomic.Int32
	srv.setHooks(testSFTPServerHooks{onPacket: func(conn int, packetType byte) {
		if conn == 0 && packetType == sftpPacketOpenDir && openDirs.Add(1) == 2 {
			srv.dropConnections()
		}
	}})

	r := newTestSFTPReader(t, srv, false, "a*.txt", "b*.txt")
	connectLikeInput(t, r)

	ctx := t.Context()
	got := map[string]int{}
	for {
		content, err := readLikeInput(ctx, r)
		if errors.Is(err, service.ErrEndOfInput) {
			break
		}
		require.NoError(t, err)
		got[content]++
	}
	assert.Equal(t, map[string]int{"a": 1, "b": 1}, got)
}

// When the SSH connection was up but could not open SFTP sessions (e.g. the
// server's per-connection session limit was used up), the input retried on
// that connection forever instead of starting on a fresh one.
func TestSFTPInputReconnectsWhenSFTPSessionsAreRefused(t *testing.T) {
	for _, watcher := range []bool{false, true} {
		t.Run(fmt.Sprintf("watcher=%t", watcher), func(t *testing.T) {
			srv := startTestSFTPServer(t)
			srv.writeFile(t, "a.txt", "a")
			srv.writeFile(t, "b.txt", "b")

			// The first connection works. The second one, made after the
			// first is dropped, refuses every SFTP session.
			srv.setHooks(testSFTPServerHooks{refuseSFTP: func(conn int) bool { return conn == 1 }})

			r := newTestSFTPReader(t, srv, watcher)
			connectLikeInput(t, r)
			srv.dropConnections()
			waitForSSHClose(t, r)

			ctx := t.Context()
			got := map[string]int{}
			for i := 0; len(got) < 2; i++ {
				require.Less(t, i, 10, "reads never recovered from the refused SFTP sessions, got %v", got)

				readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				content, err := readLikeInput(readCtx, r)
				cancel()
				require.NotErrorIs(t, err, service.ErrEndOfInput, "input ended without reading every file, got %v", got)
				if err == nil {
					got[content]++
				}
			}
			assert.Equal(t, map[string]int{"a": 1, "b": 1}, got)
		})
	}
}

// A connection lost during the watcher's first poll leaves the next poll a
// first poll, which queues every path with a pending marker. That used to
// include the paths the interrupted poll had queued, so a file still being
// processed was read a second time.
func TestSFTPInputWatcherConnectionDropDuringFirstPoll(t *testing.T) {
	srv := startTestSFTPServer(t)
	for _, name := range []string{"a", "b", "c"} {
		srv.writeFile(t, name+".txt", name)
	}

	// The first poll's glob stats the directory, then the poll stats each
	// file it finds. Drop the connection at the fourth stat, after two files
	// are queued.
	var stats atomic.Int32
	srv.setHooks(testSFTPServerHooks{onPacket: func(conn int, packetType byte) {
		if conn == 0 && packetType == sftpPacketStat && stats.Add(1) == 4 {
			srv.dropConnections()
		}
	}})

	r := newTestSFTPReader(t, srv, true)
	connectLikeInput(t, r)
	ctx := t.Context()

	got := map[string]int{}
	// The two files queued before the drop. The second is not acked yet when
	// the next poll runs, as when the pipeline is still processing it.
	first, err := readLikeInput(ctx, r)
	require.NoError(t, err)
	got[first]++
	second, ackSecond, err := readUnacked(ctx, r)
	require.NoError(t, err)
	got[second]++

	// The next poll finds the third file. Then nothing is left to read.
	for {
		readCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		content, err := readLikeInput(readCtx, r)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			break
		}
		require.NoError(t, err)
		got[content]++
		require.LessOrEqual(t, len(got)+got[second], 4, "a file was read more than once: %v", got)
	}
	require.NoError(t, ackSecond(ctx, nil))
	assert.Equal(t, map[string]int{"a": 1, "b": 1, "c": 1}, got)
}

// A server that accepts SSH but always refuses SFTP sessions must fail
// Connect, so that benthos backs off between attempts. If Connect succeeded,
// every read would fail with service.ErrNotConnected, and benthos would redial
// after only 100ms, forever.
func TestSFTPInputConnectFailsWhenSFTPSessionsAreRefused(t *testing.T) {
	for _, watcher := range []bool{false, true} {
		t.Run(fmt.Sprintf("watcher=%t", watcher), func(t *testing.T) {
			srv := startTestSFTPServer(t)
			srv.writeFile(t, "a.txt", "a")

			// The first connection works, and every later one refuses SFTP
			// sessions.
			srv.setHooks(testSFTPServerHooks{refuseSFTP: func(conn int) bool { return conn > 0 }})

			r := newTestSFTPReader(t, srv, watcher)
			connectLikeInput(t, r)
			srv.dropConnections()
			waitForSSHClose(t, r)

			ctx := t.Context()
			_, _, err := r.ReadBatch(ctx)
			require.ErrorIs(t, err, service.ErrNotConnected)
			for range 3 {
				require.Error(t, r.Connect(ctx))
			}
		})
	}
}
