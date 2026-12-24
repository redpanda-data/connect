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

package sftp

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// newTestSFTPServer starts an SSH server on a local port that serves the SFTP
// subsystem from handlers. It returns the address and the host public key.
func newTestSFTPServer(t *testing.T, handlers sftp.Handlers) (addr, hostKey string) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(priv)
	require.NoError(t, err)
	conf := &ssh.ServerConfig{
		PasswordCallback: func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) { return nil, nil },
	}
	conf.AddHostKey(signer)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveTestSSHConn(conn, conf, handlers)
		}
	}()
	return ln.Addr().String(), string(ssh.MarshalAuthorizedKey(signer.PublicKey()))
}

func serveTestSSHConn(conn net.Conn, conf *ssh.ServerConfig, handlers sftp.Handlers) {
	_, chans, reqs, err := ssh.NewServerConn(conn, conf)
	if err != nil {
		return
	}
	go ssh.DiscardRequests(reqs)
	for newCh := range chans {
		ch, chReqs, err := newCh.Accept()
		if err != nil {
			return
		}
		go func() {
			for req := range chReqs {
				// The payload is the subsystem name as an SSH string.
				ok := req.Type == "subsystem" && len(req.Payload) > 4 && string(req.Payload[4:]) == "sftp"
				_ = req.Reply(ok, nil)
				if ok {
					go func() {
						_ = sftp.NewRequestServer(ch, handlers).Serve()
						_ = ch.Close()
					}()
				}
			}
		}()
	}
}

// watchedPut is an SFTP file writer that calls check after each open for
// write and before each write request, so the test sees each state of the
// file system that a reader can see.
type watchedPut struct {
	sftp.FileWriter
	check func()
}

func (p watchedPut) Filewrite(r *sftp.Request) (io.WriterAt, error) {
	w, err := p.FileWriter.Filewrite(r)
	if err != nil {
		return nil, err
	}
	p.check()
	return watchedWriterAt{w, p.check}, nil
}

type watchedWriterAt struct {
	io.WriterAt
	check func()
}

func (w watchedWriterAt) WriteAt(b []byte, off int64) (int, error) {
	w.check()
	return w.WriterAt.WriteAt(b, off)
}

// readMemFile reads path from the in-memory file system of h. It returns errors
// and does not call t.FailNow, so code on any goroutine can call it.
func readMemFile(h sftp.Handlers, path string) (content string, exists bool, err error) {
	req := sftp.NewRequest("Get", path)
	req.Flags = 1 // SSH_FXF_READ
	r, err := h.FileGet.Fileread(req)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	buf := make([]byte, 64)
	n, err := r.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", true, err
	}
	return string(buf[:n]), true, nil
}

// newTestSFTPWriter returns a connected sftp output that writes to path on the
// server at addr. extraConf holds more config fields, one per line.
func newTestSFTPWriter(t *testing.T, addr, hostKey, path, extraConf string) *sftpWriter {
	t.Helper()
	parsed, err := sftpOutputSpec().ParseYAML(fmt.Sprintf(`
address: %s
path: %s
credentials:
  username: user
  password: pass
  host_public_key: %q
%s
`, addr, path, hostKey, extraConf), nil)
	require.NoError(t, err)
	w, err := newWriterFromParsed(parsed, service.MockResources())
	require.NoError(t, err)
	require.NoError(t, w.Connect(t.Context()))
	t.Cleanup(func() { require.NoError(t, w.Close(context.Background())) })
	return w
}

func TestSFTPOutputSamePathWrites(t *testing.T) {
	tests := []struct {
		name  string
		codec string
		want  string
	}{
		{
			name:  "all-bytes replaces the file",
			codec: "all-bytes",
			want:  "wo",
		},
		{
			name:  "lines appends to the file",
			codec: "lines",
			want:  "hello\nwo\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const path = "/upload/a.txt"
			mem := sftp.InMemHandler()
			addr, hostKey := newTestSFTPServer(t, mem)
			w := newTestSFTPWriter(t, addr, hostKey, path, "codec: "+tt.codec)

			require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("hello"))))
			// The second message is shorter, so a file that is overwritten
			// without O_TRUNC keeps the end of the first message.
			require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("wo"))))

			content, ok, err := readMemFile(mem, path)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, tt.want, content)
		})
	}
}

// writeLikeOutput writes msg the way benthos drives an output: on
// service.ErrNotConnected it reconnects and retries. It returns the error of
// the last attempt.
func writeLikeOutput(ctx context.Context, w *sftpWriter, msg *service.Message) error {
	var err error
	for range 3 {
		if err = w.Write(ctx, msg); !errors.Is(err, service.ErrNotConnected) {
			return err
		}
		if err = w.Connect(ctx); err != nil {
			return err
		}
	}
	return err
}

// After the SFTP server drops the connection, writes used to fail forever with
// "creating SFTP client: EOF" because the writer kept the dead SSH client and
// never reconnected.
func TestSFTPOutputReconnectsAfterConnectionDrop(t *testing.T) {
	tests := []struct {
		name string
		// waitForClose waits until the writer has seen the connection close
		// before writing, as happens when the server drops an idle
		// connection. Otherwise the write races the close, as when the
		// connection fails while a write is starting.
		waitForClose bool
	}{
		{name: "connection closed while idle", waitForClose: true},
		{name: "connection closed during write"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := startTestSFTPServer(t)
			w := newTestSFTPWriter(t, srv.address, srv.hostKey, `${! meta("name") }.txt`, "codec: all-bytes")
			ctx := t.Context()

			msg := func(name, body string) *service.Message {
				m := service.NewMessage([]byte(body))
				m.MetaSetMut("name", name)
				return m
			}

			require.NoError(t, w.Write(ctx, msg("first", "one")))

			srv.dropConnections()
			if tt.waitForClose {
				closed := w.sshClosed
				require.Eventually(t, func() bool {
					select {
					case <-closed:
						return true
					default:
						return false
					}
				}, 5*time.Second, 10*time.Millisecond)
			}

			// The first write after the drop may fail while the writer finds
			// out the connection is gone, but it must not stick.
			for i := range 5 {
				err := writeLikeOutput(ctx, w, msg(fmt.Sprintf("second-%d", i), "two"))
				if err == nil {
					break
				}
				require.Less(t, i, 4, "writes never recovered after the connection dropped: %v", err)
			}

			require.NoError(t, writeLikeOutput(ctx, w, msg("third", "three")))
			assert.Equal(t, "three", srv.readFile(t, "third.txt"))
		})
	}
}

// failingClosePut is an SFTP file writer whose files fail on close. The
// request server calls Close on a writer that is an io.Closer, and sends the
// error to the client as the status of the close request.
type failingClosePut struct {
	sftp.FileWriter
}

func (p failingClosePut) Filewrite(r *sftp.Request) (io.WriterAt, error) {
	w, err := p.FileWriter.Filewrite(r)
	if err != nil {
		return nil, err
	}
	return failingCloseWriterAt{w}, nil
}

type failingCloseWriterAt struct {
	io.WriterAt
}

func (failingCloseWriterAt) Close() error {
	return errors.New("disk quota exceeded")
}

// TestSFTPOutputAllBytesReturnsCloseError checks that an all-bytes write
// fails when the server rejects the close, because the data is on the server
// only after the close.
func TestSFTPOutputAllBytesReturnsCloseError(t *testing.T) {
	const path = "/upload/a.txt"
	mem := sftp.InMemHandler()
	handlers := mem
	handlers.FilePut = failingClosePut{FileWriter: mem.FilePut}
	addr, hostKey := newTestSFTPServer(t, handlers)
	w := newTestSFTPWriter(t, addr, hostKey, path, "codec: all-bytes")

	err := w.Write(t.Context(), service.NewMessage([]byte("hello")))
	require.ErrorContains(t, err, "closing remote file")
}

func TestSFTPOutputAtomicWrites(t *testing.T) {
	const path = "/upload/a.txt"
	mem := sftp.InMemHandler()

	var seenMut sync.Mutex
	var seen []string
	handlers := mem
	handlers.FilePut = watchedPut{FileWriter: mem.FilePut, check: func() {
		content, ok, err := readMemFile(mem, path)
		if !assert.NoError(t, err) || !ok {
			return
		}
		seenMut.Lock()
		seen = append(seen, content)
		seenMut.Unlock()
	}}
	addr, hostKey := newTestSFTPServer(t, handlers)

	w := newTestSFTPWriter(t, addr, hostKey, path, "codec: all-bytes\natomic_writes: true")

	// The second write replaces the file that the first write made.
	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("hello"))))
	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("world"))))

	content, ok, err := readMemFile(mem, path)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "world", content)

	// A reader must see only full files, never an empty or partial file.
	seenMut.Lock()
	defer seenMut.Unlock()
	for _, s := range seen {
		assert.Contains(t, []string{"hello", "world"}, s)
	}

	// No temporary file stays in the directory.
	lister, err := mem.FileList.Filelist(sftp.NewRequest("List", "/upload"))
	require.NoError(t, err)
	files := make([]os.FileInfo, 10)
	n, err := lister.ListAt(files, 0)
	if !errors.Is(err, io.EOF) {
		require.NoError(t, err)
	}
	require.Equal(t, 1, n)
	assert.Equal(t, "a.txt", files[0].Name())
}

func TestSFTPOutputAtomicWritesRejectsAppendCodec(t *testing.T) {
	parsed, err := sftpOutputSpec().ParseYAML(`
address: localhost:22
path: /upload/a.txt
credentials:
  username: user
  password: pass
codec: lines
atomic_writes: true
`, nil)
	require.NoError(t, err)
	_, err = newWriterFromParsed(parsed, service.MockResources())
	require.ErrorContains(t, err, "atomic_writes")
}

// TestSFTPOutputAtomicWritesWithoutPosixRename checks the fallback for a
// server without the posix-rename@openssh.com extension. A plain SFTP rename
// fails if the target exists, so the second write must remove the target
// first. The extension list is a pkg/sftp global, so this test must not run
// in parallel.
func TestSFTPOutputAtomicWritesWithoutPosixRename(t *testing.T) {
	require.NoError(t, sftp.SetSFTPExtensions("hardlink@openssh.com", "statvfs@openssh.com"))
	t.Cleanup(func() {
		_ = sftp.SetSFTPExtensions("hardlink@openssh.com", "posix-rename@openssh.com", "statvfs@openssh.com")
	})

	const path = "/upload/a.txt"
	mem := sftp.InMemHandler()
	addr, hostKey := newTestSFTPServer(t, mem)

	w := newTestSFTPWriter(t, addr, hostKey, path, "codec: all-bytes\natomic_writes: true")

	// The first write has no target to remove, the second write replaces it.
	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("hello"))))
	_, ok := w.sftpClient.HasExtension("posix-rename@openssh.com")
	require.False(t, ok, "the server must not offer posix-rename@openssh.com")
	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("world"))))

	content, ok, err := readMemFile(mem, path)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "world", content)

	// No temporary file stays in the directory.
	lister, err := mem.FileList.Filelist(sftp.NewRequest("List", "/upload"))
	require.NoError(t, err)
	files := make([]os.FileInfo, 10)
	n, err := lister.ListAt(files, 0)
	if !errors.Is(err, io.EOF) {
		require.NoError(t, err)
	}
	require.Equal(t, 1, n)
	assert.Equal(t, "a.txt", files[0].Name())
}

// A write to an already open file handle fails when the connection drops.
// The writer must reconnect rather than keep the dead connection. Only codecs
// that append keep the handle open between messages.
func TestSFTPOutputReconnectsAfterConnectionDropWithOpenHandle(t *testing.T) {
	srv := startTestSFTPServer(t)
	w := newTestSFTPWriter(t, srv.address, srv.hostKey, "same.txt", "codec: lines")
	ctx := t.Context()

	require.NoError(t, w.Write(ctx, service.NewMessage([]byte("one"))))
	require.NotNil(t, w.handle)

	srv.dropConnections()

	var err error
	for range 5 {
		if err = writeLikeOutput(ctx, w, service.NewMessage([]byte("two"))); err == nil {
			break
		}
	}
	require.NoError(t, err)
	require.NoError(t, w.Close(ctx))
	assert.Equal(t, "one\ntwo\n", srv.readFile(t, "same.txt"))
}
