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
	"testing"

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
			want:  "world",
		},
		{
			name:  "lines appends to the file",
			codec: "lines",
			want:  "hello\nworld\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const path = "/upload/a.txt"
			mem := sftp.InMemHandler()
			addr, hostKey := newTestSFTPServer(t, mem)
			w := newTestSFTPWriter(t, addr, hostKey, path, "codec: "+tt.codec)

			require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("hello"))))
			require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("world"))))

			content, ok, err := readMemFile(mem, path)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, tt.want, content)
		})
	}
}
