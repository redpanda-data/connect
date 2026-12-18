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

package beanstalkd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"

	"github.com/beanstalkd/go-beanstalk"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// restartingBeanstalkd is a server whose n-th connection answers one command
// per entry of conns[n], in order, and then goes away the way a restarting
// server does: it closes the connection once the next command arrives. Dials
// beyond len(conns) are refused.
func restartingBeanstalkd(t *testing.T, conns ...[]string) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		defer ln.Close()
		for _, replies := range conns {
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
					if strings.HasPrefix(line, "put ") {
						// The job body follows on its own line.
						if _, err := r.ReadString('\n'); err != nil {
							return
						}
					}
					if len(replies) == 0 {
						return
					}
					if _, err := conn.Write([]byte(replies[0])); err != nil {
						return
					}
					replies = replies[1:]
				}
			}()
		}
	}()

	return ln.Addr().String()
}

func TestBeanstalkdInputReconnectsAfterServerRestart(t *testing.T) {
	conf, err := beanstalkdInputConfig().ParseYAML("address: "+restartingBeanstalkd(t,
		nil,
		[]string{"RESERVED 7 2\r\nok\r\n"},
	), nil)
	require.NoError(t, err)

	rdr, err := newBeanstalkdReaderFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdr.Close(context.Background()) })
	require.NoError(t, rdr.Connect(t.Context()))

	// The server goes away: the reader must ask for a new connection instead
	// of failing on the dead one forever.
	_, _, err = rdr.Read(t.Context())
	require.ErrorIs(t, err, service.ErrNotConnected)
	_, _, err = rdr.Read(t.Context())
	require.ErrorIs(t, err, service.ErrNotConnected)

	require.NoError(t, rdr.Connect(t.Context()))
	msg, _, err := rdr.Read(t.Context())
	require.NoError(t, err)
	body, err := msg.AsBytes()
	require.NoError(t, err)
	assert.Equal(t, "ok", string(body))
}

func TestBeanstalkdInputReconnectsAfterFailedAck(t *testing.T) {
	tests := []struct {
		name   string
		ackErr error
	}{
		{name: "delete"},
		{name: "release", ackErr: errors.New("nope")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conf, err := beanstalkdInputConfig().ParseYAML("address: "+restartingBeanstalkd(t,
				[]string{"RESERVED 1 5\r\nfirst\r\n"},
				[]string{"RESERVED 1 5\r\nagain\r\n", "DELETED\r\n"},
			), nil)
			require.NoError(t, err)

			rdr, err := newBeanstalkdReaderFromConfig(conf, service.MockResources().Logger())
			require.NoError(t, err)
			t.Cleanup(func() { _ = rdr.Close(context.Background()) })
			require.NoError(t, rdr.Connect(t.Context()))

			_, ack, err := rdr.Read(t.Context())
			require.NoError(t, err)

			// The server goes away with the job still reserved.
			require.Error(t, ack(t.Context(), test.ackErr))
			_, _, err = rdr.Read(t.Context())
			require.ErrorIs(t, err, service.ErrNotConnected)

			require.NoError(t, rdr.Connect(t.Context()))
			msg, ack, err := rdr.Read(t.Context())
			require.NoError(t, err)
			body, err := msg.AsBytes()
			require.NoError(t, err)
			assert.Equal(t, "again", string(body))
			require.NoError(t, ack(t.Context(), nil))
		})
	}
}

func TestBeanstalkdInputKeepsConnectionOnServerError(t *testing.T) {
	conf, err := beanstalkdInputConfig().ParseYAML("address: "+restartingBeanstalkd(t,
		[]string{"TIMED_OUT\r\n", "DEADLINE_SOON\r\n", "RESERVED 7 2\r\nok\r\n"},
	), nil)
	require.NoError(t, err)

	rdr, err := newBeanstalkdReaderFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdr.Close(context.Background()) })
	require.NoError(t, rdr.Connect(t.Context()))

	_, _, err = rdr.Read(t.Context())
	require.ErrorIs(t, err, context.Canceled)

	_, _, err = rdr.Read(t.Context())
	require.Error(t, err)
	require.NotErrorIs(t, err, service.ErrNotConnected)

	msg, _, err := rdr.Read(t.Context())
	require.NoError(t, err)
	body, err := msg.AsBytes()
	require.NoError(t, err)
	assert.Equal(t, "ok", string(body))
}

func TestBeanstalkdOutputReconnectsAfterServerRestart(t *testing.T) {
	conf, err := beanstalkdOutputConfig().ParseYAML("address: "+restartingBeanstalkd(t,
		[]string{"INSERTED 1\r\n", "JOB_TOO_BIG\r\n"},
		[]string{"INSERTED 2\r\n"},
	), nil)
	require.NoError(t, err)

	w, err := newBeanstalkdWriterFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close(context.Background()) })
	require.NoError(t, w.Connect(t.Context()))

	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("first"))))

	// An error reply from the server leaves the connection in place.
	err = w.Write(t.Context(), service.NewMessage([]byte("big")))
	require.Error(t, err)
	require.NotErrorIs(t, err, service.ErrNotConnected)

	// The server goes away: the writer must ask for a new connection instead
	// of failing on the dead one forever.
	msg := service.NewMessage([]byte("second"))
	require.ErrorIs(t, w.Write(t.Context(), msg), service.ErrNotConnected)
	require.ErrorIs(t, w.Write(t.Context(), msg), service.ErrNotConnected)

	require.NoError(t, w.Connect(t.Context()))
	require.NoError(t, w.Write(t.Context(), msg))
}

func TestBeanstalkdOutputConnectKeepsLiveConnection(t *testing.T) {
	// Only one connection is served: a second dial is refused.
	conf, err := beanstalkdOutputConfig().ParseYAML("address: "+restartingBeanstalkd(t,
		[]string{"INSERTED 1\r\n", "INSERTED 2\r\n"},
	), nil)
	require.NoError(t, err)

	w, err := newBeanstalkdWriterFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close(context.Background()) })
	require.NoError(t, w.Connect(t.Context()))
	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("first"))))

	// Another writer asking for a connection must not replace the live one.
	require.NoError(t, w.Connect(t.Context()))
	require.NoError(t, w.Write(t.Context(), service.NewMessage([]byte("second"))))
}

func TestBeanstalkdInputStaleAckKeepsNewConnection(t *testing.T) {
	conf, err := beanstalkdInputConfig().ParseYAML("address: "+restartingBeanstalkd(t,
		[]string{"RESERVED 1 5\r\nfirst\r\n"},
		[]string{"RESERVED 2 6\r\nsecond\r\n"},
	), nil)
	require.NoError(t, err)

	rdr, err := newBeanstalkdReaderFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdr.Close(context.Background()) })
	require.NoError(t, rdr.Connect(t.Context()))

	_, ack, err := rdr.Read(t.Context())
	require.NoError(t, err)

	// The server goes away and the reader gets a new connection.
	_, _, err = rdr.Read(t.Context())
	require.ErrorIs(t, err, service.ErrNotConnected)
	require.NoError(t, rdr.Connect(t.Context()))

	// The ack of the job reserved on the old connection fails, and must leave
	// the new connection alone.
	require.Error(t, ack(t.Context(), nil))

	msg, _, err := rdr.Read(t.Context())
	require.NoError(t, err)
	body, err := msg.AsBytes()
	require.NoError(t, err)
	assert.Equal(t, "second", string(body))
}

func TestIsConnectionError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "connection reset", err: beanstalk.ConnError{Op: "reserve", Err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}, want: true},
		{name: "broken pipe", err: beanstalk.ConnError{Op: "put", Err: &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}}, want: true},
		{name: "closed", err: net.ErrClosed, want: true},
		{name: "wrapped unexpected EOF", err: fmt.Errorf("reading reply: %w", io.ErrUnexpectedEOF), want: true},
		{name: "EOF", err: beanstalk.ConnError{Op: "reserve", Err: io.EOF}, want: true},
		{name: "timed out reply", err: beanstalk.ConnError{Op: "reserve", Err: beanstalk.ErrTimeout}},
		{name: "job too big", err: beanstalk.ConnError{Op: "put", Err: beanstalk.ErrJobTooBig}},
		{name: "invalid reply", err: errInvalidReply},
		{name: "nil"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isConnectionError(test.err))
		})
	}
}
