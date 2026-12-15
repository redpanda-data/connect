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
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fakeBeanstalkd accepts connections and answers the reserve commands of the
// n-th one with conns[n], in order. It leaves further commands unanswered and
// keeps the connections open.
func fakeBeanstalkd(t *testing.T, conns ...[]string) string {
	t.Helper()
	return fakeBeanstalkdAnswering(t, "reserve-with-timeout ", conns...)
}

// fakeBeanstalkdAnswering is fakeBeanstalkd for the commands starting with
// prefix instead of the reserve commands.
func fakeBeanstalkdAnswering(t *testing.T, prefix string, conns ...[]string) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for _, replies := range conns {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
			go func() {
				r := bufio.NewReader(conn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if !strings.HasPrefix(line, prefix) || len(replies) == 0 {
						continue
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

func newTestReader(t *testing.T, address string) *beanstalkdReader {
	t.Helper()

	conf, err := beanstalkdInputConfig().ParseYAML("address: "+address, nil)
	require.NoError(t, err)

	rdr, err := newBeanstalkdReaderFromConfig(conf, service.MockResources().Logger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rdr.Close(context.Background()) })

	require.NoError(t, rdr.Connect(t.Context()))
	return rdr
}

func TestBeanstalkdInputCraftedReply(t *testing.T) {
	tests := []struct {
		name  string
		reply string
	}{
		{name: "body size minus one", reply: "RESERVED 1 -1\r\n"},
		{name: "negative body size", reply: "RESERVED 1 -5\r\n"},
		{name: "body size overflowing with the trailer", reply: "RESERVED 1 9223372036854775807\r\n"},
		{name: "body size beyond the address space", reply: "RESERVED 1 4611686018427387904\r\n"},
		{name: "body size above the protocol maximum", reply: "RESERVED 1 1073741825\r\n"},
		{name: "body size out of integer range", reply: "RESERVED 1 99999999999999999999\r\n"},
		{name: "negative size on an unknown reply", reply: "WHATEVER -5\r\n"},
		{name: "endless line", reply: strings.Repeat("A", 2*maxReplyLineBytes)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rdr := newTestReader(t, fakeBeanstalkd(t, []string{test.reply}, []string{"RESERVED 7 2\r\nok\r\n"}))

			require.NotPanics(t, func() {
				_, _, err := rdr.Read(t.Context())
				require.ErrorIs(t, err, service.ErrNotConnected)

				// The broken connection stays rejected until it is replaced.
				_, _, err = rdr.Read(t.Context())
				require.ErrorIs(t, err, service.ErrNotConnected)
			})

			require.NoError(t, rdr.Connect(t.Context()))
			msg, _, err := rdr.Read(t.Context())
			require.NoError(t, err)
			body, err := msg.AsBytes()
			require.NoError(t, err)
			assert.Equal(t, "ok", string(body))
		})
	}
}

func TestBeanstalkdInputCraftedAckReply(t *testing.T) {
	// The library reads no body after the reply to a delete or a release, so
	// a reply announcing one must not get the bytes that follow it past the
	// checks: the library parses them as the next replies.
	const hidden = "RESERVED 2 -5\r\n"

	tests := []struct {
		name   string
		ackErr error
		reply  string
	}{
		{
			name:  "delete answered with a job",
			reply: "RESERVED 9 " + strconv.Itoa(len(hidden)) + "\r\n" + hidden + "\r\n",
		},
		{
			name:   "release answered with a job",
			ackErr: errors.New("nope"),
			reply:  "RESERVED 9 " + strconv.Itoa(len(hidden)) + "\r\n" + hidden + "\r\n",
		},
		{
			name:  "delete answered with a sized unknown reply",
			reply: "WHATEVER " + strconv.Itoa(len(hidden)) + "\r\n" + hidden + "\r\n",
		},
		{
			name:  "delete answered with an invalid size",
			reply: "DELETED -5\r\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rdr := newTestReader(t, fakeBeanstalkdAnswering(t, "",
				[]string{"RESERVED 1 2\r\nok\r\n", test.reply},
				[]string{"RESERVED 7 4\r\nnext\r\n"},
			))

			_, ack, err := rdr.Read(t.Context())
			require.NoError(t, err)

			require.NotPanics(t, func() {
				require.Error(t, ack(t.Context(), test.ackErr))

				_, _, err := rdr.Read(t.Context())
				require.ErrorIs(t, err, service.ErrNotConnected)
			})

			require.NoError(t, rdr.Connect(t.Context()))
			msg, _, err := rdr.Read(t.Context())
			require.NoError(t, err)
			body, err := msg.AsBytes()
			require.NoError(t, err)
			assert.Equal(t, "next", string(body))
		})
	}
}

func TestBeanstalkdInputCraftedReplyLineEnding(t *testing.T) {
	// The library takes "15\r" as the size here, fails the reserve and reads
	// no body, so the next line is a reply and must be checked as one.
	rdr := newTestReader(t, fakeBeanstalkd(t, []string{
		"RESERVED 9 15\r\r\nRESERVED 2 -5\r\n\r\n",
	}))

	require.NotPanics(t, func() {
		_, _, err := rdr.Read(t.Context())
		require.Error(t, err)
		require.NotErrorIs(t, err, service.ErrNotConnected)

		_, _, err = rdr.Read(t.Context())
		require.ErrorIs(t, err, service.ErrNotConnected)
	})
}

func TestBeanstalkdInputRepliesStayPaired(t *testing.T) {
	rdr := newTestReader(t, fakeBeanstalkdAnswering(t, "", []string{
		// The library reads a body after any sized reply to a reserve, then
		// rejects the reply.
		"FOUND 1 5\r\nhello\r\n",
		// It skips these lines without pairing them with a command.
		"WATCHING 1\r\nUSING default\r\nRESERVED 2 3\r\none\r\n",
		"DELETED\r\n",
		"RESERVED 3 3\r\ntwo\r\n",
		"RELEASED\r\n",
		"RESERVED 4 3\r\nend\r\n",
	}))

	_, _, err := rdr.Read(t.Context())
	require.Error(t, err)
	require.NotErrorIs(t, err, service.ErrNotConnected)

	for i, exp := range []string{"one", "two", "end"} {
		msg, ack, err := rdr.Read(t.Context())
		require.NoError(t, err)
		body, err := msg.AsBytes()
		require.NoError(t, err)
		assert.Equal(t, exp, string(body))

		switch i {
		case 0:
			require.NoError(t, ack(t.Context(), nil))
		case 1:
			require.NoError(t, ack(t.Context(), errors.New("nope")))
		}
	}
}

func TestBeanstalkdInputValidReplies(t *testing.T) {
	// A body may hold anything, including text shaped like a hostile reply.
	tricky := "a\r\nRESERVED 1 -5\r\nWHATEVER -5\r\n" + strings.Repeat("b", 3*maxReplyLineBytes)

	rdr := newTestReader(t, fakeBeanstalkd(t, []string{
		"RESERVED 1 5\r\nhello\r\n",
		"RESERVED 2 0\r\n\r\n",
		"TIMED_OUT\r\n",
		"RESERVED 3 " + strconv.Itoa(len(tricky)) + "\r\n" + tricky + "\r\n",
		"RESERVED 4 3\r\nend\r\n",
	}))

	for _, exp := range []string{"hello", ""} {
		msg, _, err := rdr.Read(t.Context())
		require.NoError(t, err)
		body, err := msg.AsBytes()
		require.NoError(t, err)
		assert.Equal(t, exp, string(body))
	}

	_, _, err := rdr.Read(t.Context())
	require.ErrorIs(t, err, context.Canceled)

	for _, exp := range []string{tricky, "end"} {
		msg, _, err := rdr.Read(t.Context())
		require.NoError(t, err)
		body, err := msg.AsBytes()
		require.NoError(t, err)
		assert.Equal(t, exp, string(body))
	}
}

func TestBeanstalkdInputAckAfterReconnect(t *testing.T) {
	// The fake server never answers a delete, so an ack only returns once the
	// connection it uses is closed.
	rdr := newTestReader(t, fakeBeanstalkd(t, []string{"RESERVED 1 2\r\nok\r\n"}, nil))

	_, ack, err := rdr.Read(t.Context())
	require.NoError(t, err)

	ackErr := make(chan error, 1)
	go func() { ackErr <- ack(context.Background(), nil) }()

	// Replacing the connection while the ack runs must not hand it the new
	// connection, which never reserved the job: the ack fails with the old one.
	require.NoError(t, rdr.Connect(t.Context()))

	select {
	case err := <-ackErr:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("ack did not fail with the connection that reserved the job")
	}

	// A later ack of the same message stays on the closed connection too.
	require.Error(t, ack(t.Context(), nil))
}
