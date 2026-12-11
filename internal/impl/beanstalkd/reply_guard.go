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
	"bytes"
	"errors"
	"fmt"
	"net"
	"strconv"
)

const (
	// maxReplyLineBytes bounds a reply line. The longest legitimate one names
	// a tube (200 bytes at most) or carries a job ID and a body size.
	maxReplyLineBytes = 4096

	// maxJobBodyBytes is the largest job body a beanstalkd server can be
	// configured to accept (JOB_DATA_SIZE_LIMIT_MAX).
	maxJobBodyBytes = 1 << 30
)

// errInvalidReply reports a server reply that breaks the beanstalkd protocol.
// The stream cannot be trusted after it, so the connection must be dropped.
var errInvalidReply = errors.New("invalid beanstalkd server reply")

var reservedPrefix = []byte("RESERVED ")

// replyGuardConn validates the replies of a beanstalkd server before the
// client library parses them. The library sizes the job body buffer from the
// last token of the reply line without checking it, so a negative or huge
// value panics or exhausts memory. The guard rejects such a line, and any
// overlong line, with errInvalidReply instead of passing it on.
//
// It only understands the replies to the commands the input sends (reserve,
// delete and release), where the only numeric last token is a body size.
type replyGuardConn struct {
	net.Conn
	r *bufio.Reader

	// line is the unread rest of a validated reply line. It aliases the
	// buffer of r, so it is drained before r is read again.
	line []byte
	// body is the number of job body bytes (and trailing CR LF) still to
	// pass through unparsed.
	body int
	err  error
}

func newReplyGuardConn(conn net.Conn) *replyGuardConn {
	return &replyGuardConn{
		Conn: conn,
		r:    bufio.NewReaderSize(conn, maxReplyLineBytes),
	}
}

func (g *replyGuardConn) Read(p []byte) (int, error) {
	if g.err != nil {
		return 0, g.err
	}
	if len(p) == 0 {
		return 0, nil
	}

	if len(g.line) == 0 && g.body == 0 {
		line, err := g.r.ReadSlice('\n')
		if err != nil {
			if errors.Is(err, bufio.ErrBufferFull) {
				err = fmt.Errorf("%w: line longer than %d bytes", errInvalidReply, maxReplyLineBytes)
			}
			g.err = err
			return 0, err
		}
		body, err := replyBodySize(line)
		if err != nil {
			g.err = err
			return 0, err
		}
		g.line = line
		g.body = body
	}

	if len(g.line) > 0 {
		n := copy(p, g.line)
		g.line = g.line[n:]
		return n, nil
	}

	if len(p) > g.body {
		p = p[:g.body]
	}
	n, err := g.r.Read(p)
	g.body -= n
	if err != nil {
		g.err = err
	}
	return n, err
}

// replyBodySize returns how many bytes follow a reply line as a job body,
// including the trailing CR LF, or zero when the line announces none. It
// fails when the last token of the line is a number that is not a valid body
// size, because the client library would allocate from it.
func replyBodySize(line []byte) (int, error) {
	line = bytes.TrimRight(line, "\r\n")
	i := bytes.LastIndexByte(line, ' ')
	if i == -1 {
		return 0, nil
	}
	size, err := strconv.Atoi(string(line[i+1:]))
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, fmt.Errorf("%w: body size out of range", errInvalidReply)
		}
		// Not a number: the library fails to parse it without allocating.
		return 0, nil
	}
	if size < 0 || size > maxJobBodyBytes {
		return 0, fmt.Errorf("%w: body size %d is outside 0 to %d bytes", errInvalidReply, size, maxJobBodyBytes)
	}
	if !bytes.HasPrefix(line, reservedPrefix) {
		return 0, nil
	}
	return size + 2, nil
}
