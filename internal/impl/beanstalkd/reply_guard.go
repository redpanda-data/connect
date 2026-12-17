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
	"sync"
)

const (
	// maxReplyLineBytes bounds a reply line. The longest legitimate one names
	// a tube (200 bytes at most) or carries a job ID and a body size.
	maxReplyLineBytes = 4096

	// maxCommandLineBytes bounds a command line the input writes. The longest
	// one is a release with a job ID, a priority and a delay.
	maxCommandLineBytes = 512

	// maxJobBodyBytes is the largest job body a beanstalkd server can be
	// configured to accept (JOB_DATA_SIZE_LIMIT_MAX).
	maxJobBodyBytes = 1 << 30
)

// errInvalidReply reports a server reply that breaks the beanstalkd protocol.
// The stream cannot be trusted after it, so the connection must be dropped.
var errInvalidReply = errors.New("invalid beanstalkd server reply")

// replyGuardConn validates the replies of a beanstalkd server before the
// client library parses them. The library sizes the job body buffer from the
// last token of the reply line without checking it, so a negative or huge
// value panics or exhausts memory. The guard rejects such a line, and any
// overlong line, with errInvalidReply instead of passing it on.
//
// Every line the library parses goes through that check. Only the bytes the
// library reads as a job body pass unchecked, and what the library reads as a
// body depends on the command it is answering, not on the reply alone: a
// reply that announces a body to a delete is followed by more reply lines as
// far as the library is concerned. The guard therefore records the commands
// written and pairs each reply with its command, the way the library does.
//
// It only understands the commands the input sends (reserve-with-timeout,
// delete and release), none of which carries a body of its own.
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

	// mut guards the fields below: the library writes commands and reads
	// replies from different goroutines.
	mut sync.Mutex
	// command is the start of a command line not yet written in full.
	command []byte
	// pending holds, for each command still waiting for its reply and in the
	// order written, whether the library reads a body after that reply.
	pending  []bool
	writeErr error
}

func newReplyGuardConn(conn net.Conn) *replyGuardConn {
	return &replyGuardConn{
		Conn: conn,
		r:    bufio.NewReaderSize(conn, maxReplyLineBytes),
	}
}

// Write records the commands in p before sending them, so that a reply is
// never read ahead of the record of its command.
func (g *replyGuardConn) Write(p []byte) (int, error) {
	if err := g.recordCommands(p); err != nil {
		return 0, err
	}
	return g.Conn.Write(p)
}

func (g *replyGuardConn) recordCommands(p []byte) error {
	g.mut.Lock()
	defer g.mut.Unlock()

	if g.writeErr != nil {
		return g.writeErr
	}
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		if i == -1 {
			g.command = append(g.command, p...)
			break
		}
		g.command = append(g.command, p[:i]...)
		p = p[i+1:]

		name, _, _ := bytes.Cut(bytes.TrimSuffix(g.command, []byte{'\r'}), []byte{' '})
		switch string(name) {
		case "use", "watch", "ignore":
			// The library does not pair the replies to these with a
			// command: it skips any USING or WATCHING line it meets.
		case "reserve-with-timeout":
			g.pending = append(g.pending, true)
		default:
			g.pending = append(g.pending, false)
		}
		g.command = g.command[:0]
	}
	if len(g.command) > maxCommandLineBytes {
		g.writeErr = fmt.Errorf("beanstalkd command line longer than %d bytes", maxCommandLineBytes)
		return g.writeErr
	}
	return nil
}

// replyHasBody pairs a reply line with the oldest command waiting for one and
// reports whether the library reads a body after it.
func (g *replyGuardConn) replyHasBody() (bool, error) {
	g.mut.Lock()
	defer g.mut.Unlock()

	if len(g.pending) == 0 {
		return false, fmt.Errorf("%w: reply without a command", errInvalidReply)
	}
	hasBody := g.pending[0]
	g.pending = g.pending[1:]
	return hasBody, nil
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
		body, err := g.replyBodySize(line)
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

// replyBodySize returns how many bytes the library reads as a job body after
// a reply line, including the trailing CR LF, or zero when it reads none. It
// fails when the last token of the line is a number that is not a valid body
// size, because the library may allocate from it.
func (g *replyGuardConn) replyBodySize(line []byte) (int, error) {
	// Split the line exactly as the library does, or the two disagree on
	// where the next line starts: it drops one line ending, then takes
	// everything after the last space as the size.
	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})

	size, sized, err := replyLineSize(line)
	if err != nil {
		return 0, err
	}

	// The library skips these lines wherever they appear, without taking
	// them as the reply to a command.
	if bytes.HasPrefix(line, []byte("WATCHING ")) || bytes.HasPrefix(line, []byte("USING ")) {
		return 0, nil
	}

	hasBody, err := g.replyHasBody()
	if err != nil {
		return 0, err
	}
	if !hasBody || !sized {
		// Without a size the library fails the command and reads no body.
		return 0, nil
	}
	return size + 2, nil
}

// replyLineSize returns the last token of a reply line when it is a number,
// and fails when that number is not a valid body size.
func replyLineSize(line []byte) (size int, sized bool, err error) {
	_, token, found := bytes.CutLast(line, []byte{' '})
	if !found {
		return 0, false, nil
	}
	size, err = strconv.Atoi(string(token))
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, false, fmt.Errorf("%w: body size out of range", errInvalidReply)
		}
		// Not a number: the library fails to parse it without allocating.
		return 0, false, nil
	}
	if size < 0 || size > maxJobBodyBytes {
		return 0, false, fmt.Errorf("%w: body size %d is outside 0 to %d bytes", errInvalidReply, size, maxJobBodyBytes)
	}
	return size, true, nil
}
