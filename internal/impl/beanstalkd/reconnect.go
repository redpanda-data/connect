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
	"errors"
	"io"
	"net"
	"sync"

	"github.com/beanstalkd/go-beanstalk"
)

// connHolder holds the current connection of a reader or writer. Callers take
// the connection once with get and keep using it, so a failure on a connection
// that was already replaced must not touch its replacement: drop only clears
// the connection it is given.
type connHolder struct {
	mu   sync.Mutex
	conn *beanstalk.Conn
}

// get returns the current connection, or nil when there is none.
func (h *connHolder) get() *beanstalk.Conn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.conn
}

// set makes conn the current connection and closes the one it replaces.
func (h *connHolder) set(conn *beanstalk.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conn != nil {
		_ = h.conn.Close()
	}
	h.conn = conn
}

// dialIfNone makes the connection returned by dial the current one, unless
// there already is a current connection.
func (h *connHolder) dialIfNone(dial func() (*beanstalk.Conn, error)) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conn != nil {
		return nil
	}
	conn, err := dial()
	if err != nil {
		return err
	}
	h.conn = conn
	return nil
}

// drop closes conn and clears it when it is still the current connection, and
// reports whether it was.
func (h *connHolder) drop(conn *beanstalk.Conn) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conn != conn {
		return false
	}
	_ = conn.Close()
	h.conn = nil
	return true
}

// close closes and clears the current connection.
func (h *connHolder) close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conn == nil {
		return nil
	}
	conn := h.conn
	h.conn = nil
	return conn.Close()
}

// isConnectionError reports whether err means the connection itself is gone,
// as opposed to the server answering a command with an error. A connection
// that failed this way never recovers: the client keeps the first write error
// and returns it for every later command, so it has to be replaced.
func isConnectionError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}
