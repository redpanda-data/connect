// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"database/sql"
	"errors"
	"net"
	"os"

	go_ora "github.com/sijms/go-ora/v2"
)

// WindowTimeoutError reports that reading the rows of a mining window took
// longer than the socket timeout. Oracle sends nothing while it reads redo
// without matching rows, so this can happen on a healthy database. The window is
// mined again after a reconnect, and fails again unless the caller allows more
// time.
type WindowTimeoutError struct {
	// EndSCN is the end of the window. The read is done once a later
	// connection has mined up to it (see LogMiner.MinedSCN).
	EndSCN uint64
	// Replay is set if the window re-read redo from the START of an open
	// transaction, so it can be much longer than the window settings allow.
	Replay bool
	Err    error
}

func (e *WindowTimeoutError) Error() string {
	if e.Replay {
		return "re-reading redo from the start of an open transaction: " + e.Err.Error()
	}
	return e.Err.Error()
}

func (e *WindowTimeoutError) Unwrap() error { return e.Err }

// windowTimeout wraps err in a WindowTimeoutError if the socket deadline
// expired. Any other error is returned as is, including a connection that the
// operating system timed out before the deadline.
func (lm *LogMiner) windowTimeout(err error, endSCN uint64) error {
	if !IsSocketTimeout(err) || !errors.Is(err, os.ErrDeadlineExceeded) {
		return err
	}
	return &WindowTimeoutError{EndSCN: endSCN, Replay: lm.lobReplay != nil, Err: err}
}

// IsSocketTimeout reports whether err comes from a network read or write that
// timed out, meaning the database has stopped responding on that connection
// or took longer than the socket timeout to reply. Dial timeouts are excluded:
// they mean the database could not be reached, which socket_timeout does not
// govern.
func IsSocketTimeout(err error) bool {
	var opErr *net.OpError
	if !errors.As(err, &opErr) || !opErr.Timeout() {
		return false
	}
	return opErr.Op == "read" || opErr.Op == "write"
}

// abandonConn marks conn's driver connection as closed, so that statement
// closes on it return driver.ErrBadConn immediately instead of making a
// network round trip. The pool then drops the connection the next time it is
// checked out, or when the pool itself closes.
func abandonConn(conn *sql.Conn) {
	_ = conn.Raw(func(driverConn any) error {
		if c, ok := driverConn.(*go_ora.Connection); ok {
			c.State = go_ora.Closed
		}
		return nil
	})
}
