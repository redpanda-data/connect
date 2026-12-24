// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"errors"
	"fmt"
	"net"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer"
)

// TestReplayTimeoutStreamEnded covers when the socket timeout is raised and when
// it goes back to the configured value. If it goes back before the reader is
// past the window that timed out, the same read fails again after each
// reconnect. If it never goes back, a database that stops responding is noticed
// later and later.
func TestReplayTimeoutStreamEnded(t *testing.T) {
	const connStr = "oracle://u:p@h:1521/svc?TIMEOUT=300"
	socketTimeout := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	replayTimeoutAt := func(endSCN uint64) error {
		return fmt.Errorf("mining logs: %w", &logminer.WindowTimeoutError{EndSCN: endSCN, Replay: true, Err: socketTimeout})
	}
	windowTimeoutAt := func(endSCN uint64) error {
		return fmt.Errorf("mining logs: %w", &logminer.WindowTimeoutError{EndSCN: endSCN, Err: socketTimeout})
	}
	type stream struct {
		minedSCN    uint64
		err         error
		wantFactor  int
		wantTimeout string // of the next connection
	}
	tests := []struct {
		name    string
		streams []stream
	}{
		{
			name: "each re-read that times out doubles it",
			streams: []stream{
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 2, wantTimeout: "600"},
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 4, wantTimeout: "1200"},
			},
		},
		{
			name: "a timeout of a window without a re-read does not raise it",
			streams: []stream{
				{minedSCN: 100, err: windowTimeoutAt(200), wantFactor: 0, wantTimeout: "300"},
			},
		},
		{
			name: "it stays raised until the reader is past the window",
			streams: []stream{
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 2, wantTimeout: "600"},
				{minedSCN: 150, err: errors.New("boom"), wantFactor: 0, wantTimeout: "600"},
				{minedSCN: 200, err: errors.New("boom"), wantFactor: 0, wantTimeout: "300"},
			},
		},
		{
			// After a reconnect no transaction is open yet, so the same long read
			// can run in a window that is not a re-read.
			name: "a timeout of any window raises it again while it is raised",
			streams: []stream{
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 2, wantTimeout: "600"},
				{minedSCN: 50, err: windowTimeoutAt(150), wantFactor: 4, wantTimeout: "1200"},
				{minedSCN: 200, err: windowTimeoutAt(300), wantFactor: 0, wantTimeout: "300"},
			},
		},
		{
			// It can come from the transaction cache or from a short query.
			name: "a timeout outside a window does not raise it again",
			streams: []stream{
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 2, wantTimeout: "600"},
				{minedSCN: 100, err: socketTimeout, wantFactor: 0, wantTimeout: "600"},
			},
		},
		{
			name: "a shorter window that times out later keeps the first end",
			streams: []stream{
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 2, wantTimeout: "600"},
				{minedSCN: 100, err: replayTimeoutAt(150), wantFactor: 4, wantTimeout: "1200"},
				{minedSCN: 160, err: errors.New("boom"), wantFactor: 0, wantTimeout: "1200"},
			},
		},
		{
			name: "a timeout long after the first one starts from the configured value",
			streams: []stream{
				{minedSCN: 100, err: replayTimeoutAt(200), wantFactor: 2, wantTimeout: "600"},
				{minedSCN: 9000, err: replayTimeoutAt(9100), wantFactor: 2, wantTimeout: "600"},
			},
		},
		{
			name: "a stop without an error does not raise it",
			streams: []stream{
				{minedSCN: 100, err: nil, wantFactor: 0, wantTimeout: "300"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var r replayTimeout
			for i, s := range test.streams {
				assert.Equal(t, s.wantFactor, r.streamEnded(s.minedSCN, s.err), "stream %d", i)
				got, err := r.apply(connStr)
				require.NoError(t, err)
				assert.Equal(t, "oracle://u:p@h:1521/svc?TIMEOUT="+s.wantTimeout, got, "stream %d", i)
			}
		})
	}
}

func TestReplayTimeoutApply(t *testing.T) {
	tests := []struct {
		name      string
		connStr   string
		doublings int
		want      string
	}{
		{
			name:      "other options are kept",
			connStr:   "oracle://u:p@h:1521/svc?PREFETCH_ROWS=500&TIMEOUT=300",
			doublings: 3,
			want:      "oracle://u:p@h:1521/svc?PREFETCH_ROWS=500&TIMEOUT=2400",
		},
		{
			name:      "timeout set in connection_string",
			connStr:   "oracle://u:p@h:1521/svc?read+timeout=60",
			doublings: 1,
			want:      "oracle://u:p@h:1521/svc?read+timeout=120",
		},
		{
			name:      "timeout disabled",
			connStr:   "oracle://u:p@h:1521/svc?TIMEOUT=0",
			doublings: 2,
			want:      "oracle://u:p@h:1521/svc?TIMEOUT=0",
		},
		{
			name:      "escaped password and wallet",
			connStr:   "oracle://c%23%23u:p%40%2F%3F@h:1521/svc?SSL=true&TIMEOUT=10&WALLET=%2Fa+b",
			doublings: 1,
			want:      "oracle://c%23%23u:p%40%2F%3F@h:1521/svc?SSL=true&TIMEOUT=20&WALLET=%2Fa+b",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := replayTimeout{doublings: test.doublings}
			got, err := r.apply(test.connStr)
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestReplayTimeoutApplyInvalid(t *testing.T) {
	r := replayTimeout{doublings: 1}
	_, err := r.apply("oracle://u:p@h:1521/svc?TIMEOUT=abc")
	require.ErrorContains(t, err, "parsing TIMEOUT")
}
