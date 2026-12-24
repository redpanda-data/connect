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
	"strconv"

	"github.com/redpanda-data/benthos/v4/public/utils/redact"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer"
)

// replayTimeout raises the socket timeout of the streaming connection while a
// re-read of redo takes longer than it allows. The connector resumes below the
// START of the open transaction and has to do the same read again, so with a
// fixed timeout it would reconnect forever. The zero value uses the configured
// timeout. It needs no lock: Connect runs only after the previous streaming
// goroutine has stopped.
type replayTimeout struct {
	// doublings is how many times the configured timeout is doubled. There is
	// no upper limit: each step comes after a wait of the full timeout.
	doublings int
	// untilSCN is the highest end of the windows that timed out. The timeout
	// stays raised until a stream ends at or after it. A shorter re-read that
	// succeeds before it does not prove that the long one fits in the timeout.
	untilSCN uint64
}

// streamEnded updates the timeout for the next connection. minedSCN is the
// position the reader reached, and err is why it stopped. It returns how many
// times the configured timeout is multiplied if err raised it, or 0.
func (r *replayTimeout) streamEnded(minedSCN uint64, err error) (factor int) {
	if minedSCN >= r.untilSCN {
		r.doublings, r.untilSCN = 0, 0
	}
	timeout, ok := errors.AsType[*logminer.WindowTimeoutError](err)
	// Only a re-read raises the timeout first. After a reconnect no transaction
	// is open yet, so the same long read can then time out in any window.
	if !ok || (!timeout.Replay && r.doublings == 0) {
		return 0
	}
	r.doublings++
	r.untilSCN = max(r.untilSCN, timeout.EndSCN)
	return 1 << r.doublings
}

// apply returns connStr with its socket timeout raised. It changes nothing if
// connStr sets no timeout, or sets 0, which disables it.
func (r *replayTimeout) apply(connStr string) (string, error) {
	if r.doublings == 0 {
		return connStr, nil
	}
	u, err := redact.ParseURL(connStr)
	if err != nil {
		return "", fmt.Errorf("parsing url: %w", err)
	}
	opts := u.Query()
	for key, vals := range opts {
		if !isSocketTimeoutKey(key) {
			continue
		}
		for i, val := range vals {
			seconds, err := strconv.Atoi(val)
			if err != nil {
				return "", fmt.Errorf("parsing %s: %w", key, err)
			}
			vals[i] = strconv.Itoa(seconds << r.doublings)
		}
	}
	u.RawQuery = opts.Encode()
	return u.String(), nil
}
