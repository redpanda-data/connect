// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"fmt"
	"sync"
)

// Postgres restarts decoding at the confirmed position and skips each
// transaction whose commit record starts below it. So the stream must never
// confirm past a commit whose transaction has rows the consumer has not
// acknowledged. This file holds the rules for that position: the highest
// acknowledgement, the position to confirm, and how it goes on the wire. The
// stamp of a change is set in Stream.streamMessages, and the commit stamp on
// the last row of a batch in streamBatch.take.

// ackedPosition is the highest stamp (StreamMessage.AckLSN) that the consumer
// has acknowledged, and the highest position the stream may confirm.
// Acknowledgements run on many goroutines and a lower position can arrive
// last, so it never goes back.
type ackedPosition struct {
	mu  sync.Mutex
	lsn LSN
}

func (a *ackedPosition) raise(lsn LSN) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lsn = max(a.lsn, lsn)
}

func (a *ackedPosition) load() LSN {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lsn
}

// confirmLedger decides which WAL position the reader loop confirms to
// Postgres, and when. Only the reader goroutine uses it.
//
// The position is the acknowledged stamp, with one exception: when the stamp
// is that of the last batch handed over, every commit the reader passed
// since then emitted nothing, so the ledger confirms the newest of those
// commits. That keeps the slot moving on commits of untracked tables and on
// heartbeats.
type confirmLedger struct {
	// lastHandedOverAck is the stamp of the last row of the last batch that
	// the consumer received.
	lastHandedOverAck LSN
	// lastPassedCommit is the newest commit that the reader processed up to
	// the last hand-over, emitted or not. It moves only on a hand-over, also
	// an empty one, so a commit is not confirmed before the rows ahead of it
	// reach the consumer.
	lastPassedCommit LSN
	// confirmed is the position of the last status update that Postgres got.
	confirmed LSN
}

func newConfirmLedger(start LSN) *confirmLedger {
	return &confirmLedger{lastHandedOverAck: start, lastPassedCommit: start, confirmed: start}
}

// handedOver records a hand-over to the consumer: whether it had rows, the
// stamp of the last row, and the newest commit processed up to it. A
// hand-over with no rows is a commit that emitted nothing, so only the commit
// moves.
func (l *confirmLedger) handedOver(hasRows bool, ack, commit LSN) {
	if hasRows {
		l.lastHandedOverAck = ack
	}
	l.lastPassedCommit = commit
}

// confirm sends a status update for the position that acked allows (see
// confirmLedger), when it is later than the last one or when force is set.
// It never sends a position below the last one. It reports whether it sent
// one. After a failed send the position stays unconfirmed, so the next call
// sends it again.
func (l *confirmLedger) confirm(acked LSN, force bool, send func(StandbyStatusUpdate) error) (bool, error) {
	target := acked
	// Two hand-overs can end on the same stamp, so acked can equal
	// lastHandedOverAck while the last batch is not acknowledged. That is
	// safe: such a batch ends inside a transaction (the reader checks the cap
	// before it appends the next row), so the next hand-over has rows of that
	// transaction, and no commit with no rows can move lastPassedCommit before
	// it. Until then lastPassedCommit is the stamp itself.
	if acked == l.lastHandedOverAck {
		target = l.lastPassedCommit
	}
	// A position that was safe to confirm stays safe: the rows after it
	// belong to transactions that commit after it. So the ledger never sends
	// a lower position, also on a forced update after a new hand-over.
	target = max(target, l.confirmed)
	if !force && target <= l.confirmed {
		return false, nil
	}
	// Postgres takes the position as it is. One past target would skip a
	// transaction whose commit record starts at target, such as the next one
	// when target is a commit end.
	if err := send(StandbyStatusUpdate{WALWritePosition: target, ReplyRequested: true}); err != nil {
		return false, fmt.Errorf("sending standby status message at LSN %s: %w", target, err)
	}
	l.confirmed = target
	return true, nil
}
