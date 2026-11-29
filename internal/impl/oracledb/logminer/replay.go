// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

const (
	// startOnlyReplaySCNs is how far below the mined position (lm.currentSCN) a
	// transaction may have started and still be a "start-only" transaction.
	//
	// LogMiner sometimes returns the START row of a transaction at SCN X (X is
	// the window end or a few SCNs below it) but withholds the first INSERT
	// (and SELECT_LOB_LOCATOR) at the same SCN until later redo is visible. This
	// happens with or without lob_enabled. The next window reads SCN > X only,
	// so that row would be lost. A transaction that is open, has no buffered
	// events and no LOB state, and started within this many SCNs of the mined
	// position may have such a withheld row. It is re-mined from its START, like a LOB
	// transaction, and holds the checkpoint back. Older transactions are left
	// alone so idle ones on unmonitored tables cannot hold the checkpoint
	// forever. This is a bound on how long LogMiner can withhold a row, not a
	// tuning knob.
	startOnlyReplaySCNs = 500

	// maxReplayTxnFilter is the largest replay set sent as an XID IN (...)
	// list. Oracle allows at most 1000 expressions in an IN list. Larger sets
	// are filtered client side (see lobReplay.skip).
	maxReplayTxnFilter = 500
)

// startOnlyTransactions returns the open transactions without events whose
// START is within startOnlyReplaySCNs of the mined position.
func (lm *LogMiner) startOnlyTransactions() map[sqlredo.TransactionID]uint64 {
	var above uint64
	if lm.currentSCN > startOnlyReplaySCNs {
		above = lm.currentSCN - startOnlyReplaySCNs
	}
	return lm.txnCache.EventlessTransactions(above)
}

// LogMiner cannot decode the LOB_WRITE rows of a LOB whose locator precedes
// the session's STARTSCN, so open LOB transactions are re-mined from their
// start in every window. Start-only transactions (see startOnlyReplaySCNs) are
// re-mined the same way, so a first row that LogMiner withheld is read once it
// is visible. Only LOB candidates depend on lob_enabled; start-only ones do not.
// lobReplay is a window that re-mines open transactions from their start: those
// with LOB changes and the recent start-only ones.
type lobReplay struct {
	txns         map[sqlredo.TransactionID]struct{}
	fromSCN      uint64 // lowest start SCN of txns
	processedSCN uint64 // rows of other transactions at or below this SCN were already processed

	// startOnly is the subset of txns that have no LOB changes. Such a
	// transaction leaves the replay by aging out of startOnlyReplaySCNs, so it
	// must not drive the long-running LOB warning. It is nil when there are none.
	startOnly map[sqlredo.TransactionID]struct{}
	// lobFromSCN is the lowest start SCN of the txns that are not in startOnly.
	// It is only meaningful when some txns are not in startOnly.
	lobFromSCN uint64
}

// lobTxnCount is the number of replayed transactions with LOB changes.
func (r *lobReplay) lobTxnCount() int {
	return len(r.txns) - len(r.startOnly)
}

// warnFromSCN returns the start SCN that the long-running warning tracks, and
// false if the replay has no transaction with LOB changes.
func (r *lobReplay) warnFromSCN() (uint64, bool) {
	switch {
	case len(r.startOnly) == 0:
		return r.fromSCN, true
	case r.lobTxnCount() <= 0:
		return 0, false
	default:
		return r.lobFromSCN, true
	}
}

// planLOBReplay (which also carries start-only transactions, with or without
// lob_enabled) selects the open transactions with LOB state and the recent
// start-only ones, resets them so they are rebuilt from scratch, and returns
// the window to re-mine. A transaction that has events but no LOB state is not
// a candidate, and is not rolled back. It returns nil when there is nothing to
// replay.
func (lm *LogMiner) planLOBReplay(ctx context.Context) (*lobReplay, error) {
	replay := &lobReplay{
		txns:         make(map[sqlredo.TransactionID]struct{}),
		fromSCN:      math.MaxUint64,
		lobFromSCN:   math.MaxUint64,
		processedSCN: lm.currentSCN,
	}
	// A replay left over from a failed attempt already rolled back its
	// transactions, so they may be absent from the cache until their rows are
	// re-mined. They must stay in the set or their rows would be skipped.
	if prev := lm.lobReplay; prev != nil {
		for id := range prev.txns {
			replay.txns[id] = struct{}{}
			_, wasStartOnly := prev.startOnly[id]
			_, hasLOB := lm.lobStates[id]
			_, hasPending := lm.pendingLOBWrites[id]
			if wasStartOnly && !hasLOB && !hasPending {
				replay.markStartOnly(id)
			} else if wasStartOnly {
				// Its first row was re-mined and it has LOB state now.
				replay.lobFromSCN = min(replay.lobFromSCN, prev.fromSCN)
			}
			lm.log.Debugf("Transaction %s is carried over from an interrupted replay; re-mining it from SCN %d", id, prev.fromSCN)
		}
		if prev.lobTxnCount() > 0 {
			if prevLOB, ok := prev.warnFromSCN(); ok {
				replay.lobFromSCN = min(replay.lobFromSCN, prevLOB)
			}
		}
		replay.fromSCN = prev.fromSCN
		replay.processedSCN = max(prev.processedSCN, lm.currentSCN)
	}

	candidates := make(map[sqlredo.TransactionID]struct{}, len(lm.lobStates)+len(lm.pendingLOBWrites))
	for id := range lm.lobStates {
		candidates[id] = struct{}{}
	}
	for id := range lm.pendingLOBWrites {
		candidates[id] = struct{}{}
	}
	for id := range candidates {
		if _, carried := replay.txns[id]; carried {
			continue
		}
		txn, err := lm.txnCache.GetTransaction(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("getting transaction %s for LOB replay: %w", id, err)
		}
		// Missing or discarded transactions have their events dropped at commit.
		if txn == nil {
			continue
		}
		replay.txns[id] = struct{}{}
		replay.fromSCN = min(replay.fromSCN, txn.SCN)
		replay.lobFromSCN = min(replay.lobFromSCN, txn.SCN)
		lm.log.Debugf("LOB transaction %s started at SCN %d is still open at the window boundary (SCN %d); re-mining it from its start", id, txn.SCN, replay.processedSCN)
	}
	for id, scn := range lm.startOnlyTransactions() {
		if _, exists := replay.txns[id]; exists {
			continue
		}
		// A transaction with LOB state is handled above.
		if _, hasLOB := lm.lobStates[id]; hasLOB {
			continue
		}
		replay.txns[id] = struct{}{}
		replay.markStartOnly(id)
		replay.fromSCN = min(replay.fromSCN, scn)
		lm.log.Debugf("Transaction %s started at SCN %d has no events at the window boundary (SCN %d); re-mining it from its start in case LogMiner withheld its first row", id, scn, replay.processedSCN)
	}
	if len(replay.txns) == 0 {
		return nil, nil
	}

	// Record the set before resetting it, so a rollback that fails part way
	// leaves the reset transactions carried over to the next attempt.
	lm.lobReplay = replay
	for id := range replay.txns {
		if err := lm.txnCache.RollbackTransaction(ctx, id); err != nil {
			return nil, fmt.Errorf("resetting transaction %s for LOB replay: %w", id, err)
		}
		delete(lm.lobStates, id)
		delete(lm.pendingLOBWrites, id)
	}
	return replay, nil
}

func (r *lobReplay) markStartOnly(id sqlredo.TransactionID) {
	if r.startOnly == nil {
		r.startOnly = make(map[sqlredo.TransactionID]struct{})
	}
	r.startOnly[id] = struct{}{}
}

// lowWatermarkSCN is the SCN that a checkpoint must stay at or below so that it
// does not move past an open transaction. Both checkpoint paths use it.
//
// txnCache.LowWatermarkSCN alone is not enough. planLOBReplay takes the
// replayed transactions out of txnCache until their rows are mined again. If
// ORA-01368 stops the cycle in that gap, lm.lobReplay stays set and is the only
// record that they are open. A start-only transaction has no events, so
// txnCache.LowWatermarkSCN ignores it, yet LogMiner may have withheld its first
// row. So the result is the minimum of:
//
//   - txnCache.LowWatermarkSCN, for the transactions in the cache.
//   - lm.lobReplay.fromSCN, for the transactions of an open replay.
//   - the START of every start-only transaction (see startOnlyReplaySCNs),
//     measured against lm.currentSCN, the mined position at the start of the
//     window. A transaction that starts inside the window being processed
//     therefore counts too.
//
// Both values ignore excludeTxnID, so that a committing transaction does not
// hold back its own checkpoint.
func (lm *LogMiner) lowWatermarkSCN(excludeTxnID sqlredo.TransactionID) uint64 {
	low := lm.txnCache.LowWatermarkSCN(excludeTxnID)
	// fromSCN can be too low: it does not go up when a replayed transaction
	// ends. This only delays the checkpoint, which is safe.
	if lm.lobReplay.hasOpenOtherThan(excludeTxnID) {
		low = min(low, lm.lobReplay.fromSCN)
	}
	for id, scn := range lm.startOnlyTransactions() {
		if id != excludeTxnID {
			low = min(low, scn)
		}
	}
	return low
}

// hasOpenOtherThan reports whether the replay has an open transaction other
// than id.
func (r *lobReplay) hasOpenOtherThan(id sqlredo.TransactionID) bool {
	if r == nil {
		return false
	}
	others := len(r.txns)
	if _, exists := r.txns[id]; exists {
		others--
	}
	return others > 0
}

// end removes a committed or rolled back transaction from the replay, so a
// retry that carries the replay over doesn't re-mine and publish it again.
func (r *lobReplay) end(id sqlredo.TransactionID) {
	if r != nil {
		delete(r.txns, id)
		delete(r.startOnly, id)
	}
}

// skip reports whether ev was already processed by an earlier window.
func (r *lobReplay) skip(ev *sqlredo.RedoEvent) bool {
	if ev.SCN > r.processedSCN {
		return false
	}
	_, replayed := r.txns[ev.TransactionID]
	return !replayed
}

// queryFilter returns a predicate for rows above processedSCN (:3) or of the
// replayed transactions, matched on the raw XID bytes so it holds regardless
// of host byte order. ok is false if an ID can't be converted or the set is
// over maxReplayTxnFilter, in which case the caller queries without a filter
// and skip drops the rows that were already processed.
func (r *lobReplay) queryFilter() (pred string, ok bool) {
	if len(r.txns) > maxReplayTxnFilter {
		return "", false
	}
	ids := make([]string, 0, len(r.txns))
	for id := range r.txns {
		ids = append(ids, string(id))
	}
	slices.Sort(ids)

	hexIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		raw, err := sqlredo.TransactionID(id).RawXID()
		if err != nil {
			return "", false
		}
		hexIDs = append(hexIDs, "HEXTORAW('"+strings.ToUpper(hex.EncodeToString(raw))+"')")
	}

	var sb strings.Builder
	sb.WriteString(" AND (SCN > :3")
	if len(hexIDs) > 0 {
		sb.WriteString(" OR XID IN (" + strings.Join(hexIDs, ", ") + ")")
	}
	sb.WriteString(")")
	return sb.String(), true
}

// lobReplayWarnAfter is how long one transaction with LOB changes may be
// re-mined before it is logged as a warning.
const lobReplayWarnAfter = 3 * time.Minute

// lobReplayWarner tracks the oldest start of a replayed transaction with LOB
// changes, so a long-running one warns once rather than every window.
// Start-only transactions are ignored: they age out by SCN.
type lobReplayWarner struct {
	fromSCN uint64
	since   time.Time
	warned  bool
}

// observe records the current window's replay (nil for none) and reports
// whether to warn, along with how long the oldest LOB start has been re-mined.
func (w *lobReplayWarner) observe(replay *lobReplay, now time.Time) (warn bool, age time.Duration) {
	if replay == nil {
		*w = lobReplayWarner{}
		return false, 0
	}
	fromSCN, hasLOB := replay.warnFromSCN()
	if !hasLOB {
		*w = lobReplayWarner{}
		return false, 0
	}
	if fromSCN != w.fromSCN {
		*w = lobReplayWarner{fromSCN: fromSCN, since: now}
	}
	age = now.Sub(w.since)
	if w.warned || age < lobReplayWarnAfter {
		return false, age
	}
	w.warned = true
	return true, age
}
