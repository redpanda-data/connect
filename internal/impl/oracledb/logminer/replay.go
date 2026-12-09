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
	// rowlessReplayWindows is how many windows an open transaction with no
	// events is re-mined for after its START is mined. A window counts only if
	// the mined position advanced.
	//
	// LogMiner can return a transaction's START near the window end but
	// withhold its first row at the same SCN until later redo is visible.
	// Re-mining from the START reads that row once it appears. After this many
	// windows a transaction that is still row-less, typically one on
	// unmonitored tables, stops being replayed and stops holding the checkpoint.
	rowlessReplayWindows = 3

	// maxReplayTxnFilter is the largest replay set sent as an XID IN (...)
	// list; Oracle allows 1000 expressions. Larger sets are filtered client
	// side (see lobReplay.skip).
	maxReplayTxnFilter = 500

	// firstXIDBind is the number of the first bind variable of the XID filter.
	// :1 to :3 are the SCN range and the processed SCN.
	firstXIDBind = 4
)

// openTxn is what the reader remembers about an open transaction between
// windows. It survives the reset of a replayed transaction.
type openTxn struct {
	// startedAt is the redo timestamp of the first row of the transaction this
	// process mined. It is zero if unknown.
	startedAt time.Time
	// startSCN is the SCN of that first row.
	startSCN uint64
	// rowlessWindows is how many windows of new redo the transaction has been
	// replayed for while it had no events.
	rowlessWindows int
}

// txnState returns the state of an open transaction, creating it if needed.
func (lm *LogMiner) txnState(id sqlredo.TransactionID) *openTxn {
	if lm.openTxns == nil {
		lm.openTxns = make(map[sqlredo.TransactionID]*openTxn)
	}
	st, exists := lm.openTxns[id]
	if !exists {
		st = new(openTxn)
		lm.openTxns[id] = st
	}
	return st
}

// advanceMinedAt moves the clock that transaction ages are measured against
// forward to t. It never moves back, and ignores a zero t.
func (lm *LogMiner) advanceMinedAt(t time.Time) {
	if t.After(lm.minedAt) {
		lm.minedAt = t
	}
}

// trackTxnRow records the first redo timestamp of a transaction and the newest
// redo timestamp mined, which ages are measured against.
func (lm *LogMiner) trackTxnRow(ev *sqlredo.RedoEvent) {
	lm.advanceMinedAt(ev.Timestamp)
	if st := lm.txnState(ev.TransactionID); st.startedAt.IsZero() {
		st.startedAt = ev.Timestamp
		st.startSCN = ev.SCN
	}
}

// skipDiscardedRow reports whether the row belongs to a discarded
// transaction, so the reader creates no state for it. COMMIT and ROLLBACK are
// not skipped: they clear the discarded mark.
func (lm *LogMiner) skipDiscardedRow(ev *sqlredo.RedoEvent) bool {
	switch ev.Operation {
	case sqlredo.OpStart, sqlredo.OpInsert, sqlredo.OpUpdate, sqlredo.OpDelete,
		sqlredo.OpSelectLobLocator, sqlredo.OpLobWrite, sqlredo.OpLobTrim:
	default:
		return false
	}
	if !lm.txnCache.IsDiscarded(ev.TransactionID) {
		return false
	}
	// Ages are measured against the newest redo mined, so keep it moving.
	lm.advanceMinedAt(ev.Timestamp)
	return true
}

// dropTxnState forgets all reader state of a transaction the cache discarded.
func (lm *LogMiner) dropTxnState(id sqlredo.TransactionID) {
	delete(lm.lobStates, id)
	delete(lm.pendingLOBWrites, id)
	delete(lm.openTxns, id)
	lm.lobReplay.end(id)
}

// endTxn forgets an open transaction that committed or rolled back.
func (lm *LogMiner) endTxn(id sqlredo.TransactionID) {
	delete(lm.openTxns, id)
	lm.lobReplay.end(id)
}

// rowlessEligible reports whether an open transaction without events still has
// replay windows left.
func (lm *LogMiner) rowlessEligible(id sqlredo.TransactionID) bool {
	st, exists := lm.openTxns[id]
	return !exists || st.rowlessWindows < rowlessReplayWindows
}

// rowlessInReplay returns the START SCNs of the open transactions without
// events that still have replay windows left. It allocates, so call it once
// per window; the per-commit path uses minRowlessSCN.
func (lm *LogMiner) rowlessInReplay() map[sqlredo.TransactionID]uint64 {
	res := make(map[sqlredo.TransactionID]uint64)
	lm.txnCache.RangeEventless(func(id sqlredo.TransactionID, scn uint64) {
		if lm.rowlessEligible(id) {
			res[id] = scn
		}
	})
	return res
}

// rowlessMin accumulates the lowest START SCN of the row-less transactions in
// replay. Its visit method value is bound once, so the per-commit checkpoint
// path does not allocate.
type rowlessMin struct {
	lm      *LogMiner
	exclude sqlredo.TransactionID
	low     uint64
}

func (m *rowlessMin) visit(id sqlredo.TransactionID, scn uint64) {
	if id != m.exclude && m.lm.rowlessEligible(id) {
		m.low = min(m.low, scn)
	}
}

// minRowlessSCN returns the lowest START SCN of the row-less transactions in
// replay other than excludeTxnID, or math.MaxUint64 if there are none.
func (lm *LogMiner) minRowlessSCN(excludeTxnID sqlredo.TransactionID) uint64 {
	if lm.rowlessAcc == nil {
		lm.rowlessAcc = &rowlessMin{lm: lm}
		lm.rowlessVisit = lm.rowlessAcc.visit
	}
	lm.rowlessAcc.exclude, lm.rowlessAcc.low = excludeTxnID, math.MaxUint64
	lm.txnCache.RangeEventless(lm.rowlessVisit)
	return lm.rowlessAcc.low
}

// lobReplay is a window that re-mines every open transaction, so that a row
// LogMiner returns late is not lost. The set holds:
//
//   - Transactions with LOB state. LogMiner cannot decode the LOB_WRITE rows
//     of a LOB whose locator precedes the session's STARTSCN.
//   - Transactions with events and no LOB state.
//   - Row-less transactions, for rowlessReplayWindows windows.
type lobReplay struct {
	txns         map[sqlredo.TransactionID]struct{}
	fromSCN      uint64 // lowest start SCN of txns
	processedSCN uint64 // rows of other transactions at or below this SCN were already processed

	// nonLOB is the subset of txns with no LOB changes, which the
	// long-running LOB warning ignores. It is nil when there are none.
	nonLOB map[sqlredo.TransactionID]struct{}
	// hadNonLOB is set once the replay contains a transaction without LOB
	// changes. Unlike nonLOB it does not shrink when that transaction ends.
	hadNonLOB bool
	// rowless is the subset of nonLOB that had no events when it was selected.
	// It is nil when there are none.
	rowless map[sqlredo.TransactionID]struct{}
	// lobFromSCN is the lowest start SCN of the txns that are not in nonLOB.
	// It is only meaningful when some txns are not in nonLOB.
	lobFromSCN uint64
}

// lobTxnCount is the number of replayed transactions with LOB changes.
func (r *lobReplay) lobTxnCount() int {
	if r == nil {
		return 0
	}
	return len(r.txns) - len(r.nonLOB)
}

// withEventsCount is the number of replayed transactions with events and no
// LOB changes.
func (r *lobReplay) withEventsCount() int {
	if r == nil {
		return 0
	}
	return len(r.nonLOB) - len(r.rowless)
}

// warnFromSCN returns the start SCN that the long-running warning tracks, and
// false if the replay has no transaction with LOB changes.
func (r *lobReplay) warnFromSCN() (uint64, bool) {
	switch {
	case !r.hadNonLOB:
		return r.fromSCN, true
	case r.lobTxnCount() <= 0:
		return 0, false
	default:
		return r.lobFromSCN, true
	}
}

// planLOBReplay selects the open transactions to replay, resets them so they
// are rebuilt from scratch, and returns the window to re-mine, or nil if there
// is nothing to replay. Transactions over max_transaction_age are discarded
// first. Row-less transactions out of replay windows are left untouched.
func (lm *LogMiner) planLOBReplay(ctx context.Context) (*lobReplay, error) {
	if err := lm.discardOverAgeTransactions(ctx); err != nil {
		return nil, err
	}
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
			_, wasNonLOB := prev.nonLOB[id]
			_, wasRowless := prev.rowless[id]
			_, hasLOB := lm.lobStates[id]
			_, hasPending := lm.pendingLOBWrites[id]
			if wasNonLOB && !hasLOB && !hasPending {
				replay.markNonLOB(id, wasRowless)
			} else if wasNonLOB {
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
		replay.hadNonLOB = replay.hadNonLOB || prev.hadNonLOB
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
	// Open transactions with events and no LOB state.
	for id, scn := range lm.txnCache.OpenTransactions() {
		if _, exists := replay.txns[id]; exists {
			continue
		}
		replay.txns[id] = struct{}{}
		replay.markNonLOB(id, false)
		replay.fromSCN = min(replay.fromSCN, scn)
		lm.log.Debugf("Transaction %s started at SCN %d is open with events at the window boundary (SCN %d); re-mining it from its start", id, scn, replay.processedSCN)
	}
	// Row-less transactions, for a limited number of windows of new redo.
	advanced := lm.currentSCN > lm.rowlessCountedSCN
	for id, scn := range lm.rowlessInReplay() {
		if _, exists := replay.txns[id]; exists {
			continue
		}
		// A transaction with LOB state is handled above.
		if _, hasLOB := lm.lobStates[id]; hasLOB {
			continue
		}
		st := lm.txnState(id)
		if advanced {
			st.rowlessWindows++
		}
		replay.txns[id] = struct{}{}
		replay.markNonLOB(id, true)
		replay.fromSCN = min(replay.fromSCN, scn)
		lm.log.Debugf("Transaction %s started at SCN %d has no events at the window boundary (SCN %d); re-mining it from its start in case LogMiner withheld its first row (window %d of %d)", id, scn, replay.processedSCN, st.rowlessWindows, rowlessReplayWindows)
	}
	if advanced {
		lm.rowlessCountedSCN = lm.currentSCN
	}
	if len(replay.txns) == 0 {
		return nil, nil
	}

	// Record the set before resetting it, so a rollback that fails part way
	// leaves the reset transactions carried over to the next attempt.
	lm.lobReplay = replay
	for id := range replay.txns {
		if err := lm.txnCache.RollbackTransaction(ctx, id); err != nil {
			return nil, fmt.Errorf("resetting transaction %s for replay: %w", id, err)
		}
		delete(lm.lobStates, id)
		delete(lm.pendingLOBWrites, id)
	}
	return replay, nil
}

func (r *lobReplay) markNonLOB(id sqlredo.TransactionID, rowless bool) {
	if r.nonLOB == nil {
		r.nonLOB = make(map[sqlredo.TransactionID]struct{})
	}
	r.nonLOB[id] = struct{}{}
	r.hadNonLOB = true
	if !rowless {
		return
	}
	if r.rowless == nil {
		r.rowless = make(map[sqlredo.TransactionID]struct{})
	}
	r.rowless[id] = struct{}{}
}

// logReplayCycle writes the per-cycle replay summary. It is a stable, grep-friendly
// line that measurements parse, so keep its format.
func (lm *LogMiner) logReplayCycle(replay *lobReplay, sessionStart uint64) {
	var reminedSCNs uint64
	if replay != nil {
		reminedSCNs = replay.processedSCN - replay.fromSCN + 1
	}
	lm.log.Debugf("replay cycle: replay=%t txns=%d lob=%d with_events=%d rowless=%d from_scn=%d position=%d remined_scns=%d",
		replay != nil, replay.txnCount(), replay.lobTxnCount(), replay.withEventsCount(), len(replay.rowlessSet()),
		sessionStart, lm.currentSCN, reminedSCNs)
}

func (r *lobReplay) txnCount() int {
	if r == nil {
		return 0
	}
	return len(r.txns)
}

func (r *lobReplay) rowlessSet() map[sqlredo.TransactionID]struct{} {
	if r == nil {
		return nil
	}
	return r.rowless
}

// lowWatermarkSCN is the SCN that a checkpoint must stay at or below so that it
// does not move past an open transaction. Both checkpoint paths use it.
//
// txnCache.LowWatermarkSCN alone is not enough. planLOBReplay takes the
// replayed transactions out of txnCache until their rows are mined again. If
// ORA-01368 stops the cycle in that gap, lm.lobReplay stays set and is the only
// record that they are open. A row-less transaction has no events, so
// txnCache.LowWatermarkSCN ignores it, yet LogMiner may have withheld its first
// row. So the result is the minimum of:
//
//   - txnCache.LowWatermarkSCN, for the transactions in the cache.
//   - lm.lobReplay.fromSCN, for the transactions of an open replay.
//   - the START of every row-less transaction that is still within its
//     rowlessReplayWindows (see rowlessInReplay). A transaction that starts
//     inside the window being processed has used no windows yet, so it counts
//     too.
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
	return min(low, lm.minRowlessSCN(excludeTxnID))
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
		delete(r.nonLOB, id)
		delete(r.rowless, id)
	}
}

func (r *lobReplay) contains(id sqlredo.TransactionID) bool {
	if r == nil {
		return false
	}
	_, exists := r.txns[id]
	return exists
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
// of host byte order. The XIDs are bound as hex strings from :4, and the IN
// list is padded to a power of two by repeating the last XID, so the statement
// text takes only a few forms and Oracle does not parse a new one per window.
// ok is false if an ID can't be converted or the set is over
// maxReplayTxnFilter; the caller then queries unfiltered and skip drops the
// rows already processed.
func (r *lobReplay) queryFilter() (pred string, args []any, ok bool) {
	if len(r.txns) > maxReplayTxnFilter {
		return "", nil, false
	}
	ids := make([]string, 0, len(r.txns))
	for id := range r.txns {
		ids = append(ids, string(id))
	}
	slices.Sort(ids)

	args = make([]any, 0, len(ids))
	for _, id := range ids {
		raw, err := sqlredo.TransactionID(id).RawXID()
		if err != nil {
			return "", nil, false
		}
		args = append(args, strings.ToUpper(hex.EncodeToString(raw)))
	}

	var sb strings.Builder
	sb.WriteString(" AND (SCN > :3")
	if len(args) > 0 {
		padded := 1
		for padded < len(args) {
			padded *= 2
		}
		last := args[len(args)-1]
		for len(args) < padded {
			args = append(args, last)
		}
		sb.WriteString(" OR XID IN (")
		for i := range args {
			if i > 0 {
				sb.WriteString(", ")
			}
			fmt.Fprintf(&sb, "HEXTORAW(:%d)", firstXIDBind+i)
		}
		sb.WriteString(")")
	}
	sb.WriteString(")")
	return sb.String(), args, true
}

// lobReplayWarnAfter is how long one transaction with LOB changes may be
// re-mined before it is logged as a warning.
const lobReplayWarnAfter = 3 * time.Minute

// lobReplayWarner tracks the oldest start of a replayed transaction with LOB
// changes, so a long-running one warns once rather than every window. Other
// replayed transactions are ignored.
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

// transactionAge returns how long an open transaction has been open in redo
// time, and false if that is unknown.
func (lm *LogMiner) transactionAge(id sqlredo.TransactionID) (time.Duration, bool) {
	st, exists := lm.openTxns[id]
	if !exists || st.startedAt.IsZero() || lm.minedAt.IsZero() {
		return 0, false
	}
	return max(lm.minedAt.Sub(st.startedAt), 0), true
}

// replayedOrHeldTransactions returns the open transactions that are replayed
// or hold the checkpoint, with their START SCNs where the cache or the reader
// knows them. Row-less transactions are left out.
func (lm *LogMiner) replayedOrHeldTransactions() map[sqlredo.TransactionID]uint64 {
	res := lm.txnCache.OpenTransactions()
	for id := range lm.lobStates {
		if _, exists := res[id]; !exists {
			res[id] = lm.openTxns[id].startSCNOrZero()
		}
	}
	for id := range lm.pendingLOBWrites {
		if _, exists := res[id]; !exists {
			res[id] = lm.openTxns[id].startSCNOrZero()
		}
	}
	if lm.lobReplay != nil {
		for id := range lm.lobReplay.txns {
			if _, rowless := lm.lobReplay.rowless[id]; rowless {
				continue
			}
			if _, exists := res[id]; !exists {
				res[id] = lm.openTxns[id].startSCNOrZero()
			}
		}
	}
	return res
}

func (st *openTxn) startSCNOrZero() uint64 {
	if st == nil {
		return 0
	}
	return st.startSCN
}

// discardOverAgeTransactions discards every open transaction older than
// max_transaction_age, measured in redo time. Transactions with an unknown
// start time and row-less transactions are never discarded.
func (lm *LogMiner) discardOverAgeTransactions(ctx context.Context) error {
	maxAge := lm.cfg.MaxTransactionAge
	if maxAge <= 0 {
		return nil
	}
	inCache := lm.txnCache.OpenTransactions()
	for id, scn := range lm.replayedOrHeldTransactions() {
		age, known := lm.transactionAge(id)
		if !known || age <= maxAge {
			continue
		}
		// LOB state can outlive the cache entry of a discarded transaction.
		// Don't discard and log it again.
		if _, counted := inCache[id]; !counted {
			txn, err := lm.txnCache.GetTransaction(ctx, id)
			if err != nil {
				return fmt.Errorf("getting transaction %s to discard it: %w", id, err)
			}
			if txn == nil {
				continue
			}
			scn = txn.SCN
		}
		if err := lm.txnCache.DiscardTransaction(ctx, id); err != nil {
			return fmt.Errorf("discarding transaction %s over %s: %w", id, maxTransactionAgeField, err)
		}
		lm.log.Warnf("Transaction %s started at SCN %d has been open for %s of redo time, over %s of %s. It is discarded",
			id, scn, age.Round(time.Second), maxTransactionAgeField, maxAge)
		lm.dropTxnState(id)
	}
	return nil
}

// updateOldestAgeMetric sets the gauge to the oldest open transaction's age
// in whole seconds of redo time.
func (lm *LogMiner) updateOldestAgeMetric() {
	if lm.oldestAgeMetric == nil {
		return
	}
	lm.oldestAgeMetric.Set(int64(lm.oldestTransactionAge() / time.Second))
}

// oldestTransactionAge returns the age, in redo time, of the oldest open
// transaction that is replayed or holds the checkpoint, or 0 if there is none.
func (lm *LogMiner) oldestTransactionAge() time.Duration {
	var oldest time.Duration
	// Count only what the cache holds or the open replay covers, so stale
	// state of a discarded transaction cannot inflate the gauge.
	inCache := lm.txnCache.OpenTransactions()
	for id := range lm.replayedOrHeldTransactions() {
		_, held := inCache[id]
		replayed := lm.lobReplay.contains(id)
		if !held && !replayed {
			continue
		}
		if age, known := lm.transactionAge(id); known {
			oldest = max(oldest, age)
		}
	}
	return oldest
}

// replayStartHint explains a missing log file on a window whose session start
// was pulled back by an open transaction, naming the oldest one. It returns ""
// otherwise.
func (lm *LogMiner) replayStartHint(replay *lobReplay, sessionStart uint64) string {
	if replay == nil || sessionStart >= lm.currentSCN {
		return ""
	}
	var (
		oldestID  sqlredo.TransactionID
		oldestSCN = uint64(math.MaxUint64)
	)
	for id := range replay.txns {
		if st, exists := lm.openTxns[id]; exists && st.startSCN != 0 && st.startSCN < oldestSCN {
			oldestID, oldestSCN = id, st.startSCN
		}
	}
	who := fmt.Sprintf("an open transaction started at SCN %d", replay.fromSCN)
	if oldestSCN != math.MaxUint64 {
		who = fmt.Sprintf("the oldest open transaction %s started at SCN %d", oldestID, oldestSCN)
		if age, known := lm.transactionAge(oldestID); known {
			who += fmt.Sprintf(" and has been open for %s of redo time", age.Round(time.Second))
		}
	}
	return fmt.Sprintf("\n\nThis window started at SCN %d, before the position %d, to re-read %s. "+
		"The redo logs from that SCN are no longer available. Set %s to a value below the archived log retention so that "+
		"a transaction open this long is discarded instead of stopping the connector.",
		sessionStart, lm.currentSCN, who, "logminer."+maxTransactionAgeField)
}
