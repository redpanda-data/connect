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
	"hash/maphash"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

const (
	// maxReplayTxnFilter is the largest replay set sent as an XID IN (...)
	// list; Oracle allows 1000 expressions. Larger sets are filtered client
	// side (see lobReplay.skip).
	maxReplayTxnFilter = 500

	// firstXIDBind is the number of the first bind variable of the XID filter.
	// :1 to :3 are the SCN range and the processed SCN.
	firstXIDBind = 4
)

// rowKeyMix is the 64-bit golden ratio constant used to fold the SSN into the
// hash of the RS_ID.
const rowKeyMix = 0x9e3779b97f4a7c15

// rowKeySeed seeds the row hashes. It is fixed for the life of the process
// because the hashes are only compared within it.
var rowKeySeed = maphash.MakeSeed()

// rowRef locates one buffered DML row of an open transaction.
type rowRef struct {
	// key is a hash of the trimmed RS_ID, the SSN and the SQL_REDO of the
	// row. It is never 0, which stands for a row without RS_ID.
	key uint64
	// scn is the SCN of the row.
	scn uint64
	// slot is the position the row was appended at in the transaction cache.
	slot uint32
}

// rowKey returns the hash of (RS_ID, SSN, SQL_REDO) of a DML row, or 0 if the
// row has no RS_ID. The members of a bulk DELETE share RS_ID and SSN, so the
// SQL_REDO tells them apart. It does not allocate.
func rowKey(ev *sqlredo.RedoEvent) uint64 {
	if !ev.RSID.Valid {
		return 0
	}
	// Oracle pads RS_ID with whitespace.
	rsID := strings.TrimSpace(ev.RSID.String)
	if rsID == "" {
		return 0
	}
	key := maphash.String(rowKeySeed, rsID)
	if ev.SSN.Valid {
		key ^= uint64(ev.SSN.Int64) + rowKeyMix + (key << 6) + (key >> 2)
	}
	if ev.SQLRedo.Valid {
		sum := maphash.String(rowKeySeed, ev.SQLRedo.String)
		key ^= sum + rowKeyMix + (key << 6) + (key >> 2)
	}
	return max(key, 1)
}

// openTxn is what the reader remembers about an open transaction between
// windows. It survives the reset of a replayed transaction.
type openTxn struct {
	// startedAt is the redo timestamp of the first row of the transaction this
	// process mined. It is zero if unknown.
	startedAt time.Time

	// rows lists the buffered DML rows of the transaction in redo order. It
	// lets a replay window add only the rows the buffer lacks instead of
	// rebuilding the transaction. It is trusted only while indexed is set: it
	// then mirrors the cache exactly, and was built from an empty buffer.
	rows []rowRef
	// indexed is set by planLOBReplay once it has reset the transaction, so
	// rows describe everything the cache holds. It is cleared when the cache
	// and rows may differ.
	indexed bool
	// noIndex is set when a row without RS_ID was seen. Such a row has no
	// identity, so the transaction is reset in every replay.
	noIndex bool
	// reordered is set when a row was inserted before the end of rows. The
	// cache then holds the rows in another order than redo order, and
	// orderedTransaction maps one to the other through rowRef.slot.
	reordered bool
	// keep is set for a window that merges re-mined rows into the buffered
	// ones instead of rebuilding them. cursor is the position in rows of the
	// next row expected from redo, and logged limits the debug log to one line
	// per window.
	keep   bool
	cursor int
	logged bool
	// recovering marks a window in which a row added at or below the read
	// position is one the first pass missed. It stays unset for a transaction
	// reset with an unknown number of buffered rows, as every row is then added.
	recovering bool
	// rowsAtReplayStart is the number of buffered rows when the replay window
	// started. It is only meaningful while recovering is set.
	rowsAtReplayStart int
	// rebuilding is set when rows the first pass had seen were dropped, by a
	// reset or because the transaction is deferred, until a window that
	// replays the transaction completes. The replay re-adds those rows, so
	// they must not count as recovered. A transaction with this flag has rows
	// to deliver that the cache does not hold, so it cannot end without a
	// replay.
	rebuilding bool

	// openAt is the last CURRENT_SCN at which Oracle had the transaction open,
	// or 0 if unknown. Its COMMIT is above it.
	openAt uint64
}

// ambiguous reports whether a row with this key could be one that was already
// buffered when the window started. A row without RS_ID has no identity.
func (st *openTxn) ambiguous(key uint64) bool {
	return st.keep && key == 0 && st.rowsAtReplayStart > 0
}

// matchBuffered reports whether the row with the given key is already
// buffered, and moves the cursor past it if so. Buffered rows that the window
// did not return before it are kept, and counted in skipped: LogMiner may not
// return a row on every read.
func (st *openTxn) matchBuffered(key uint64) (matched bool, skipped int) {
	for j := st.cursor; j < len(st.rows); j++ {
		if st.rows[j].key == key {
			skipped = j - st.cursor
			st.cursor = j + 1
			return true, skipped
		}
	}
	return false, 0
}

// addRow records a row that was just appended to the cache. In a merging
// window it goes at the cursor, after the buffered rows with a lower SCN that
// this window did not return. Rows with the same SCN are not told apart, so
// the new row goes before them.
func (st *openTxn) addRow(key, scn uint64) {
	ref := rowRef{key: key, scn: scn, slot: uint32(len(st.rows))}
	if st.keep {
		for st.cursor < len(st.rows) && st.rows[st.cursor].scn < scn {
			st.cursor++
		}
	}
	if !st.keep || st.cursor >= len(st.rows) {
		st.rows = append(st.rows, ref)
		st.cursor = len(st.rows)
		return
	}
	st.rows = slices.Insert(st.rows, st.cursor, ref)
	st.cursor++
	st.reordered = true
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

// deferral decides which open transactions a window does not re-mine.
//
// LogMiner can withhold a row until later redo is in the mined range, but not
// past the COMMIT: all redo of the row precedes it. So a transaction is
// complete if one session reads it from its START to its COMMIT, and the
// windows in between do not have to re-mine it. Its START is re-mined while it
// is recent, because most transactions commit soon and then need no extra
// window. After that it is deferred, and costs nothing until it ends:
//
//   - A window drops the rows of a deferred transaction. The window starts
//     after the START, so LogMiner can give a withheld row another SCN, and the
//     row would be delivered twice.
//   - A ROLLBACK with the full XID ends it.
//   - A COMMIT makes it due, and the window processes nothing from there on. The
//     position stays below the COMMIT, and the next window replays the
//     transaction and everything that follows, so the commit order is kept.
//   - A ROLLBACK without the sequence number makes it due too. It can be a
//     change of a transaction that is still open (see unknownXIDSequence).
//
// A window that stops at a COMMIT makes the next one read the redo after it
// again. To avoid that, a window that can have the COMMIT of an old transaction
// re-mines it at once (see endedTxnsFrom).
//
// A transaction that a lock check cleared is deferred at once, also while it is
// recent. If it then commits with no sign of a change of a captured table, it
// has nothing to deliver and ends without a replay (see clearTransactions).
//
// A deferred transaction stays in the transaction cache, so it holds the
// checkpoint below its START.
type deferral struct {
	// txns are the open transactions the current window does not re-mine.
	txns map[sqlredo.TransactionID]struct{}
	// clear are the open transactions that a lock check cleared for the current
	// window (see clearTransactions).
	clear map[sqlredo.TransactionID]struct{}
	// due are the deferred transactions whose end a window reached, so the next
	// window must replay them. It is kept until a window processes everything.
	due map[sqlredo.TransactionID]struct{}
	// stopSCN is the SCN of the first row that made a transaction due in the
	// current window, or 0.
	stopSCN uint64
	// endedFrom is where the current window starts to re-mine old transactions
	// that can end in it, or 0. It only adds transactions to the replay.
	endedFrom uint64

	// planned and previous are the positions the last two windows start at, and
	// recentFrom is the one before them. A transaction that started after
	// recentFrom is recent, so its START is re-mined in two windows. A retry of
	// a window does not change them.
	planned, previous, recentFrom uint64
}

// plan selects the transactions to defer in a window that starts at position.
// replayFrom is the SCN a carried-over replay starts from, or math.MaxUint64.
//
// A window that re-mines from some SCN reads the redo of every transaction that
// started after it, so those are replayed too. This lets one window deliver
// several due transactions. cleared is stored for the window (see
// deferral.clear).
func (d *deferral) plan(position, replayFrom uint64, open map[sqlredo.TransactionID]OpenTransaction, cleared map[sqlredo.TransactionID]struct{}) {
	if position != d.planned {
		d.recentFrom, d.previous, d.planned = d.previous, d.planned, position
	}
	if d.endedFrom != 0 {
		replayFrom = min(replayFrom, d.endedFrom)
	}
	d.clear = cleared
	for id, txn := range open {
		if (txn.StartSCN > d.recentFrom && !d.isClear(id)) || d.isDue(id) {
			replayFrom = min(replayFrom, txn.StartSCN)
		}
	}
	d.txns = make(map[sqlredo.TransactionID]struct{})
	for id, txn := range open {
		if txn.StartSCN < replayFrom {
			d.txns[id] = struct{}{}
		}
	}
	d.stopSCN = 0
}

// unknownXIDSequence ends the ID of a transaction whose sequence number
// LogMiner does not know (0xFFFFFFFF in the XID). LogMiner returns such an ID
// for the ROLLBACK, and for the undo of the changes, in a window without the
// START. A row that it returns as a COMMIT always has the full XID.
//
// Such a ROLLBACK does not prove that the transaction rolled back. In a session
// that starts at the SCN of a ROLLBACK TO SAVEPOINT or of a failed statement,
// LogMiner returns the next record of the transaction as a ROLLBACK, also if it
// is an INSERT or the COMMIT.
const unknownXIDSequence = ".4294967295"

// deferredTxns returns the deferred transactions that ev can belong to. That is
// at most one if the XID is complete. Without the sequence number, it is every
// one with the same undo slot.
func (d *deferral) deferredTxns(ev *sqlredo.RedoEvent) (ids []sqlredo.TransactionID) {
	if _, exists := d.txns[ev.TransactionID]; exists {
		return []sqlredo.TransactionID{ev.TransactionID}
	}
	slot, unknown := strings.CutSuffix(string(ev.TransactionID), unknownXIDSequence)
	if !unknown {
		return nil
	}
	for id := range d.txns {
		if strings.HasPrefix(string(id), slot+".") {
			ids = append(ids, id)
		}
	}
	return ids
}

// deferRow reports whether the window must drop the row, and marks a deferred
// transaction as due at its end. Once one is due, it drops every row, and only
// looks for others that become due, so that they share the next window.
func (lm *LogMiner) deferRow(ev *sqlredo.RedoEvent) bool {
	d := &lm.deferral
	ids := d.deferredTxns(ev)
	if len(ids) == 0 {
		return d.stopSCN != 0
	}
	if d.stopSCN == 0 {
		// Rows after stopSCN are read again, so they must not move the clock.
		lm.advanceMinedAt(ev.Timestamp)
	}

	fullXID := ids[0] == ev.TransactionID
	switch ev.Operation {
	case sqlredo.OpCommit:
		if id := ids[0]; d.isClear(id) && !lm.txnState(id).rebuilding {
			// It has nothing to deliver, so processRedoEvent forgets it.
			return d.stopSCN != 0
		}
		// It is due, see below.
	case sqlredo.OpRollback:
		if fullXID {
			// It ended, so processRedoEvent forgets it.
			return d.stopSCN != 0
		}
		// Replay it from its START, which gives the full XID. Ending it here
		// would lose its rows if it is still open.
		lm.log.Debugf("The ROLLBACK at SCN %d has no sequence number, so open transaction(s) %v may not have ended", ev.SCN, ids)
	default:
		// The first pass saw this row, so the replay at the COMMIT does not
		// recover it. It also shows that the transaction needs that replay,
		// whatever its locks say.
		for _, id := range ids {
			lm.txnState(id).rebuilding = true
		}
		return true
	}
	if d.due == nil {
		d.due = make(map[sqlredo.TransactionID]struct{})
	}
	for _, id := range ids {
		d.due[id] = struct{}{}
	}
	if d.stopSCN == 0 {
		d.stopSCN = ev.SCN
	}
	return true
}

func (d *deferral) isClear(id sqlredo.TransactionID) bool {
	_, isClear := d.clear[id]
	return isClear
}

func (d *deferral) isDue(id sqlredo.TransactionID) bool {
	_, due := d.due[id]
	return due
}

// lobReplay is a window that re-mines open transactions from their start, so
// that a row LogMiner returns late is not lost. Old transactions are left out
// until their COMMIT (see deferral). Transactions without LOB state keep their
// buffered rows and only gain the missing ones; the others are reset and
// rebuilt (see planLOBReplay). The set holds:
//
//   - Transactions with LOB state. LogMiner cannot decode the LOB_WRITE rows
//     of a LOB whose locator precedes the session's STARTSCN.
//   - Transactions with events and no LOB state.
//   - Row-less transactions. LogMiner can withhold a row until later redo is in
//     the mined range. This affects a table with a LOB column, and a wide row
//     of any table, because Oracle writes both in several pieces. It can do so
//     for any change of the transaction, not only the first. So the only row of
//     a transaction can be one that no window has returned yet.
type lobReplay struct {
	txns map[sqlredo.TransactionID]struct{}
	// fromSCN is where the window starts to re-mine: the lowest start SCN of txns
	// when they were selected. It does not go up when a transaction ends, so it
	// can be lower than needed. That only re-mines more redo.
	fromSCN      uint64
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

// planLOBReplay selects the open transactions to replay and returns the window
// to re-mine, or nil if there is nothing to replay. Transactions over
// max_transaction_age are discarded first.
//
// A transaction with LOB state is reset and rebuilt from redo in every replay,
// because its LOB accumulators and the backward search of inferLOBLocator need
// a buffer that holds only the rows before the LOB_WRITE. Any other
// transaction is reset the first time it is replayed, while its row index is
// built. After that it keeps its buffered rows and the window adds only the
// rows that are missing (see processRedoEvent).
func (lm *LogMiner) planLOBReplay(ctx context.Context) (*lobReplay, error) {
	if err := lm.discardOverAgeTransactions(ctx); err != nil {
		return nil, err
	}
	for _, st := range lm.openTxns {
		st.keep, st.recovering = false, false
	}
	replay := &lobReplay{
		txns:         make(map[sqlredo.TransactionID]struct{}),
		fromSCN:      math.MaxUint64,
		lobFromSCN:   math.MaxUint64,
		processedSCN: lm.currentSCN,
	}
	// A failed attempt already reset its transactions, so the cache no longer
	// shows which of them had events or LOB changes. Only the replay left over
	// from that attempt does.
	if prev := lm.lobReplay; prev != nil {
		for id := range prev.txns {
			replay.txns[id] = struct{}{}
			_, wasNonLOB := prev.nonLOB[id]
			_, wasRowless := prev.rowless[id]
			if wasNonLOB && !lm.hasLOBState(id) {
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

	open := lm.txnCache.OpenTransactions()
	lm.deferral.plan(lm.currentSCN, replay.fromSCN, open, lm.clearTransactions(open))
	for id, txn := range open {
		if _, deferred := lm.deferral.txns[id]; deferred || replay.contains(id) {
			continue
		}
		hasLOB := lm.hasLOBState(id)
		replay.txns[id] = struct{}{}
		replay.fromSCN = min(replay.fromSCN, txn.StartSCN)
		if hasLOB {
			replay.lobFromSCN = min(replay.lobFromSCN, txn.StartSCN)
		} else {
			replay.markNonLOB(id, !txn.HasEvents)
		}
		lm.log.Debugf("Transaction %s started at SCN %d is open at the window boundary (SCN %d); re-mining it from its start (LOB changes: %t, events: %t)", id, txn.StartSCN, replay.processedSCN, hasLOB, txn.HasEvents)
	}
	if len(replay.txns) == 0 {
		return nil, nil
	}

	// Record the set before resetting it, so a reset that fails part way
	// leaves the reset transactions carried over to the next attempt.
	lm.lobReplay = replay
	for id := range replay.txns {
		if err := lm.prepareReplayedTxn(ctx, replay, id); err != nil {
			return nil, err
		}
	}
	return replay, nil
}

// hasLOBState reports whether the reader holds LOB changes of the transaction.
func (lm *LogMiner) hasLOBState(id sqlredo.TransactionID) bool {
	_, hasState := lm.lobStates[id]
	_, hasPending := lm.pendingLOBWrites[id]
	return hasState || hasPending
}

// prepareReplayedTxn readies one replayed transaction for the window. It
// either keeps the buffered rows and starts a merge from the first one, or
// resets the transaction so redo rebuilds it.
//
// A transaction is kept only if its index is trusted (see openTxn.indexed) and
// it has no LOB state. A carried-over transaction from a failed window passes
// the same test: the index is updated only after a row reached the cache, so
// it still mirrors the cache.
func (lm *LogMiner) prepareReplayedTxn(ctx context.Context, replay *lobReplay, id sqlredo.TransactionID) error {
	var (
		st         = lm.txnState(id)
		_, nonLOB  = replay.nonLOB[id]
		plainTxn   = nonLOB && !lm.hasLOBState(id)
		_, rowless = replay.rowless[id]
	)
	if plainTxn && st.indexed && !st.noIndex {
		st.keep, st.cursor, st.logged, st.recovering = true, 0, false, !st.rebuilding
		st.rowsAtReplayStart = len(st.rows)
		lm.log.Debugf("Transaction %s keeps its %d buffered row(s); re-mined rows are merged into them", id, len(st.rows))
		return nil
	}

	// A row-less transaction replayed for the first time had no buffered rows,
	// so any row mined at or below the read position was missed.
	st.recovering = plainTxn && rowless && !st.indexed && len(st.rows) == 0
	st.rowsAtReplayStart = 0
	st.rebuilding = st.rebuilding || !st.recovering

	// Distrust the index until the cache is empty again, so that a reset
	// that fails part way gets the transaction reset on the next attempt.
	st.indexed, st.keep, st.reordered = false, false, false
	st.rows, st.cursor = st.rows[:0], 0
	if err := lm.txnCache.ResetTransaction(ctx, id); err != nil {
		return fmt.Errorf("resetting transaction %s for replay: %w", id, err)
	}
	delete(lm.lobStates, id)
	delete(lm.pendingLOBWrites, id)
	// A transaction with LOB state is reset in every replay, so an index for
	// it would never be used.
	st.indexed = plainTxn && !st.noIndex
	return nil
}

const (
	// recoveredRowsMetricName counts the rows a replay recovered.
	recoveredRowsMetricName = "oracledb_cdc_logminer_replay_recovered_rows_total"
	// recoveredRowsLabel says whether the transaction had buffered rows when
	// the replay window started.
	recoveredRowsLabel = "transaction"
	// recoveredRowsTableLabel is the table of the row, as SCHEMA.TABLE.
	recoveredRowsTableLabel = "table"

	recoveredInEventless = "eventless"
	recoveredInWithRows  = "with_rows"
)

// logRecoveredRow logs and counts a DML row that a replay window adds at or
// below the position it started from: LogMiner withheld it from the first
// pass. Call it before the row is added to the index. Row values are never
// logged.
func (lm *LogMiner) logRecoveredRow(ev *sqlredo.RedoEvent, st *openTxn, key uint64) {
	if !st.recovering || st.ambiguous(key) || !lm.lobReplay.contains(ev.TransactionID) {
		return
	}
	if position := lm.lobReplay.processedSCN; ev.SCN <= position {
		lm.log.Debugf("Re-read recovered a row the first pass missed: transaction %s, %s on %s.%s at SCN %d, at or below read position %d (transaction had %d buffered row(s) before this re-read)",
			ev.TransactionID, ev.Operation, ev.SchemaName.String, ev.TableName.String, ev.SCN, position, st.rowsAtReplayStart)
		if lm.recoveredRowsMetric != nil {
			kind := recoveredInWithRows
			if st.rowsAtReplayStart == 0 {
				kind = recoveredInEventless
			}
			lm.recoveredRowsMetric.Incr(1, kind, ev.SchemaName.String+"."+ev.TableName.String)
		}
	}
}

// finishReplay ends the replay of a completed window. Its transactions are
// rebuilt in full, so a later replay can recover rows for them.
func (lm *LogMiner) finishReplay() {
	if lm.lobReplay != nil {
		for id := range lm.lobReplay.txns {
			if st, ok := lm.openTxns[id]; ok {
				st.rebuilding = false
			}
		}
	}
	lm.lobReplay = nil
}

// orderedTransaction returns the buffered transaction with its events in redo
// order. A transaction that gained rows in the middle of its buffer holds them
// in append order; the result is then a copy, so the slots recorded in the
// index stay valid for the cache.
func (lm *LogMiner) orderedTransaction(ctx context.Context, id sqlredo.TransactionID) (*Transaction, error) {
	txn, err := lm.txnCache.GetTransaction(ctx, id)
	if err != nil || txn == nil {
		return txn, err
	}
	st := lm.openTxns[id]
	if st == nil || !st.indexed || !st.reordered {
		return txn, nil
	}
	if len(txn.Events) != len(st.rows) {
		lm.log.Debugf("Transaction %s holds %d event(s) but its row index has %d; publishing in buffer order", id, len(txn.Events), len(st.rows))
		return txn, nil
	}
	ordered := make([]*sqlredo.DMLEvent, len(st.rows))
	for i, ref := range st.rows {
		ordered[i] = txn.Events[ref.slot]
	}
	res := *txn
	res.Events = ordered
	return &res, nil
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
	if r == nil || ev.SCN > r.processedSCN {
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

// discardOverAgeTransactions discards every open transaction older than
// max_transaction_age, measured in redo time. Transactions with an unknown
// start time are never discarded. That includes a row-less transaction whose
// START this process has not mined yet, as after a restart with a cache
// resource.
func (lm *LogMiner) discardOverAgeTransactions(ctx context.Context) error {
	maxAge := lm.cfg.MaxTransactionAge
	if maxAge <= 0 {
		return nil
	}
	for id, txn := range lm.txnCache.OpenTransactions() {
		age, known := lm.transactionAge(id)
		if !known || age <= maxAge {
			continue
		}
		// Its end was already read, so it did not stay open.
		if lm.deferral.isDue(id) {
			continue
		}
		if err := lm.txnCache.DiscardTransaction(ctx, id); err != nil {
			return fmt.Errorf("discarding transaction %s over %s: %w", id, maxTransactionAgeField, err)
		}
		lm.log.Warnf("Transaction %s started at SCN %d has been open for %s of redo time, over %s of %s. It is discarded",
			id, txn.StartSCN, age.Round(time.Second), maxTransactionAgeField, maxAge)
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
// transaction, or 0 if there is none.
func (lm *LogMiner) oldestTransactionAge() time.Duration {
	oldest, _ := lm.oldestKnownTransactionAge()
	return oldest
}

// oldestKnownTransactionAge is oldestTransactionAge that also reports whether
// any open transaction has a known age.
func (lm *LogMiner) oldestKnownTransactionAge() (oldest time.Duration, known bool) {
	for id := range lm.txnCache.OpenTransactions() {
		if age, ok := lm.transactionAge(id); ok {
			oldest, known = max(oldest, age), true
		}
	}
	return oldest, known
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
	for id, txn := range lm.txnCache.OpenTransactions() {
		if replay.contains(id) && txn.StartSCN < oldestSCN {
			oldestID, oldestSCN = id, txn.StartSCN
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
