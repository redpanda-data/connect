// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"cmp"
	"slices"
	"strings"
)

// UndoResolver removes the changes that a transaction undid before it
// committed, by ROLLBACK TO SAVEPOINT or because a statement failed.
//
// The redo log holds such a change and, later, an undo row: the inverse change
// with ROLLBACK = 1. An undo row names no key. An undone INSERT gives
// "delete ... where ROWID = '...'" and an undone UPDATE gives "update ... set
// <old values>" without a WHERE. So an undo row cannot be delivered as a
// change of its own.
//
// Oracle does not document how an undo row relates to the change it undoes.
// The matching relies on observed facts: the two have the same ROW_ID, and the
// changes of one row are undone from the latest to the earliest. So an undo row
// can only match the latest change of its row that is not undone yet, and only
// when it restores the old values of that change.
//
// A change that writes a LOB is different. LogMiner reports it as several rows
// next to each other: an INSERT or UPDATE, a LOB-only UPDATE for each inline
// LOB, and LOB writes. These are the parts of the change. The ROW_ID of the
// first is unknown and LOB writes have none, but one undo row undoes them all.
// Such a change matches only when it is the latest one of the transaction that
// is not undone yet.
//
// LogMiner returns no undo row for some changes, which are still delivered:
//
//   - A change to an index-organized table.
//   - A direct-path INSERT.
//   - An UPDATE of a row stored in several blocks, when it changes no column in
//     the first one.
type UndoResolver struct {
	// IsLOB reports whether a column is a LOB.
	IsLOB func(schema, table, column string) bool
	// LOBWritesRead is set when all LOB writes of the transaction were read.
	// Without them, the undo of a LOB write looks like the undo of a LOB-only
	// UPDATE or of a write to another row, so none of them is matched.
	LOBWritesRead bool
}

// undoable is a row that a later undo row can undo: a DML event, or the writes
// to one LOB that follow one LOB locator.
type undoable struct {
	redoPosition
	ev  *DMLEvent       // nil for LOB writes
	lob *LobAccumulator // nil for a DML event
	// noLocator is set for a LOB write without a locator. It is then not known
	// which other writes belong to the same change.
	noLocator bool
}

// rowAddress is the physical place of a row. An empty rowID means unknown.
type rowAddress struct {
	schema, table, rowID string
}

// undoMatcher holds what is not undone so far while the rows of a transaction
// are read in redo order.
type undoMatcher struct {
	UndoResolver
	// live holds all of it. An event in dropped can stay in it below others.
	live []undoable
	// changes holds the events by row, also with events in dropped.
	changes map[rowAddress][]*DMLEvent
	// dropped holds the undone changes and the undo rows not to deliver.
	dropped map[*DMLEvent]struct{}
}

// Resolve returns the events of a committed transaction without the undone
// changes, and removes the undone writes from state, which can be nil. It does
// not modify events. Call it before the LOB values are merged into the events.
//
// An undo row that does not match for certain removes nothing. It is counted in
// unmatched and stays in the result, unless it only restores LOB columns.
//
// events can hold a row twice (see findCopies). A copy is kept or removed
// together with the first one.
func (r UndoResolver) Resolve(state *TxnLOBState, events []*DMLEvent) (kept []*DMLEvent, unmatched int) {
	var undoRows int
	ordered := true
	for _, ev := range events {
		if ev.Undo {
			undoRows++
		}
		ordered = ordered && ev.RSID != ""
	}
	// Without the redo order, no match is certain.
	if undoRows == 0 || !ordered {
		return events, undoRows
	}

	m := undoMatcher{
		UndoResolver: r,
		changes:      make(map[rowAddress][]*DMLEvent),
		dropped:      make(map[*DMLEvent]struct{}, 2*undoRows),
	}
	order := redoOrder(state, events)
	copyOf := findCopies(order)
	for _, c := range order {
		if copyOf[c.ev] != nil {
			continue
		}
		if c.ev == nil || !c.ev.Undo {
			m.add(c)
			continue
		}
		undo := c.ev
		switch {
		case m.dropChange(undo):
			m.dropped[undo] = struct{}{}
		case r.isLOBUndo(undo):
			m.dropped[undo] = struct{}{}
			if r.LOBWritesRead && len(m.live) > 0 {
				unmatched++
			}
		case !m.mayHoldChange(undo):
			// The undone change was not read, so there is nothing to correct.
			m.dropped[undo] = struct{}{}
		default:
			unmatched++
		}
	}
	if state != nil {
		state.keepWrites(m.live)
	}

	kept = make([]*DMLEvent, 0, len(events)-len(m.dropped))
	for _, ev := range events {
		if _, drop := m.dropped[cmp.Or(copyOf[ev], ev)]; !drop {
			kept = append(kept, ev)
		}
	}
	return kept, unmatched
}

// redoOrder returns the events and the LOB writes of a transaction sorted by
// redo position. LogMiner can return a row after later ones.
func redoOrder(state *TxnLOBState, events []*DMLEvent) []undoable {
	order := make([]undoable, 0, len(events))
	for _, ev := range events {
		order = append(order, undoable{redoPosition: redoPosition{ev.RSID, ev.SSN}, ev: ev})
	}
	if state != nil {
		for _, key := range sortedLobKeys(state.Accumulators) {
			order = state.Accumulators[key].appendUndoables(order)
		}
	}
	byPosition := func(a, b undoable) int {
		return cmp.Or(strings.Compare(a.rsid, b.rsid), cmp.Compare(a.ssn, b.ssn))
	}
	if !slices.IsSortedFunc(order, byPosition) {
		// Stable, so the writes of a LOB follow the event of the same redo record.
		slices.SortStableFunc(order, byPosition)
	}
	return slices.CompactFunc(order, func(a, b undoable) bool {
		return a.lob != nil && a.lob == b.lob && a.redoPosition == b.redoPosition
	})
}

// findCopies returns the events that are copies of an earlier event in order,
// each with the first copy. order is in redo order.
//
// A durable transaction cache keeps the rows of an open transaction over a
// restart. The connector then reads these rows again and adds them once more.
// LOB writes are not in that cache, so they have no copies.
func findCopies(order []undoable) map[*DMLEvent]*DMLEvent {
	copyOf := make(map[*DMLEvent]*DMLEvent)
	for i, c := range order {
		if c.ev == nil {
			continue
		}
		for _, prev := range slices.Backward(order[:i]) {
			if prev.redoPosition != c.redoPosition {
				break
			}
			// The rows of a bulk DELETE differ only in their ROW_ID. Rows with an
			// unknown ROW_ID were always seen to differ in position or SQL.
			if prev.ev != nil && prev.ev.RowID == c.ev.RowID && prev.ev.SQLRedo == c.ev.SQLRedo {
				copyOf[c.ev] = cmp.Or(copyOf[prev.ev], prev.ev)
				break
			}
		}
	}
	return copyOf
}

func (m *undoMatcher) add(c undoable) {
	m.live = append(m.live, c)
	if c.ev != nil {
		row := rowAddress{c.ev.Schema, c.ev.Table, c.ev.RowID}
		m.changes[row] = append(m.changes[row], c.ev)
	}
}

func (m *undoMatcher) isDropped(ev *DMLEvent) bool {
	_, dropped := m.dropped[ev]
	return dropped
}

// latestOf returns the latest change of a row that is not undone, or nil.
func (m *undoMatcher) latestOf(row rowAddress) *DMLEvent {
	changes := m.changes[row]
	for len(changes) > 0 && m.isDropped(changes[len(changes)-1]) {
		changes = changes[:len(changes)-1]
	}
	m.changes[row] = changes
	if len(changes) == 0 {
		return nil
	}
	return changes[len(changes)-1]
}

// mayHoldChange reports whether the change that undo undoes can be one that is
// not undone so far: one of the same row, or of a row with an unknown address.
func (m *undoMatcher) mayHoldChange(undo *DMLEvent) bool {
	return m.latestOf(rowAddress{undo.Schema, undo.Table, undo.RowID}) != nil ||
		m.latestOf(rowAddress{undo.Schema, undo.Table, ""}) != nil
}

// dropChange drops the change that undo undoes. It reports false when no change
// matches for certain.
func (m *undoMatcher) dropChange(undo *DMLEvent) bool {
	for len(m.live) > 0 && m.isDropped(m.live[len(m.live)-1].ev) {
		m.live = m.live[:len(m.live)-1]
	}

	start := -1
	if m.isLOBUndo(undo) {
		start = m.findLOBChange(undo)
	}
	onlyLOBs := IsLOBOnlyUpdate(undo, m.IsLOB)
	if start < 0 && !onlyLOBs {
		start = m.findLatestChange(undo)
	}
	if start >= 0 {
		for _, part := range m.live[start:] {
			if part.ev != nil {
				m.dropped[part.ev] = struct{}{}
			}
		}
		m.live = m.live[:start]
		return true
	}

	// The rows of one redo record can be undone in row order, so the change can
	// be below changes of other rows.
	if undo.RowID == "" || onlyLOBs {
		return false
	}
	change := m.latestOf(rowAddress{undo.Schema, undo.Table, undo.RowID})
	if change == nil || !m.undoes(undo, change) {
		return false
	}
	m.dropped[change] = struct{}{}
	return true
}

// findLatestChange returns the index in live where the latest change starts, or
// -1 when undo does not undo it. All rows above the start are its parts.
func (m *undoMatcher) findLatestChange(undo *DMLEvent) int {
	for i, c := range slices.Backward(m.live) {
		if c.lob != nil {
			if c.lob.Schema != undo.Schema || c.lob.Table != undo.Table {
				return -1
			}
			continue
		}
		if !m.canBePart(c.ev, undo) {
			return -1
		}
		if m.undoes(undo, c.ev) {
			return i
		}
		if !IsLOBOnlyUpdate(c.ev, m.IsLOB) {
			return -1
		}
	}
	return -1
}

// findLOBChange is findLatestChange for an undo row that isLOBUndo. Such a row
// tells the columns but not their old values in full, so the latest change
// matches only when it wrote LOBs in the same columns.
func (m *undoMatcher) findLOBChange(undo *DMLEvent) int {
	if !m.LOBWritesRead {
		return -1
	}
	missing := make(map[string]struct{}, len(undo.Data))
	for col := range undo.Data {
		if m.IsLOB(undo.Schema, undo.Table, col) {
			missing[col] = struct{}{}
		}
	}
	for i, c := range slices.Backward(m.live) {
		if c.lob != nil {
			if _, wanted := missing[c.lob.Column]; !wanted || c.noLocator || c.lob.Schema != undo.Schema || c.lob.Table != undo.Table {
				return -1
			}
			delete(missing, c.lob.Column)
		} else {
			if !m.canBePart(c.ev, undo) || !IsLOBOnlyUpdate(c.ev, m.IsLOB) {
				return -1
			}
			for col, val := range undo.Data {
				if val == nil && c.ev.OldValues[col] != nil {
					return -1
				}
			}
			for col := range c.ev.Data {
				if _, wanted := undo.Data[col]; !wanted {
					return -1
				}
				delete(missing, col)
			}
		}
		if len(missing) > 0 {
			continue
		}
		// An event at the same position is a part of the same change.
		if i > 0 && c.lob != nil && m.live[i-1].ev != nil && m.live[i-1].redoPosition == c.redoPosition {
			i--
			if ev := m.live[i].ev; !IsLOBOnlyUpdate(ev, m.IsLOB) && !m.undoes(undo, ev) {
				return -1
			}
		}
		return i
	}
	return -1
}

// canBePart reports whether ev can be a part of the change that undo undoes.
func (m *undoMatcher) canBePart(ev, undo *DMLEvent) bool {
	return !m.isDropped(ev) && ev.Schema == undo.Schema && ev.Table == undo.Table &&
		(ev.RowID == "" || ev.RowID == undo.RowID)
}

// inverse gives the operation that undoes an operation.
var inverse = map[Operation]Operation{OpInsert: OpDelete, OpUpdate: OpUpdate, OpDelete: OpInsert}

// undoes reports whether undo is the inverse of change and restores the old
// values of what it changed. LOB columns are not compared, because an undo row
// can omit a LOB or show it as empty.
func (r UndoResolver) undoes(undo, change *DMLEvent) bool {
	if undo.Operation != inverse[change.Operation] {
		return false
	}
	if change.Operation == OpInsert {
		return true // the undo of an INSERT has no values
	}
	// One changed column is enough. For a row over several blocks, the undo row
	// can have the columns of one block only.
	restored := change.Operation == OpDelete
	if IsLOBOnlyUpdate(change, r.IsLOB) {
		// When the old value of a LOB is NULL, the undo row sets all other
		// columns to the values they have. Then it must name the whole row, as
		// the undo of an UPDATE of these columns looks the same.
		for col := range change.OldValues {
			if _, named := undo.Data[col]; !named || r.IsLOB(change.Schema, change.Table, col) {
				return false
			}
		}
		restored = len(change.OldValues) > 0
	}
	for col, val := range undo.Data {
		if r.IsLOB(change.Schema, change.Table, col) {
			continue
		}
		old, logged := change.OldValues[col]
		_, changed := change.Data[col]
		// OldValues omits a column that was NULL, and, with key-only
		// supplemental logging, a column that did not change.
		if !logged && !changed {
			continue
		}
		if !valuesEqual(old, val) {
			return false
		}
		restored = restored || changed
	}
	return restored
}

// isLOBUndo reports whether an undo row can be the undo of a change that wrote
// only LOB columns. LogMiner can add a column that is NULL to such a row.
func (r UndoResolver) isLOBUndo(undo *DMLEvent) bool {
	var hasLOB bool
	for col, val := range undo.Data {
		isLOB := r.IsLOB(undo.Schema, undo.Table, col)
		if !isLOB && val != nil {
			return false
		}
		hasLOB = hasLOB || isLOB
	}
	return hasLOB && undo.Operation == OpUpdate
}

// IsLOBOnlyUpdate reports whether ev is an UPDATE that sets only LOB columns.
// isLOB tells which columns are LOBs.
func IsLOBOnlyUpdate(ev *DMLEvent, isLOB func(schema, table, column string) bool) bool {
	if ev.Operation != OpUpdate || len(ev.Data) == 0 {
		return false
	}
	for col := range ev.Data {
		if !isLOB(ev.Schema, ev.Table, col) {
			return false
		}
	}
	return true
}
