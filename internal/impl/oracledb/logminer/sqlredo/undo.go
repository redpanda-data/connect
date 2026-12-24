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

// rowAddress is the physical place of a row. An empty rowID means unknown.
type rowAddress struct {
	schema, table, rowID string
}

// DropUndone returns the events of a committed transaction without the changes
// that it undid itself, by ROLLBACK TO SAVEPOINT or because a statement failed.
// It does not modify events.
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
// An undo row that does not match for certain removes nothing. It stays in the
// result and is counted in unmatched.
//
// events can hold a row twice (see findCopies). A copy is kept or removed
// together with the first one.
//
// LogMiner returns no undo row for some changes, which are still delivered:
//
//   - A change to an index-organized table.
//   - A direct-path INSERT.
//   - An UPDATE of a row stored in several blocks, when it changes no column in
//     the first one.
func DropUndone(events []*DMLEvent) (kept []*DMLEvent, unmatched int) {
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

	var (
		dropped = make(map[*DMLEvent]struct{}, 2*undoRows)
		// changes holds the changes of each row that are not undone so far.
		changes = make(map[rowAddress][]*DMLEvent)
		sorted  = inRedoOrder(events)
		copyOf  = findCopies(sorted)
	)
	for _, ev := range sorted {
		if copyOf[ev] != nil {
			continue
		}
		row := rowAddress{ev.Schema, ev.Table, ev.RowID}
		ofRow := changes[row]
		if !ev.Undo {
			changes[row] = append(ofRow, ev)
			continue
		}
		switch last := len(ofRow) - 1; {
		case last >= 0 && row.rowID != "" && undoes(ev, ofRow[last]):
			dropped[ev], dropped[ofRow[last]] = struct{}{}, struct{}{}
			changes[row] = ofRow[:last]
		case last < 0 && len(changes[rowAddress{ev.Schema, ev.Table, ""}]) == 0:
			// The undone change was not read, so there is nothing to correct.
			dropped[ev] = struct{}{}
		default:
			unmatched++
		}
	}

	kept = make([]*DMLEvent, 0, len(events)-len(dropped))
	for _, ev := range events {
		if _, drop := dropped[cmp.Or(copyOf[ev], ev)]; !drop {
			kept = append(kept, ev)
		}
	}
	return kept, unmatched
}

// inRedoOrder returns events sorted by redo position. LogMiner can return a row
// after later ones.
func inRedoOrder(events []*DMLEvent) []*DMLEvent {
	byPosition := func(a, b *DMLEvent) int {
		return cmp.Or(strings.Compare(a.RSID, b.RSID), cmp.Compare(a.SSN, b.SSN))
	}
	if slices.IsSortedFunc(events, byPosition) {
		return events
	}
	sorted := slices.Clone(events)
	slices.SortStableFunc(sorted, byPosition)
	return sorted
}

// findCopies returns the events that are copies of an earlier event in sorted,
// each with the first copy. sorted is in redo order.
//
// A durable transaction cache keeps the rows of an open transaction over a
// restart. The connector then reads these rows again and adds them once more.
func findCopies(sorted []*DMLEvent) map[*DMLEvent]*DMLEvent {
	copyOf := make(map[*DMLEvent]*DMLEvent)
	for i, ev := range sorted {
		for _, prev := range slices.Backward(sorted[:i]) {
			if prev.RSID != ev.RSID || prev.SSN != ev.SSN {
				break
			}
			// The rows of a bulk DELETE differ only in their ROW_ID. Rows with an
			// unknown ROW_ID were always seen to differ in position or SQL.
			if prev.RowID == ev.RowID && prev.SQLRedo == ev.SQLRedo {
				copyOf[ev] = cmp.Or(copyOf[prev], prev)
				break
			}
		}
	}
	return copyOf
}

// inverse gives the operation that undoes an operation.
var inverse = map[Operation]Operation{OpInsert: OpDelete, OpUpdate: OpUpdate, OpDelete: OpInsert}

// undoes reports whether undo is the inverse of change and restores the old
// values of what it changed.
func undoes(undo, change *DMLEvent) bool {
	if undo.Operation != inverse[change.Operation] {
		return false
	}
	if change.Operation == OpInsert {
		return true // the undo of an INSERT has no values
	}
	// One changed column is enough. For a row over several blocks, the undo row
	// can have the columns of one block only.
	restored := change.Operation == OpDelete
	for col, val := range undo.Data {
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
