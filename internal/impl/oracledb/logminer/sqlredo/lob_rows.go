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
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fingerprint is the value of a row restricted to the columns of one family
// (locator or DML) of a table.
type fingerprint struct {
	table tableRef
	value string
}

// rowColumn identifies the LOB column of one row.
type rowColumn struct {
	row    int
	column string
}

type txnRow struct {
	table  tableRef
	image  map[string]any
	insert *DMLEvent

	// dmlKey is the DML fingerprint the row is indexed under, if any.
	dmlKey   fingerprint
	dmlKeyed bool
	// opaque marks a row that an UPDATE or DELETE created because it matched
	// no row, in a table that also has INSERTs. It may be a row the resolver
	// failed to match to one of them, so neither events nor accumulators are
	// given its id as a definite answer; they fall back to value matching.
	opaque bool
}

// tableColumns are the columns the fingerprints of a table are made of.
// Fixing them per table, and dropping NULL columns from the fingerprint, keeps
// the number of fingerprints per row at two however many NULL patterns the
// table's WHERE clauses have.
type tableColumns struct {
	// loc is the union of the columns of the accumulators' PKValues, dml of
	// the UPDATE and DELETE OldValues.
	loc, dml map[string]struct{}
}

// TxnRows resolves the identity of the rows a transaction touches. The redo of
// one row identifies it by different columns over time: an UPDATE changes a
// column of the WHERE clause, and a locator omits NULL, DATE and RAW columns.
// Instead of reconstructing the identity separately wherever rows are
// matched, the resolver follows each row through the transaction's DML and
// gives it one row id, which events and LOB accumulators share.
//
// A row has two fingerprints, each its image restricted to the table's
// locator or DML columns with NULL columns left out, which is what the WHERE
// clause of a locator or an UPDATE lists. This relies on ALL COLUMNS
// supplemental logging, which the connector requires: then every non-NULL
// column is in the WHERE. When a fingerprint does not match anyway, the event
// or accumulator has no row id and the callers fall back to matching by
// value, so a resolver miss never blocks that match.
//
// It is built at commit, from the events in redo order, so that it does not
// depend on what was buffered while the transaction ran.
type TxnRows struct {
	columns map[tableRef]*tableColumns
	rows    []*txnRow

	// current maps the DML fingerprints a row has now, history every locator
	// fingerprint a row ever had, the latest row winning.
	current map[fingerprint]int
	history map[fingerprint]int

	eventRow map[*DMLEvent]int

	// accRow groups the accumulators of one row, which placed narrows to those
	// the resolver matched to a row of the DML. Only placed ones answer
	// sameRow, the others are matched by value.
	accRow      map[*LobAccumulator]int
	placed      map[*LobAccumulator]struct{}
	accByRowCol map[rowColumn]*LobAccumulator

	// events and accCount are what the resolver was built from, to tell when
	// it is stale.
	events   []*DMLEvent
	accCount int
}

// ResolveRows returns the row resolver for the transaction's events, reusing
// the one held by state when it still describes them. Events appended since
// are unknown to it. A nil state is allowed.
func ResolveRows(state *TxnLOBState, events []*DMLEvent) *TxnRows {
	if state == nil {
		return buildTxnRows(nil, events)
	}
	return state.rowsFor(events)
}

func (s *TxnLOBState) rowsFor(events []*DMLEvent) *TxnRows {
	if s.rows != nil && s.rows.describes(s, events) {
		return s.rows
	}
	s.rows = buildTxnRows(s, events)
	return s.rows
}

func (r *TxnRows) describes(state *TxnLOBState, events []*DMLEvent) bool {
	n := len(r.events)
	if r.accCount != len(state.Accumulators) || len(events) < n {
		return false
	}
	return n == 0 || (events[0] == r.events[0] && events[n-1] == r.events[n-1])
}

// RowOfEvent returns the row id of a DML event.
func (r *TxnRows) RowOfEvent(ev *DMLEvent) (int, bool) {
	if r == nil {
		return 0, false
	}
	row, exists := r.eventRow[ev]
	return row, exists
}

// InsertOf returns the INSERT that created the row in this transaction, or nil.
func (r *TxnRows) InsertOf(row int) *DMLEvent {
	if r == nil || row < 0 || row >= len(r.rows) {
		return nil
	}
	return r.rows[row].insert
}

// sameRow reports whether acc and ev are the same row, and whether the
// resolver knows both.
func (r *TxnRows) sameRow(acc *LobAccumulator, ev *DMLEvent) (same, known bool) {
	if r == nil {
		return false, false
	}
	evRow, evKnown := r.eventRow[ev]
	if !evKnown {
		return false, false
	}
	if _, placed := r.placed[acc]; !placed {
		return false, false
	}
	return evRow == r.accRow[acc], true
}

// accumulatorFor returns the accumulator of the column of the row.
func (r *TxnRows) accumulatorFor(row int, column string) *LobAccumulator {
	if r == nil {
		return nil
	}
	return r.accByRowCol[rowColumn{row, column}]
}

// belongsToRow reports whether ev is a change of the row acc belongs to.
// Without a row id on both sides it falls back to byValue.
func belongsToRow(rows *TxnRows, acc *LobAccumulator, ev *DMLEvent, byValue func() bool) bool {
	if same, known := rows.sameRow(acc, ev); known {
		return same
	}
	return byValue()
}

func buildTxnRows(state *TxnLOBState, events []*DMLEvent) *TxnRows {
	r := &TxnRows{
		columns:     make(map[tableRef]*tableColumns),
		current:     make(map[fingerprint]int),
		history:     make(map[fingerprint]int),
		eventRow:    make(map[*DMLEvent]int),
		accRow:      make(map[*LobAccumulator]int),
		placed:      make(map[*LobAccumulator]struct{}),
		accByRowCol: make(map[rowColumn]*LobAccumulator),
		events:      events,
	}
	var (
		keys []LobKey
		accs map[LobKey]*LobAccumulator
	)
	if state != nil {
		accs = state.Accumulators
		keys = sortedLobKeys(accs)
		r.accCount = len(accs)
	}
	hasInsert := r.collectColumns(keys, accs, events)

	for _, ev := range events {
		ref := tableRef{ev.Schema, ev.Table}
		switch ev.Operation {
		case OpInsert:
			row := r.newRow(ref, ev.Data)
			r.rows[row].insert = ev
			r.eventRow[ev] = row
			r.index(row)
		case OpUpdate, OpDelete:
			if len(ev.OldValues) == 0 {
				continue
			}
			row, found := r.resolveDML(ref, ev.OldValues)
			if found {
				maps.Copy(r.rows[row].image, ev.OldValues)
			} else {
				row = r.newRow(ref, ev.OldValues)
				r.rows[row].opaque = hasInsert[ref]
			}
			if !r.rows[row].opaque {
				r.eventRow[ev] = row
			}
			// Index the row as the WHERE clause names it, before the UPDATE
			// changes it, so that a locator of that identity finds the row.
			r.index(row)
			if ev.Operation == OpUpdate {
				maps.Copy(r.rows[row].image, ev.Data)
				r.index(row)
				continue
			}
			r.unindex(row)
		}
	}

	// An accumulator that matches no row had no DML in this transaction, such
	// as a committed row whose CLOB is rewritten. Those with the same identity
	// are grouped as one row, which no event answers to.
	own := make(map[rowIndexKey]int)
	for _, key := range keys {
		acc := accs[key]
		if len(acc.PKValues) == 0 {
			continue
		}
		ref := tableRef{acc.Schema, acc.Table}
		pkString := FormatPKString(acc.PKValues)
		if row, found := r.history[fingerprint{ref, pkString}]; found {
			r.accRow[acc] = row
			if !r.rows[row].opaque {
				r.placed[acc] = struct{}{}
			}
			continue
		}
		ik := rowIndexKey{acc.Schema, acc.Table, pkString}
		row, found := own[ik]
		if !found {
			row = r.newRow(ref, acc.PKValues)
			own[ik] = row
		}
		r.accRow[acc] = row
	}
	r.rebind(accs)
	return r
}

// collectColumns gathers the columns of the fingerprints of each table, and
// reports the tables that have an INSERT.
func (r *TxnRows) collectColumns(keys []LobKey, accs map[LobKey]*LobAccumulator, events []*DMLEvent) map[tableRef]bool {
	hasInsert := make(map[tableRef]bool)
	columnsOf := func(ref tableRef) *tableColumns {
		tc := r.columns[ref]
		if tc == nil {
			tc = &tableColumns{loc: make(map[string]struct{}), dml: make(map[string]struct{})}
			r.columns[ref] = tc
		}
		return tc
	}
	for _, key := range keys {
		acc := accs[key]
		tc := columnsOf(tableRef{acc.Schema, acc.Table})
		for col := range acc.PKValues {
			tc.loc[col] = struct{}{}
		}
	}
	for _, ev := range events {
		ref := tableRef{ev.Schema, ev.Table}
		switch ev.Operation {
		case OpInsert:
			hasInsert[ref] = true
		case OpUpdate, OpDelete:
			tc := columnsOf(ref)
			for col := range ev.OldValues {
				tc.dml[col] = struct{}{}
			}
		}
	}
	return hasInsert
}

func (r *TxnRows) newRow(ref tableRef, image map[string]any) int {
	r.rows = append(r.rows, &txnRow{table: ref, image: maps.Clone(image)})
	if r.rows[len(r.rows)-1].image == nil {
		r.rows[len(r.rows)-1].image = make(map[string]any)
	}
	return len(r.rows) - 1
}

// fingerprintOf formats the non-NULL columns of image that are in cols.
func fingerprintOf(ref tableRef, cols map[string]struct{}, image map[string]any) (fingerprint, bool) {
	restricted := make(map[string]any, len(cols))
	for col := range cols {
		if val := image[col]; val != nil {
			restricted[col] = val
		}
	}
	if len(restricted) == 0 {
		return fingerprint{}, false
	}
	return fingerprint{table: ref, value: FormatPKString(restricted)}, true
}

// resolveDML returns the row that an UPDATE or DELETE names by its OldValues,
// in the current index.
func (r *TxnRows) resolveDML(ref tableRef, oldValues map[string]any) (int, bool) {
	tc := r.columns[ref]
	if tc == nil {
		return 0, false
	}
	fp, ok := fingerprintOf(ref, tc.dml, oldValues)
	if !ok {
		return 0, false
	}
	row, exists := r.current[fp]
	return row, exists
}

// index records the fingerprints of the row's image after a change: the
// locator one in the history, which keeps the identities the row had before, and
// the DML one in the current index.
func (r *TxnRows) index(id int) {
	r.unindex(id)
	row := r.rows[id]
	tc := r.columns[row.table]
	if tc == nil {
		return
	}
	if fp, ok := fingerprintOf(row.table, tc.loc, row.image); ok {
		r.history[fp] = id
	}
	if fp, ok := fingerprintOf(row.table, tc.dml, row.image); ok {
		r.current[fp] = id
		row.dmlKey, row.dmlKeyed = fp, true
	}
}

// unindex removes the row from the current index, keeping it in the history.
func (r *TxnRows) unindex(id int) {
	row := r.rows[id]
	if !row.dmlKeyed {
		return
	}
	if cur, exists := r.current[row.dmlKey]; exists && cur == id {
		delete(r.current, row.dmlKey)
	}
	row.dmlKeyed = false
}

// rebind rebuilds the accumulator-by-row index from accs.
func (r *TxnRows) rebind(accs map[LobKey]*LobAccumulator) {
	clear(r.accByRowCol)
	for _, acc := range accs {
		if row, exists := r.accRow[acc]; exists {
			r.accByRowCol[rowColumn{row, acc.Column}] = acc
		}
	}
}

// currentIdentity returns pk as the row identifies itself after the
// transaction's updates, for the columns pk has. A column the image does not
// know is kept, and one that is NULL is dropped, as a locator does not capture
// it.
func (r *TxnRows) currentIdentity(row int, pk map[string]any) map[string]any {
	image := r.rows[row].image
	var out map[string]any
	for col, old := range pk {
		val, known := image[col]
		if !known || (val != nil && fmt.Sprint(val) == fmt.Sprint(old)) {
			continue
		}
		if val == nil && len(pk) == 1 {
			continue
		}
		if out == nil {
			out = maps.Clone(pk)
		}
		if val == nil {
			delete(out, col)
			continue
		}
		out[col] = val
	}
	if len(out) == 0 {
		return pk
	}
	return out
}

func sortedLobKeys(accs map[LobKey]*LobAccumulator) []LobKey {
	return slices.SortedFunc(maps.Keys(accs), compareLobKeys)
}

func compareLobKeys(a, b LobKey) int {
	return cmp.Or(
		strings.Compare(a.Schema, b.Schema),
		strings.Compare(a.Table, b.Table),
		strings.Compare(a.Column, b.Column),
		strings.Compare(a.PKString, b.PKString),
	)
}

// MergeFinalInlineLOBValuesByRow merges the inline LOB values of the LOB-only
// UPDATE ev into the INSERT of the same row, so that the INSERT ends with the
// last value. It reports false when the resolver knows no such INSERT, and
// the caller falls back to MergeFinalInlineLOBValues.
//
// As there, an empty []byte placeholder is applied only when the UPDATE has
// key values.
func MergeFinalInlineLOBValuesByRow(rows *TxnRows, ev *DMLEvent, lobData map[string]any, log *service.Logger) bool {
	row, exists := rows.RowOfEvent(ev)
	if !exists {
		return false
	}
	insert := rows.InsertOf(row)
	if insert == nil {
		return false
	}
	applyEmpty := len(ev.OldValues) > 0
	for col, val := range lobData {
		if b, isBytes := val.([]byte); isBytes && len(b) == 0 && !applyEmpty {
			continue
		}
		insert.Data[col] = val
	}
	if log != nil {
		log.Debugf("inline LOB merge: set %d LOB columns into INSERT of the same row for %s.%s (pks=%v)", len(lobData), ev.Schema, ev.Table, ev.OldValues)
	}
	return true
}
