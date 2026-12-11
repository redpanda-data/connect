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

// maxColumnSetsPerTable bounds the column sets a table is identified by, so
// that a transaction with many differently shaped WHERE clauses stays cheap.
const maxColumnSetsPerTable = 8

// columnSet is a set of columns that identifies a row, sorted by name.
type columnSet struct {
	cols []string
	id   string
}

// fingerprint is the value of one column set of a row.
type fingerprint struct {
	table tableRef
	set   string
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
	keys   []fingerprint
	insert *DMLEvent

	// seen holds every value a key column of the row ever had, which the
	// history lookups check a candidate against.
	seen map[string]map[string]struct{}
}

// TxnRows resolves the identity of the rows a transaction touches. The redo of
// one row identifies it by different columns over time: an UPDATE changes a
// column of the WHERE clause, and a locator omits NULL, DATE and RAW columns.
// Instead of reconstructing the identity separately wherever rows are
// matched, the resolver follows each row through the transaction's DML and
// gives it one row id, which events and LOB accumulators share.
//
// It is built at commit, from the events in redo order, so that it does not
// depend on what was buffered while the transaction ran.
type TxnRows struct {
	sets map[tableRef][]columnSet
	rows []*txnRow

	// keyCols are the columns of the column sets of a table.
	keyCols map[tableRef]map[string]struct{}

	// current maps the fingerprints a row has now, history every fingerprint a
	// row ever had, the latest row winning.
	current map[fingerprint]int
	history map[fingerprint]int

	eventRow    map[*DMLEvent]int
	accRow      map[*LobAccumulator]int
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
	accRow, accKnown := r.accRow[acc]
	if !evKnown || !accKnown {
		return false, false
	}
	return evRow == accRow, true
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
		current:     make(map[fingerprint]int),
		history:     make(map[fingerprint]int),
		eventRow:    make(map[*DMLEvent]int),
		accRow:      make(map[*LobAccumulator]int),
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
	r.collectColumnSets(keys, accs, events)

	for _, ev := range events {
		ref := tableRef{ev.Schema, ev.Table}
		switch ev.Operation {
		case OpInsert:
			row := r.newRow(ref, ev.Data)
			r.rows[row].insert = ev
			r.eventRow[ev] = row
			r.reindex(row)
		case OpUpdate, OpDelete:
			if len(ev.OldValues) == 0 {
				continue
			}
			row, found := r.resolve(ref, ev.OldValues, false)
			if found {
				r.assign(row, ev.OldValues)
			} else {
				row = r.newRow(ref, ev.OldValues)
			}
			r.eventRow[ev] = row
			// Index the row as the WHERE clause names it, before the UPDATE
			// changes it, so that a locator of that identity finds the row.
			r.reindex(row)
			if ev.Operation == OpUpdate {
				r.assign(row, ev.Data)
				r.reindex(row)
				continue
			}
			r.unindex(row)
		}
	}

	// An accumulator that matches no row had no DML in this transaction, such
	// as a committed row whose CLOB is rewritten. Those with the same identity
	// are one row.
	own := make(map[rowIndexKey]int)
	for _, key := range keys {
		acc := accs[key]
		if len(acc.PKValues) == 0 {
			continue
		}
		ref := tableRef{acc.Schema, acc.Table}
		row, found := r.resolve(ref, acc.PKValues, true)
		if !found {
			ik := rowIndexKey{acc.Schema, acc.Table, FormatPKString(acc.PKValues)}
			if row, found = own[ik]; !found {
				row = r.newRow(ref, acc.PKValues)
				own[ik] = row
			}
		}
		r.accRow[acc] = row
	}
	r.rebind(accs)
	return r
}

// collectColumnSets picks the column sets rows are identified by: the key sets
// of the accumulators, then of the UPDATE and DELETE WHERE clauses, up to
// maxColumnSetsPerTable per table.
func (r *TxnRows) collectColumnSets(keys []LobKey, accs map[LobKey]*LobAccumulator, events []*DMLEvent) {
	r.sets = make(map[tableRef][]columnSet)
	r.keyCols = make(map[tableRef]map[string]struct{})
	seen := make(map[tableRef]map[string]struct{})
	add := func(ref tableRef, values map[string]any) {
		if len(values) == 0 {
			return
		}
		cols := slices.Sorted(maps.Keys(values))
		id := strings.Join(cols, "\x00")
		if _, exists := seen[ref][id]; exists || len(r.sets[ref]) >= maxColumnSetsPerTable {
			return
		}
		if seen[ref] == nil {
			seen[ref] = make(map[string]struct{})
		}
		seen[ref][id] = struct{}{}
		r.sets[ref] = append(r.sets[ref], columnSet{cols: cols, id: id})
		if r.keyCols[ref] == nil {
			r.keyCols[ref] = make(map[string]struct{})
		}
		for _, col := range cols {
			r.keyCols[ref][col] = struct{}{}
		}
	}
	for _, key := range keys {
		acc := accs[key]
		add(tableRef{acc.Schema, acc.Table}, acc.PKValues)
	}
	for _, ev := range events {
		if ev.Operation == OpUpdate || ev.Operation == OpDelete {
			add(tableRef{ev.Schema, ev.Table}, ev.OldValues)
		}
	}
	// The widest set is the most specific, so it is tried first. The sort is
	// stable to keep the priority above among sets of the same width.
	for _, sets := range r.sets {
		slices.SortStableFunc(sets, func(a, b columnSet) int { return cmp.Compare(len(b.cols), len(a.cols)) })
	}
}

func (r *TxnRows) newRow(ref tableRef, image map[string]any) int {
	r.rows = append(r.rows, &txnRow{
		table: ref,
		image: make(map[string]any, len(image)),
		seen:  make(map[string]map[string]struct{}),
	})
	row := len(r.rows) - 1
	r.assign(row, image)
	return row
}

// assign overlays values onto the row's image.
func (r *TxnRows) assign(id int, values map[string]any) {
	row := r.rows[id]
	maps.Copy(row.image, values)
	for col := range r.keyCols[row.table] {
		val, exists := values[col]
		if !exists {
			continue
		}
		if row.seen[col] == nil {
			row.seen[col] = make(map[string]struct{})
		}
		row.seen[col][fmt.Sprint(val)] = struct{}{}
	}
}

// consistent reports whether values contradict no key column of the row: with
// the row's current image for a lookup of the current index, with any value the
// column ever had for a lookup of the history. It stops a narrower column set
// from matching a row that the wider set it also holds tells apart.
func (r *TxnRows) consistent(id int, values map[string]any, history bool) bool {
	row := r.rows[id]
	for col := range r.keyCols[row.table] {
		val, exists := values[col]
		if !exists {
			continue
		}
		if history {
			if seen := row.seen[col]; len(seen) > 0 {
				if _, ok := seen[fmt.Sprint(val)]; !ok {
					return false
				}
			}
			continue
		}
		if cur, known := row.image[col]; known && fmt.Sprint(cur) != fmt.Sprint(val) {
			return false
		}
	}
	return true
}

func fingerprintOf(ref tableRef, set columnSet, values map[string]any) (fingerprint, bool) {
	var sb strings.Builder
	for i, col := range set.cols {
		val, exists := values[col]
		if !exists {
			return fingerprint{}, false
		}
		if i > 0 {
			sb.WriteByte(';')
		}
		fmt.Fprintf(&sb, "%s=%v", col, val)
	}
	return fingerprint{table: ref, set: set.id, value: sb.String()}, true
}

// resolve returns the row that values identify under the widest column set
// that values holds all columns of, looking in the current index or the
// history.
func (r *TxnRows) resolve(ref tableRef, values map[string]any, history bool) (int, bool) {
	index := r.current
	if history {
		index = r.history
	}
	for _, set := range r.sets[ref] {
		fp, ok := fingerprintOf(ref, set, values)
		if !ok {
			continue
		}
		if row, exists := index[fp]; exists && r.consistent(row, values, history) {
			return row, true
		}
	}
	return 0, false
}

// reindex records the fingerprints of the row's image after a change.
func (r *TxnRows) reindex(id int) {
	r.unindex(id)
	row := r.rows[id]
	for _, set := range r.sets[row.table] {
		fp, ok := fingerprintOf(row.table, set, row.image)
		if !ok {
			continue
		}
		r.current[fp] = id
		r.history[fp] = id
		row.keys = append(row.keys, fp)
	}
}

// unindex removes the row from the current index, keeping it in the history.
func (r *TxnRows) unindex(id int) {
	row := r.rows[id]
	for _, fp := range row.keys {
		if cur, exists := r.current[fp]; exists && cur == id {
			delete(r.current, fp)
		}
	}
	row.keys = row.keys[:0]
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
