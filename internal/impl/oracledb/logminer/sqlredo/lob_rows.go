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

	// locs are the locator fingerprints the row has had, which is what a
	// DELETE of the row is remembered under. idents are the non-NULL locator
	// column values behind each of them, for a locator that names fewer
	// columns.
	locs   []fingerprint
	idents []map[string]any

	// locFp is the locator fingerprint of the row's current image, if any.
	locFp    fingerprint
	locKeyed bool

	// deleted is set once a DELETE removed the row.
	deleted bool
}

// keyTakeover is an INSERT or an UPDATE that took a locator fingerprint over
// from another row that had left it. Writes of the fingerprint before boundary
// belong to from, those after it, up to the next takeover, to to. A row may be
// to of one takeover and from or to of others.
type keyTakeover struct {
	boundary *DMLEvent
	from, to int
}

// keyDelete is a DELETE and its order among the transaction's events.
type keyDelete struct {
	ev  *DMLEvent
	seq int
}

// tableColumns are the columns the fingerprints of a table are made of. Fixing
// them per table and dropping NULL columns keeps a row at two fingerprints
// however many NULL patterns the WHERE clauses have.
type tableColumns struct {
	// loc is the union of the accumulators' PKValues columns, dml of the
	// UPDATE and DELETE OldValues columns.
	loc, dml map[string]struct{}
}

// TxnRows resolves the identity of the rows a transaction touches. The redo of
// one row identifies it by different columns over time: an UPDATE changes a
// column of the WHERE clause, and a locator omits NULL, DATE and RAW columns.
// The resolver follows each row through the transaction's DML and gives it one
// row id, which events and LOB accumulators share.
//
// A row has two fingerprints, its image restricted to the table's locator or
// DML columns with NULL columns left out, which is what the WHERE clause of a
// locator or an UPDATE lists. With ALL COLUMNS supplemental logging every
// non-NULL column is in the WHERE, so the fingerprints of one row agree. With
// key-only logging (PRIMARY KEY) the WHERE clauses of one row list different
// columns, such as the key alone for a user's UPDATE and the key and a tag for
// Oracle's own. When the exact lookup misses, the row is then the single one
// of the table that has every non-NULL column of the WHERE with an equal value:
// in its current image for an UPDATE or DELETE, in the image it had at any time
// for a locator. No match, or more than one, as under key reuse, leaves the
// event or locator with a row of its own.
//
// The lookups by subset run only for tables without ALL COLUMNS logging (see
// RowOptions). With it a column missing from a WHERE clause is NULL, not
// unlogged, so a subset match could bind an UPDATE to another row that happens
// to share the columns listed. Each lookup examines only the rows sharing a
// value with the WHERE clause, through a per-table index of column values, so
// the cost does not grow with the square of the transaction's rows.
//
// Where the resolver has a row id for both an event and an accumulator, it
// decides: equal ids are one row and different ids are two, whatever their key
// values say. Under key reuse two rows carry the same key at different times, so
// a value match would write one row's data into the other. Callers match by
// value only when one side has no row id. Where one row left a locator key and
// another took it over, apartRows records the pair for deleteOf.
//
// It is built at commit from the events in redo order, so it does not depend on
// what was buffered while the transaction ran.
type TxnRows struct {
	columns map[tableRef]*tableColumns
	rows    []*txnRow

	// byTable lists the rows of each table.
	byTable map[tableRef][]int

	// opts says which tables get the lookups by subset.
	opts RowOptions

	// values indexes, per table that gets the lookups by subset, the rows by
	// column value, so a lookup only examines rows sharing a value with the
	// WHERE clause.
	values map[tableRef]*valueIndex

	// current maps the DML fingerprints rows have now, history every locator
	// fingerprint a row ever had, the latest row winning.
	current map[fingerprint]int
	history map[fingerprint]int

	eventRow map[*DMLEvent]int

	// accRow groups the accumulators of one row.
	accRow      map[*LobAccumulator]int
	accByRowCol map[rowColumn]*LobAccumulator

	// deletes is the latest DELETE of each locator fingerprint, telling a
	// key's earlier writes from those of a re-insert.
	deletes map[fingerprint]keyDelete

	// vacated is the event by which a row left a locator fingerprint, until
	// another row takes it. takeovers lists the INSERTs and UPDATEs that took
	// each one over, in order, and apartRows the pairs of rows that held one.
	vacated   map[fingerprint]*DMLEvent
	takeovers map[fingerprint][]keyTakeover
	holders   map[fingerprint][]int
	apartRows map[[2]int]struct{}

	// events and accCount are what the resolver was built from, to detect
	// staleness.
	events   []*DMLEvent
	accCount int
}

// ResolveRows returns the row resolver for the transaction's events, reusing
// the one held by state when it still describes them. A nil state is allowed.
// The state's row options apply, see TxnLOBState.SetRowOptions.
func ResolveRows(state *TxnLOBState, events []*DMLEvent) *TxnRows {
	if state == nil {
		return buildTxnRows(nil, events)
	}
	return state.rowsFor(events)
}

// ResolveRowsWith is ResolveRows for a caller that may have no state, such as
// for a transaction without LOB accumulators. The options apply only then; a
// state carries its own.
func ResolveRowsWith(state *TxnLOBState, events []*DMLEvent, opts RowOptions) *TxnRows {
	if state == nil {
		return buildTxnRowsWith(nil, events, opts)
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

// sameRow reports whether the resolver gave acc and ev the same row id.
func (r *TxnRows) sameRow(acc *LobAccumulator, ev *DMLEvent) bool {
	if r == nil {
		return false
	}
	evRow, evKnown := r.eventRow[ev]
	if !evKnown {
		return false
	}
	accRow, accKnown := r.accRow[acc]
	return accKnown && evRow == accRow
}

// differ reports whether the resolver knows the rows of both acc and ev and
// they are not the same, so no value match may join them.
func (r *TxnRows) differ(acc *LobAccumulator, ev *DMLEvent) bool {
	if r == nil {
		return false
	}
	evRow, evKnown := r.eventRow[ev]
	accRow, accKnown := r.accRow[acc]
	return evKnown && accKnown && evRow != accRow
}

// apart reports whether acc and ev are known to be different rows that held
// the same locator key in turn.
func (r *TxnRows) apart(acc *LobAccumulator, ev *DMLEvent) bool {
	if r == nil || len(r.apartRows) == 0 {
		return false
	}
	evRow, evKnown := r.eventRow[ev]
	accRow, accKnown := r.accRow[acc]
	if !evKnown || !accKnown || evRow == accRow {
		return false
	}
	_, exists := r.apartRows[apartKey(evRow, accRow)]
	return exists
}

func apartKey(a, b int) [2]int {
	return [2]int{min(a, b), max(a, b)}
}

// takeOver records that row to took fp over from the row that left it at the
// vacated event. A row returning to its own key records nothing.
func (r *TxnRows) takeOver(fp fingerprint, to int) {
	boundary, vacated := r.vacated[fp]
	prev, held := r.history[fp]
	if !vacated || !held || prev == to {
		return
	}
	r.takeovers[fp] = append(r.takeovers[fp], keyTakeover{boundary: boundary, from: prev, to: to})
	delete(r.vacated, fp)
	if !slices.Contains(r.holders[fp], prev) {
		r.holders[fp] = append(r.holders[fp], prev)
	}
	for _, other := range r.holders[fp] {
		if other != to {
			r.apartRows[apartKey(other, to)] = struct{}{}
		}
	}
	if !slices.Contains(r.holders[fp], to) {
		r.holders[fp] = append(r.holders[fp], to)
	}
}

// takeOverByUpdate records that the UPDATE of row to moved it onto fp, from the
// fingerprint before. The resolver can split one real row in two, and a takeover
// between the halves would cut its writes apart, so it is recorded only when the
// previous holder of fp is provably another row. A live holder still at before
// is row to itself, as one row is at one locator at a time.
func (r *TxnRows) takeOverByUpdate(fp fingerprint, to int, before fingerprint) {
	prev, held := r.history[fp]
	if !held || prev == to {
		return
	}
	if holder := r.rows[prev]; !holder.deleted && holder.locKeyed && holder.locFp == before {
		return
	}
	r.takeOver(fp, to)
}

// deleteOf returns the latest DELETE of an earlier row that had one of acc's
// identities, or nil. Not returned are a DELETE of acc's own row, whose
// earlier writes belong to that row, and a DELETE of a row apart from acc's,
// whose writes splitTakenOver already separated.
func (r *TxnRows) deleteOf(acc *LobAccumulator) *DMLEvent {
	if r == nil || len(r.deletes) == 0 {
		return nil
	}
	ref := tableRef{acc.Schema, acc.Table}
	var latest keyDelete
	acc.matchesIdentity(func(pk map[string]any) bool {
		if del, exists := r.deletes[fingerprint{ref, FormatPKString(pk)}]; exists && !r.apart(acc, del.ev) && (latest.ev == nil || del.seq > latest.seq) {
			latest = del
		}
		return false
	})
	if latest.ev == nil || r.sameRow(acc, latest.ev) {
		return nil
	}
	return latest.ev
}

// accumulatorFor returns the accumulator of the column of the row.
func (r *TxnRows) accumulatorFor(row int, column string) *LobAccumulator {
	if r == nil {
		return nil
	}
	return r.accByRowCol[rowColumn{row, column}]
}

// belongsToRow reports whether ev changes the row acc belongs to. The resolver
// decides when it has a row id for both, otherwise byValue is tried against the
// identities the accumulator had.
func belongsToRow(rows *TxnRows, acc *LobAccumulator, ev *DMLEvent, byValue func(pk map[string]any) bool) bool {
	if rows.sameRow(acc, ev) {
		return true
	}
	return !rows.differ(acc, ev) && acc.matchesIdentity(byValue)
}

func buildTxnRows(state *TxnLOBState, events []*DMLEvent) *TxnRows {
	var opts RowOptions
	if state != nil {
		opts = state.rowOpts
	}
	return buildTxnRowsWith(state, events, opts)
}

func buildTxnRowsWith(state *TxnLOBState, events []*DMLEvent, opts RowOptions) *TxnRows {
	r := &TxnRows{
		opts:        opts,
		values:      make(map[tableRef]*valueIndex),
		columns:     make(map[tableRef]*tableColumns),
		byTable:     make(map[tableRef][]int),
		current:     make(map[fingerprint]int),
		history:     make(map[fingerprint]int),
		eventRow:    make(map[*DMLEvent]int),
		accRow:      make(map[*LobAccumulator]int),
		accByRowCol: make(map[rowColumn]*LobAccumulator),
		deletes:     make(map[fingerprint]keyDelete),
		vacated:     make(map[fingerprint]*DMLEvent),
		takeovers:   make(map[fingerprint][]keyTakeover),
		holders:     make(map[fingerprint][]int),
		apartRows:   make(map[[2]int]struct{}),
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
	r.collectColumns(keys, accs, events)

	for seq, ev := range events {
		ref := tableRef{ev.Schema, ev.Table}
		switch ev.Operation {
		case OpInsert:
			row := r.newRow(ref, ev.Data)
			r.rows[row].insert = ev
			r.eventRow[ev] = row
			if fp, ok := r.locatorOf(row); ok {
				r.takeOver(fp, row)
			}
			r.index(row)
		case OpUpdate, OpDelete:
			if len(ev.OldValues) == 0 {
				continue
			}
			row, found := r.resolveDML(ref, ev.OldValues)
			if !found && r.subsetLookups(ref) {
				row, found = r.liveRowBySubset(ref, ev.OldValues)
			}
			if found {
				r.setImage(row, ev.OldValues)
			} else {
				row = r.newRow(ref, ev.OldValues)
			}
			r.eventRow[ev] = row
			// Index the row as the WHERE clause names it, so a locator of that
			// identity finds it.
			r.index(row)
			if ev.Operation == OpUpdate {
				r.setImage(row, ev.Data)
				prev, wasKeyed := r.rows[row].locFp, r.rows[row].locKeyed
				if fp, ok := r.locatorOf(row); ok && wasKeyed && fp != prev {
					r.takeOverByUpdate(fp, row, prev)
				}
				r.index(row)
				if now := r.rows[row]; wasKeyed && (!now.locKeyed || now.locFp != prev) {
					r.vacated[prev] = ev
				}
				continue
			}
			if cur := r.rows[row]; cur.locKeyed {
				r.vacated[cur.locFp] = ev
			}
			r.rows[row].deleted = true
			// Remember the DELETE under every identity the row had.
			for _, fp := range r.rows[row].locs {
				r.deletes[fp] = keyDelete{ev: ev, seq: seq}
			}
			r.unindex(row)
		}
	}

	// An accumulator matching no row had no DML in this transaction, such as a
	// committed row whose CLOB is rewritten. Those with one identity form a row
	// no event answers to.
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
			continue
		}
		if r.subsetLookups(ref) {
			if row, found := r.rowByIdentitySubset(ref, acc.PKValues); found {
				r.accRow[acc] = row
				continue
			}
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

// collectColumns gathers the columns of the fingerprints of each table.
func (r *TxnRows) collectColumns(keys []LobKey, accs map[LobKey]*LobAccumulator, events []*DMLEvent) {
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
		if ev.Operation != OpUpdate && ev.Operation != OpDelete {
			continue
		}
		tc := columnsOf(ref)
		for col := range ev.OldValues {
			tc.dml[col] = struct{}{}
		}
	}
}

func (r *TxnRows) newRow(ref tableRef, image map[string]any) int {
	id := len(r.rows)
	r.byTable[ref] = append(r.byTable[ref], id)
	r.rows = append(r.rows, &txnRow{table: ref, image: make(map[string]any, len(image))})
	r.setImage(id, image)
	return id
}

// setImage merges values into the row's image, keeping the value index of its
// table in step. Only the table's DML columns are indexed: liveRowBySubset
// looks up the columns of an UPDATE or DELETE WHERE clause, and collectColumns
// has gathered those before any row is built. Formatting and indexing the rest
// would copy every inline LOB value for no lookup.
func (r *TxnRows) setImage(id int, values map[string]any) {
	row := r.rows[id]
	vi := r.valueIndexOf(row.table)
	var dml map[string]struct{}
	if tc := r.columns[row.table]; tc != nil {
		dml = tc.dml
	}
	for col, val := range values {
		if _, wanted := dml[col]; vi != nil && wanted && val != nil {
			formatted := formatValue(val)
			if old, exists := row.image[col]; !exists || old == nil || formatValue(old) != formatted {
				vi.image[colValue{col, formatted}] = append(vi.image[colValue{col, formatted}], id)
			}
		}
		row.image[col] = val
	}
}

// fingerprintOf formats the non-NULL columns of image that are in cols.
func fingerprintOf(ref tableRef, cols map[string]struct{}, image map[string]any) (fingerprint, bool) {
	restricted := restrictTo(cols, image)
	if len(restricted) == 0 {
		return fingerprint{}, false
	}
	return fingerprint{table: ref, value: FormatPKString(restricted)}, true
}

func restrictTo(cols map[string]struct{}, image map[string]any) map[string]any {
	restricted := make(map[string]any, len(cols))
	for col := range cols {
		if val := image[col]; val != nil {
			restricted[col] = val
		}
	}
	return restricted
}

// colValue is a column and the value fingerprints format it to.
type colValue struct {
	col, val string
}

// valueIndex lists the rows of one table by column value. image holds the
// values rows have had in their images, ident those in their locator
// identities. Entries are only added: a row that changed a value stays listed
// under the old one, so candidates are checked against the row itself.
type valueIndex struct {
	image, ident map[colValue][]int
}

func formatValue(val any) string {
	return fmt.Sprintf("%v", val)
}

// subsetLookups reports whether the lookups by subset run for ref. They are
// the resolver's answer to key-only supplemental logging, where a WHERE clause
// lists fewer columns than the row has. Under ALL COLUMNS logging a column
// missing from the WHERE is NULL rather than unlogged, so the lookups could
// only bind the event to the wrong row.
func (r *TxnRows) subsetLookups(ref tableRef) bool {
	return r.opts.AllColumns == nil || !r.opts.AllColumns(ref.schema, ref.table)
}

func (r *TxnRows) valueIndexOf(ref tableRef) *valueIndex {
	if !r.subsetLookups(ref) {
		return nil
	}
	vi := r.values[ref]
	if vi == nil {
		vi = &valueIndex{image: make(map[colValue][]int), ident: make(map[colValue][]int)}
		r.values[ref] = vi
	}
	return vi
}

// formatWanted formats the non-NULL columns of want once, for comparing with
// many images. It is nil when want has none.
func formatWanted(want map[string]any) map[string]string {
	var out map[string]string
	for col, val := range want {
		if val == nil {
			continue
		}
		if out == nil {
			out = make(map[string]string, len(want))
		}
		out[col] = formatValue(val)
	}
	return out
}

// containsValues reports whether image has every column of want with the
// value fingerprints format it to.
func containsValues(image map[string]any, want map[string]string) bool {
	for col, val := range want {
		have, exists := image[col]
		if !exists || have == nil || formatValue(have) != val {
			return false
		}
	}
	return true
}

// candidates returns the shortest list of rows in lists that share a column
// value with want, and false when some column of want has none, so no row has
// all of them.
func candidates(lists map[colValue][]int, want map[string]string) ([]int, bool) {
	var best []int
	first := true
	for col, val := range want {
		ids := lists[colValue{col, val}]
		if len(ids) == 0 {
			return nil, false
		}
		if first || len(ids) < len(best) {
			best, first = ids, false
		}
	}
	return best, !first
}

// liveRowBySubset finds the row an UPDATE or DELETE names when its OldValues
// list fewer columns than the table's DML fingerprints, as under key-only
// supplemental logging. It returns the one live row whose current image has all
// of them, and none when there are zero or several, so rows of a reused key
// stay apart. An UPDATE that lists every DML column is an exact lookup that
// already missed, so it is not searched.
//
// Only rows that share a value with the WHERE clause are examined, the ones of
// its rarest value, so a transaction of many rows is not searched in full for
// each of them.
func (r *TxnRows) liveRowBySubset(ref tableRef, oldValues map[string]any) (int, bool) {
	tc := r.columns[ref]
	vi := r.values[ref]
	if tc == nil || vi == nil || len(restrictTo(tc.dml, oldValues)) == len(tc.dml) {
		return 0, false
	}
	want := formatWanted(oldValues)
	ids, ok := candidates(vi.image, want)
	if !ok {
		return 0, false
	}
	found := -1
	for _, id := range ids {
		row := r.rows[id]
		if id == found || row.deleted || !containsValues(row.image, want) {
			continue
		}
		if found >= 0 {
			return 0, false
		}
		found = id
	}
	return found, found >= 0
}

// rowByIdentitySubset finds the row a locator names when its WHERE lists fewer
// columns than the table's locator fingerprints. It returns the one row that
// had all of them in one of its identities, so a locator of the key still finds
// the row after an UPDATE of another column. A deleted row is included, as the
// locator may precede the DELETE; a reused key makes two rows match, and then
// the locator keeps a row of its own. Rows are found through the value index,
// as in liveRowBySubset.
func (r *TxnRows) rowByIdentitySubset(ref tableRef, pk map[string]any) (int, bool) {
	tc := r.columns[ref]
	vi := r.values[ref]
	if tc == nil || vi == nil || len(restrictTo(tc.loc, pk)) == len(tc.loc) {
		return 0, false
	}
	want := formatWanted(pk)
	ids, ok := candidates(vi.ident, want)
	if !ok {
		return 0, false
	}
	found := -1
	for _, id := range ids {
		if id == found || !slices.ContainsFunc(r.rows[id].idents, func(ident map[string]any) bool { return containsValues(ident, want) }) {
			continue
		}
		if found >= 0 {
			return 0, false
		}
		found = id
	}
	return found, found >= 0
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

// locatorOf returns the locator fingerprint of the row's image.
func (r *TxnRows) locatorOf(id int) (fingerprint, bool) {
	row := r.rows[id]
	tc := r.columns[row.table]
	if tc == nil {
		return fingerprint{}, false
	}
	return fingerprintOf(row.table, tc.loc, row.image)
}

// index records the fingerprints of the row's image after a change: the
// locator one in the history, which keeps earlier identities, and the DML one
// in the current index.
func (r *TxnRows) index(id int) {
	r.unindex(id)
	row := r.rows[id]
	tc := r.columns[row.table]
	if tc == nil {
		return
	}
	row.locKeyed = false
	if fp, ok := fingerprintOf(row.table, tc.loc, row.image); ok {
		r.history[fp] = id
		delete(r.vacated, fp)
		row.locFp, row.locKeyed = fp, true
		if !slices.Contains(row.locs, fp) {
			row.locs = append(row.locs, fp)
			ident := restrictTo(tc.loc, row.image)
			row.idents = append(row.idents, ident)
			if vi := r.valueIndexOf(row.table); vi != nil {
				for col, val := range ident {
					key := colValue{col, formatValue(val)}
					vi.ident[key] = append(vi.ident[key], id)
				}
			}
		}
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

// currentIdentity returns pk with its columns as the row has them after the
// transaction's updates. A column the image does not know is kept, and a NULL
// one is dropped, as a locator does not capture it.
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
// UPDATE ev into the INSERT of the same row. When rowKnown is true the outcome
// is final: merged is false for a row with no INSERT in the transaction, and the
// caller must not look for another row's INSERT by key value. Only when rowKnown
// is false does the caller fall back to MergeFinalInlineLOBValues. As there, an
// empty []byte placeholder is applied only when the UPDATE has key values.
func MergeFinalInlineLOBValuesByRow(rows *TxnRows, ev *DMLEvent, lobData map[string]any, log *service.Logger) (merged, rowKnown bool) {
	row, exists := rows.RowOfEvent(ev)
	if !exists {
		return false, false
	}
	insert := rows.InsertOf(row)
	if insert == nil {
		return false, true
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
	return true, true
}
