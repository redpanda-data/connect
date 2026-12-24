// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// FormatPKString returns a deterministic string representation of a PK values
// map suitable for use as a map key. Keys are sorted alphabetically and values
// are formatted as "K1=V1;K2=V2".
func FormatPKString(pkValues map[string]any) string {
	keys := slices.Sorted(maps.Keys(pkValues))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+fmt.Sprintf("%v", pkValues[k]))
	}
	return strings.Join(parts, ";")
}

// LobKey uniquely identifies a LOB accumulator within a transaction.
// PKString is a stable string representation of the PK values map used as a map key.
type LobKey struct {
	Schema   string
	Table    string
	Column   string
	PKString string
}

// LobFragment is a single LOB_WRITE chunk with its 1-based Oracle offset.
type LobFragment struct {
	Offset int64
	Data   []byte

	// rsid and ssn are the redo position of the write. An empty rsid means
	// the position is unknown.
	rsid string
	ssn  int64
	// locator is the position of the LOB locator that the write follows.
	locator redoPosition
}

// redoPosition is the place of a row in the redo log: its RS_ID and SSN. An
// empty rsid means the position is unknown.
type redoPosition struct {
	rsid string
	ssn  int64
}

// lobTrim is a LOB_TRIM. applied is false when n > 0 and nothing was held to
// cut, which coalescing a split accumulator can still resolve. An empty rsid
// means the redo position is unknown.
type lobTrim struct {
	n       int64
	applied bool
	rsid    string
	ssn     int64
	locator redoPosition
}

// LobAccumulator collects the writes to one LOB column value in redo order
// and assembles them on commit. A later fragment overwrites an earlier one at
// the same offsets, and a LOB_TRIM cuts the value held so far (see TrimTo).
type LobAccumulator struct {
	Schema    string
	Table     string
	Column    string
	IsBinary  bool
	PKValues  map[string]any
	Fragments []LobFragment

	// trims records every LOB_TRIM received, in order.
	trims []lobTrim

	// raw holds the fragments as received, uncut, from the first LOB_TRIM on
	// (rawKept). A trim is applied as it is read, and rows that traded a
	// locator key share one accumulator, so a trim of one row also cuts the
	// other's fragments. splitTakenOver replays each row's operations from
	// raw to undo that. Data is shared with Fragments.
	raw     []LobFragment
	rawKept bool

	// identities are the PKValues the accumulator, and those joined into it,
	// had before CoalesceRekeyedLOBs refreshed them. The row's inline UPDATEs
	// and INSERT are keyed by these.
	identities []map[string]any

	// emptied is set by a trim to zero: the value is empty, not unknown.
	emptied bool
	// lastWriteRSID and lastWriteSSN are the redo position of the latest
	// LOB_WRITE or LOB_TRIM.
	lastWriteRSID string
	lastWriteSSN  int64

	// locator is the position of the latest LOB locator.
	locator redoPosition
}

// AddFragment appends a fragment of unknown redo position.
func (a *LobAccumulator) AddFragment(offset int64, data []byte) {
	f := LobFragment{Offset: offset, Data: data}
	a.Fragments = append(a.Fragments, f)
	if a.rawKept {
		a.raw = append(a.raw, f)
	}
}

// AddFragmentAt appends a fragment written at the given redo position.
func (a *LobAccumulator) AddFragmentAt(offset int64, data []byte, rsid string, ssn int64) {
	f := LobFragment{Offset: offset, Data: data, rsid: strings.TrimSpace(rsid), ssn: ssn, locator: a.locator}
	a.Fragments = append(a.Fragments, f)
	if a.rawKept {
		a.raw = append(a.raw, f)
	}
}

// TrimTo applies a LOB_TRIM to length n. n is in offset units: bytes for a
// BLOB, UTF-16 code units for a CLOB or NCLOB. A trim to zero empties the
// value. TrimTo reports false when n > 0 and no fragment is held at or before
// n, because the value Oracle trims is not held.
func (a *LobAccumulator) TrimTo(n int64) bool {
	return a.TrimToAt(n, "", 0)
}

// TrimToAt is TrimTo with the redo position of the trim, so that coalescing
// applies it only to the writes that precede it.
func (a *LobAccumulator) TrimToAt(n int64, rsid string, ssn int64) bool {
	if n >= 0 && !a.rawKept {
		a.raw, a.rawKept = slices.Clone(a.Fragments), true
	}
	applied := a.trimTo(n)
	if n >= 0 {
		a.trims = append(a.trims, lobTrim{n: n, applied: applied, rsid: strings.TrimSpace(rsid), ssn: ssn, locator: a.locator})
	}
	return applied
}

// FirstUnappliedTrim returns the length of the first recorded LOB_TRIM to a
// non-zero length that found nothing to cut.
func (a *LobAccumulator) FirstUnappliedTrim() (int64, bool) {
	for _, t := range a.trims {
		if t.n > 0 && !t.applied {
			return t.n, true
		}
	}
	return 0, false
}

func (a *LobAccumulator) trimTo(n int64) bool {
	switch {
	case n < 0:
		return false
	case n == 0:
		a.Fragments, a.emptied = nil, true
		return true
	}
	var applied bool
	a.Fragments, applied = a.trimFragments(a.Fragments, n, func(LobFragment) bool { return true })
	return applied
}

// trimFragments cuts, in place, the fragments for which applies is true to
// length n. It reports whether anything was cut: always for n == 0, otherwise
// when an applicable fragment starts at or before n.
func (a *LobAccumulator) trimFragments(frags []LobFragment, n int64, applies func(LobFragment) bool) ([]LobFragment, bool) {
	var keptCut bool
	kept := frags[:0]
	for _, f := range frags {
		if !applies(f) {
			kept = append(kept, f)
			continue
		}
		if n == 0 || !f.usableOffset() || f.Offset > n {
			continue
		}
		f.Data = a.prefixUnits(f.Data, n-(f.Offset-1))
		kept = append(kept, f)
		keptCut = true
	}
	clear(frags[len(kept):])
	return kept, n == 0 || keptCut
}

// prefixUnits returns the longest prefix of data that is at most units long,
// without splitting a character.
func (a *LobAccumulator) prefixUnits(data []byte, units int64) []byte {
	if a.IsBinary {
		return data[:min(int64(len(data)), units)]
	}
	var used int64
	for i := 0; i < len(data); {
		r, size := utf8.DecodeRune(data[i:])
		width := int64(1)
		if r >= supplementaryPlane {
			width = 2
		}
		if used+width > units {
			return data[:i]
		}
		used += width
		i += size
	}
	return data
}

// supplementaryPlane is the first code point that UTF-16 encodes as a pair.
const supplementaryPlane = 0x10000

// SetLastWrite records the redo position of the latest write or trim.
// An empty rsid does not overwrite a known position.
func (a *LobAccumulator) SetLastWrite(rsid string, ssn int64) {
	rsid = strings.TrimSpace(rsid)
	if rsid == "" && a.lastWriteRSID != "" {
		return
	}
	a.lastWriteRSID, a.lastWriteSSN = rsid, ssn
}

// SetLocator records the redo position of a LOB locator. The writes and trims
// added next belong to it, and an undo row undoes them together.
func (a *LobAccumulator) SetLocator(rsid string, ssn int64) {
	a.locator = redoPosition{strings.TrimSpace(rsid), ssn}
}

// positionBefore reports whether the position (rsid, ssn) is known and strictly
// before ev's known position.
func positionBefore(rsid string, ssn int64, ev *DMLEvent) bool {
	return redoBefore(rsid, ssn, strings.TrimSpace(ev.RSID), ev.SSN)
}

// redoBefore reports whether position a is known and strictly before position
// b, which must be known too. RS_ID is fixed-width hex, so it compares as a
// string, and SSN breaks ties.
func redoBefore(aRSID string, aSSN int64, bRSID string, bSSN int64) bool {
	if aRSID == "" || bRSID == "" {
		return false
	}
	if c := strings.Compare(aRSID, bRSID); c != 0 {
		return c < 0
	}
	return aSSN < bSSN
}

// dropWritesBefore removes the fragments written before the keyed inline
// UPDATE ev of this column. The UPDATE replaces the value, and a LOB created
// afterwards has no LOB_TRIM to cut the older writes. Unknown positions change
// nothing.
func (a *LobAccumulator) dropWritesBefore(ev *DMLEvent) {
	kept := a.Fragments[:0]
	for _, f := range a.Fragments {
		if positionBefore(f.rsid, f.ssn, ev) {
			continue
		}
		kept = append(kept, f)
	}
	dropped := len(a.Fragments) > len(kept)
	clear(a.Fragments[len(kept):])
	a.Fragments = kept
	if positionBefore(a.lastWriteRSID, a.lastWriteSSN, ev) {
		a.emptied = false
	}
	if !dropped || len(kept) > 0 {
		return
	}
	// Trims after ev cut only the dropped writes, so reopen them for
	// applyTrimsToInline.
	for i, t := range a.trims {
		if t.rsid != "" && !positionBefore(t.rsid, t.ssn, ev) && t.n > 0 {
			a.trims[i].applied = false
		}
	}
}

// matchesIdentity reports whether match holds for the current PKValues or for
// any identity the accumulator had before they were refreshed.
func (a *LobAccumulator) matchesIdentity(match func(pk map[string]any) bool) bool {
	if match(a.PKValues) {
		return true
	}
	return slices.ContainsFunc(a.identities, match)
}

// dropBefore discards the writes and trims before the DELETE ev of the row's
// key, which belong to a life of the key that ended there. Unknown positions
// change nothing.
func (a *LobAccumulator) dropBefore(ev *DMLEvent) {
	a.trims = slices.DeleteFunc(a.trims, func(t lobTrim) bool {
		return positionBefore(t.rsid, t.ssn, ev)
	})
	a.dropWritesBefore(ev)
}

// hasValue reports whether there is a value to deliver, including an empty
// one after a trim to zero.
func (a *LobAccumulator) hasValue() bool {
	return len(a.Fragments) > 0 || a.emptied
}

// baseOnInline makes the inline value set by the UPDATE ev the base of the
// writes that follow it. A small value is logged inline in the UPDATE's SET and
// a later write holds only the new part, at an offset beyond 1, so without the
// base Assemble would pad the gap with spaces. Writes overlay the base. The
// base is cut by the LOB_TRIMs recorded after ev, and a trim to zero leaves
// none. It reports whether a base was added.
func (a *LobAccumulator) baseOnInline(ev *DMLEvent, inline any) bool {
	if len(a.Fragments) == 0 {
		return false
	}
	first := int64(math.MaxInt64)
	for _, f := range a.Fragments {
		if f.usableOffset() {
			first = min(first, f.Offset)
		}
	}
	if first <= 1 || first == math.MaxInt64 {
		return false
	}
	var base []byte
	switch v := inline.(type) {
	case string:
		base = []byte(v)
	case []byte:
		base = v
	}
	if len(base) == 0 {
		return false
	}
	var (
		cut     int64 = -1
		pending []int
	)
	for i, t := range a.trims {
		if t.n < 0 || positionBefore(t.rsid, t.ssn, ev) {
			continue
		}
		if t.n == 0 {
			return false
		}
		pending = append(pending, i)
		if cut < 0 || t.n < cut {
			cut = t.n
		}
	}
	if cut >= 0 {
		base = a.prefixUnits(base, cut)
	}
	if len(base) == 0 {
		return false
	}
	a.Fragments = slices.Insert(a.Fragments, 0, LobFragment{Offset: 1, Data: slices.Clone(base)})
	for _, i := range pending {
		a.trims[i].applied = true
	}
	return true
}

// applyTrimsToInline cuts the inline value set by the UPDATE ev to the
// shortest LOB_TRIM recorded after it. The value lives in the UPDATE, so a
// later trim arrives as a locator and a LOB_TRIM with no LOB_WRITE to cut. A
// trim at an unknown position counts as after ev.
func (a *LobAccumulator) applyTrimsToInline(ev *DMLEvent) {
	if len(a.Fragments) > 0 {
		return
	}
	var (
		cut     int64 = -1
		pending []int
	)
	for i, t := range a.trims {
		if t.n <= 0 || t.applied || positionBefore(t.rsid, t.ssn, ev) {
			continue
		}
		pending = append(pending, i)
		if cut < 0 || t.n < cut {
			cut = t.n
		}
	}
	if len(pending) == 0 {
		return
	}
	switch v := ev.Data[a.Column].(type) {
	case string:
		ev.Data[a.Column] = string(a.prefixUnits([]byte(v), cut))
	case []byte:
		ev.Data[a.Column] = v[:min(int64(len(v)), cut)]
	default:
		return
	}
	for _, i := range pending {
		a.trims[i].applied = true
	}
}

// supersedes reports whether the accumulator's value replaces the one the
// inline UPDATE ev sets for the column, the last write in redo order winning.
func (a *LobAccumulator) supersedes(ev *DMLEvent) bool {
	return a.hasValue() && a.writtenAtOrAfter(ev)
}

// DropSupersededInlineLOBs returns the data of the inline LOB-only UPDATE ev
// without the columns that an out-of-row write to the same row supersedes. The
// accumulator is found by row id when the state's resolver knows ev, then by
// the key of the UPDATE's WHERE clause, then by a scan in case the UPDATE and
// the locator format the PK differently. The two value lookups skip an
// accumulator the resolver knows to be another row than ev.
func DropSupersededInlineLOBs(state *TxnLOBState, ev *DMLEvent) map[string]any {
	if state == nil || len(state.Accumulators) == 0 {
		return ev.Data
	}
	var (
		kept     map[string]any
		pkString string
		rows     = state.currentRows()
	)
	row, byRow := rows.RowOfEvent(ev)
	if len(ev.OldValues) > 0 {
		pkString = FormatPKString(ev.OldValues)
	}
	for col := range ev.Data {
		var acc *LobAccumulator
		if byRow {
			acc = rows.accumulatorFor(row, col)
		}
		// The resolver may know the UPDATE but not its accumulator.
		if acc == nil && pkString != "" {
			// An empty key matches nothing, as in pkMatches.
			acc = state.Accumulators[LobKey{Schema: ev.Schema, Table: ev.Table, Column: col, PKString: pkString}]
			if rows.differ(acc, ev) {
				acc = nil
			}
		}
		if acc == nil {
			acc = state.scanForInlineLOB(rows, ev, col)
		}
		if acc == nil || !acc.supersedes(ev) {
			continue
		}
		if kept == nil {
			kept = maps.Clone(ev.Data)
		}
		delete(kept, col)
	}
	if kept == nil {
		return ev.Data
	}
	return kept
}

// currentRows returns the resolver when it still describes the accumulators.
func (s *TxnLOBState) currentRows() *TxnRows {
	if s.rows == nil || s.rows.accCount != len(s.Accumulators) {
		return nil
	}
	return s.rows
}

// scanForInlineLOB returns the accumulator for column col of the row ev
// updates, matched by PK values, or nil. An accumulator of another row, as the
// resolver knows it, is skipped.
func (s *TxnLOBState) scanForInlineLOB(rows *TxnRows, ev *DMLEvent, col string) *LobAccumulator {
	for _, acc := range s.Accumulators {
		if rows.differ(acc, ev) {
			continue
		}
		if acc.Column == col && acc.Schema == ev.Schema && acc.Table == ev.Table && acc.hasValue() && acc.matchesIdentity(func(pk map[string]any) bool { return pkMatches(ev.OldValues, pk) }) {
			return acc
		}
	}
	return nil
}

// writtenAtOrAfter reports whether the last write or trim came at or after ev
// in redo order. RS_ID is fixed-width hex, so it compares as a string, and SSN
// breaks ties. An unknown position on either side counts as true.
func (a *LobAccumulator) writtenAtOrAfter(ev *DMLEvent) bool {
	evRSID := strings.TrimSpace(ev.RSID)
	if a.lastWriteRSID == "" || evRSID == "" {
		return true
	}
	if c := strings.Compare(a.lastWriteRSID, evRSID); c != 0 {
		return c > 0
	}
	return a.lastWriteSSN >= ev.SSN
}

// usableOffset reports whether the fragment's 1-based offset can be positioned
// without indexing negatively (offset < 1) or overflowing int64 when computing its
// end position. Oracle LOB offsets are 1-based and bounded by the LOB size, so only
// corrupted redo fails this check.
//
// NOTE: this guards the two arithmetic crash paths (negative index, int64 overflow)
// but does not bound the resulting allocation: a corrupt-but-non-overflowing offset
// (e.g. 1<<50) still drives Assemble's allocation of the full LOB size to panic/OOM. Fully
// closing that requires a maximum-LOB-size policy and is tracked as a follow-up;
// legitimate Oracle output never produces such an offset.
func (f LobFragment) usableOffset() bool {
	return f.Offset >= 1 && f.Offset-1 <= math.MaxInt64-int64(len(f.Data))
}

// Assemble assembles all fragments into the final column value:
//   - BLOB → []byte (raw bytes placed by byte offset, gaps zero-filled)
//   - CLOB/NCLOB → string (placed by character offset, gaps space-filled)
//
// Where fragments overlap, the later fragment wins. Returns nil when there
// are no fragments, or an empty value after a trim to zero.
func (a *LobAccumulator) Assemble() any {
	if len(a.Fragments) == 0 {
		switch {
		case !a.emptied:
			return nil
		case a.IsBinary:
			return []byte{}
		default:
			return ""
		}
	}
	if a.IsBinary {
		return a.assembleBinary()
	}
	return a.assembleText()
}

func (a *LobAccumulator) assembleBinary() []byte {
	var totalLen int64
	for _, f := range a.Fragments {
		if !f.usableOffset() {
			continue // skip malformed offsets (< 1 or overflowing) rather than crashing
		}
		totalLen = max(totalLen, (f.Offset-1)+int64(len(f.Data)))
	}

	result := make([]byte, totalLen)
	for _, f := range a.Fragments {
		if !f.usableOffset() {
			continue
		}
		copy(result[f.Offset-1:], f.Data) // convert 1-based offset to 0-based
	}
	return result
}

// textSpan is a CLOB/NCLOB fragment positioned in characters: [start, end)
// are 0-based character positions and data is its UTF-8 encoding.
type textSpan struct {
	start, end int64
	data       []byte
}

// assembleText places CLOB/NCLOB fragments by character offset. Oracle
// declares dbms_lob.write offsets in characters (on 11g and 23ai, for CLOB and
// NCLOB alike), while the fragment data is UTF-8, so byte positions only line
// up for ASCII. Fragments that do not overlap, the usual case of sequential
// chunks, are concatenated in offset order without decoding; overlapping
// fragments go to assembleOverlappingText, where the later fragment wins.
func (a *LobAccumulator) assembleText() string {
	spans := make([]textSpan, 0, len(a.Fragments))
	for _, f := range a.Fragments {
		if !f.usableOffset() {
			continue // skip malformed offsets (< 1 or overflowing) rather than crashing
		}
		start := f.Offset - 1
		spans = append(spans, textSpan{start: start, end: start + int64(utf8.RuneCount(f.Data)), data: f.Data})
	}

	sorted := slices.Clone(spans)
	slices.SortStableFunc(sorted, func(x, y textSpan) int { return cmp.Compare(x.start, y.start) })

	var (
		size int64
		pos  int64
	)
	for _, s := range sorted {
		if s.start < pos {
			if s.start == s.end {
				continue // an empty fragment inside existing data changes nothing
			}
			return assembleOverlappingText(spans)
		}
		size += (s.start - pos) + int64(len(s.data))
		pos = s.end
	}

	var sb strings.Builder
	sb.Grow(int(size))
	pos = 0
	for _, s := range sorted {
		if s.start < pos {
			continue
		}
		for ; pos < s.start; pos++ {
			sb.WriteByte(' ') // fill gaps with spaces
		}
		sb.Write(s.data)
		pos = s.end
	}
	return sb.String()
}

// assembleOverlappingText assembles spans, given in arrival order, where a
// later span overwrites the characters of an earlier one.
//
// It works on the UTF-8 bytes: the spans are walked from the latest to the
// earliest, and of each span only the character ranges that no later span
// covers are kept. Those pieces are then written in position order, with the
// gaps space-filled. The bytes of a span are copied as they are, so the result
// is the same as on the non-overlap path, invalid UTF-8 included, and needs no
// more memory than the value plus one small record per piece.
func assembleOverlappingText(spans []textSpan) string {
	var (
		covered []charRange // the positions written by later spans
		pieces  = make([]textSpan, 0, len(spans))
		total   int64 // length of the value in characters
	)
	for _, s := range slices.Backward(spans) {
		// An empty span writes nothing, but one past the end of the data still
		// extends the value to its position, as on the non-overlap path.
		total = max(total, s.end)
		if s.start == s.end {
			continue
		}
		// The pieces of one span are found in increasing position, so its data
		// is scanned once, however many pieces it is cut into.
		cur := charCursor{data: s.data, ascii: int64(len(s.data)) == s.end-s.start}
		pos := s.start
		next, _ := slices.BinarySearchFunc(covered, pos, func(r charRange, pos int64) int {
			if r.end <= pos {
				return -1
			}
			return 1
		})
		for pos < s.end {
			if next < len(covered) && covered[next].start <= pos {
				pos = covered[next].end
				next++
				continue
			}
			end := s.end
			if next < len(covered) {
				end = min(end, covered[next].start)
			}
			pieces = append(pieces, textSpan{start: pos, end: end, data: cur.slice(pos-s.start, end-s.start)})
			pos = end
		}
		covered = addCharRange(covered, charRange{start: s.start, end: s.end})
	}
	slices.SortFunc(pieces, func(x, y textSpan) int { return cmp.Compare(x.start, y.start) })

	var (
		size int64
		pos  int64
	)
	for _, p := range pieces {
		size += (p.start - pos) + int64(len(p.data))
		pos = p.end
	}
	size += total - pos

	var sb strings.Builder
	sb.Grow(int(size))
	pos = 0
	for _, p := range pieces {
		for ; pos < p.start; pos++ {
			sb.WriteByte(' ') // fill gaps with spaces
		}
		sb.Write(p.data)
		pos = p.end
	}
	for ; pos < total; pos++ {
		sb.WriteByte(' ')
	}
	return sb.String()
}

// charRange is the half-open range [start, end) of 0-based character positions.
type charRange struct {
	start, end int64
}

// addCharRange adds r to ranges, which is sorted and holds ranges that neither
// overlap nor touch, and keeps it so by merging r with the ranges it overlaps
// or touches.
func addCharRange(ranges []charRange, r charRange) []charRange {
	lo, _ := slices.BinarySearchFunc(ranges, r.start, func(x charRange, start int64) int {
		if x.end < start {
			return -1
		}
		return 1
	})
	hi := lo
	for ; hi < len(ranges) && ranges[hi].start <= r.end; hi++ {
		r.start = min(r.start, ranges[hi].start)
		r.end = max(r.end, ranges[hi].end)
	}
	return slices.Replace(ranges, lo, hi, r)
}

// charCursor converts character positions in UTF-8 data to byte positions. It
// only moves forward, so a series of increasing positions costs one scan.
type charCursor struct {
	data  []byte
	ascii bool // one byte per character: positions need no scan

	char int64 // character position of the cursor
	byt  int   // byte position of the cursor
}

// slice returns the bytes of the characters [from, to), which must not lie
// before an earlier slice. As in utf8.RuneCount, a byte that is not valid
// UTF-8 is one character.
func (c *charCursor) slice(from, to int64) []byte {
	if c.ascii {
		return c.data[from:to]
	}
	c.advance(from)
	start := c.byt
	c.advance(to)
	return c.data[start:c.byt]
}

func (c *charCursor) advance(to int64) {
	for c.char < to && c.byt < len(c.data) {
		if c.data[c.byt] < utf8.RuneSelf {
			c.byt++
		} else {
			_, size := utf8.DecodeRune(c.data[c.byt:])
			c.byt += size
		}
		c.char++
	}
}

// TxnLOBState tracks LOB accumulation state for a single in-flight transaction.
type TxnLOBState struct {
	ActiveKey    *LobKey
	Accumulators map[LobKey]*LobAccumulator

	// rows is the row resolver of the transaction, built at commit.
	rows *TxnRows

	// rowOpts configures the row resolver.
	rowOpts RowOptions

	// coveredByInsert holds the (UPDATE, column) pairs whose value
	// MergeLOBsIntoDMLEvents already delivered on the row's INSERT.
	coveredByInsert map[eventColumn]struct{}
}

// eventColumn identifies one column of one DML event.
type eventColumn struct {
	ev     *DMLEvent
	column string
}

// lobColumnRef identifies a LOB column of a table.
type lobColumnRef struct {
	schema, table, column string
}

// CoveredByInsert reports whether every column the UPDATE ev sets has its
// final value on the row's INSERT, so publishing ev would only repeat or
// contradict the INSERT.
func (s *TxnLOBState) CoveredByInsert(ev *DMLEvent) bool {
	if s == nil || len(ev.Data) == 0 || len(s.coveredByInsert) == 0 {
		return false
	}
	for col := range ev.Data {
		if _, covered := s.coveredByInsert[eventColumn{ev, col}]; !covered {
			return false
		}
	}
	return true
}

// NewTxnLOBState creates a new TxnLOBState.
func NewTxnLOBState() *TxnLOBState {
	return &TxnLOBState{Accumulators: make(map[LobKey]*LobAccumulator)}
}

// RowOptions configures how the row resolver (see TxnRows) treats a table. The
// zero value suits key-only supplemental logging.
type RowOptions struct {
	// AllColumns reports whether a table has ALL COLUMNS supplemental logging,
	// with the schema and table as Oracle names them. The resolver then trusts
	// a WHERE clause to list every non-NULL column and skips the lookups by
	// subset for the table. A nil AllColumns means no table has it, so the
	// lookups run for every table: that is the safe default, as without them
	// key-only redo splits one row in two, whereas with them ALL COLUMNS redo
	// may only bind an event to the wrong row of a table without a key.
	AllColumns func(schema, table string) bool
}

// SetRowOptions sets how the transaction's rows are resolved. It must be called
// before the resolver is first built.
func (s *TxnLOBState) SetRowOptions(opts RowOptions) {
	s.rowOpts = opts
	s.rows = nil
}

// rowIndexKey identifies the accumulators of one row identity.
type rowIndexKey struct {
	schema, table, pkString string
}

// tableRef identifies a table.
type tableRef struct {
	schema, table string
}

// CoalesceRekeyedLOBs joins the accumulators of one row and column that the
// locators keyed differently. With ALL COLUMNS supplemental logging a
// locator's WHERE clause holds the row's non-LOB columns, so an UPDATE of one
// of them gives the row's next locator another key. A locator also omits NULL,
// DATE and RAW columns, so a column going to or from NULL changes the key too.
//
// Rows are resolved over the whole transaction (see TxnRows), then each row
// and column's accumulators are folded into one in order of first write (see
// foldInto). The survivor carries the row's identity after the transaction's
// updates.
func CoalesceRekeyedLOBs(state *TxnLOBState, events []*DMLEvent) {
	if state == nil || len(state.Accumulators) == 0 {
		return
	}
	rows := buildTxnRows(state, events)
	state.splitTakenOver(rows)
	for _, acc := range state.Accumulators {
		acc.releaseRaw()
	}

	var (
		groups = make(map[rowColumn][]lobMember)
		order  []rowColumn
	)
	for _, key := range sortedLobKeys(state.Accumulators) {
		acc := state.Accumulators[key]
		row, exists := rows.accRow[acc]
		if !exists {
			continue
		}
		rc := rowColumn{row, acc.Column}
		if _, seen := groups[rc]; !seen {
			order = append(order, rc)
		}
		groups[rc] = append(groups[rc], lobMember{key, acc})
	}
	for _, rc := range order {
		state.joinMembers(rows, rc.row, groups[rc])
	}
	rows.accCount = len(state.Accumulators)
	rows.rebind(state.Accumulators)
	state.rows = rows
}

// splitTakenOver gives each row that held a locator key its own accumulator of
// the writes made while it held it. Both rows' locators carry the same key, so
// they would otherwise share one accumulator. Writes with an unknown position
// stay with the latest holder of the key.
func (s *TxnLOBState) splitTakenOver(rows *TxnRows) {
	if len(rows.takeovers) == 0 {
		return
	}
	for _, key := range sortedLobKeys(s.Accumulators) {
		acc := s.Accumulators[key]
		tks := rows.takeovers[fingerprint{tableRef{acc.Schema, acc.Table}, FormatPKString(acc.PKValues)}]
		if len(tks) == 0 {
			continue
		}
		// segment is the index of the first boundary the position precedes, or
		// len(tks) when it follows all of them or is unknown.
		segment := func(rsid string, ssn int64) int {
			for i, tk := range tks {
				if positionBefore(rsid, ssn, tk.boundary) {
					return i
				}
			}
			return len(tks)
		}
		parts := make([]*LobAccumulator, len(tks))
		part := func(i int) *LobAccumulator {
			if parts[i] == nil {
				parts[i] = &LobAccumulator{Schema: acc.Schema, Table: acc.Table, Column: acc.Column, IsBinary: acc.IsBinary, PKValues: maps.Clone(acc.PKValues)}
			}
			return parts[i]
		}
		if acc.replayable() {
			if !acc.replaySplit(tks, segment, part) {
				continue
			}
		} else if !acc.moveSplit(tks, segment, part) {
			continue
		}
		for i, p := range parts {
			if p == nil {
				continue
			}
			partKey := LobKey{Schema: key.Schema, Table: key.Table, Column: key.Column, PKString: fmt.Sprintf("%s\x00%d", key.PKString, i)}
			s.Accumulators[partKey] = p
			rows.accRow[p] = tks[i].from
		}
	}
}

// replayable reports whether raw is kept and every fragment and trim has a
// known position, so each row's operations can be replayed from raw.
func (a *LobAccumulator) replayable() bool {
	return a.rawKept && len(a.trims) > 0 &&
		!slices.ContainsFunc(a.raw, func(f LobFragment) bool { return f.rsid == "" }) &&
		!slices.ContainsFunc(a.trims, func(t lobTrim) bool { return t.rsid == "" })
}

// segmentOps are the operations of one segment, in redo order, and the latest
// position among them.
type segmentOps struct {
	frags         []LobFragment
	trims         []lobTrim
	lastRSID      string
	lastSSN       int64
	hasOperations bool
}

// replay rebuilds a from the operations of its segment. A trim cuts only the
// segment's fragments written before it, never another segment's.
func (a *LobAccumulator) replay(ops segmentOps) {
	frags := ops.frags
	a.trims = make([]lobTrim, 0, len(ops.trims))
	a.emptied = false
	for _, t := range ops.trims {
		var applied bool
		frags, applied = a.trimFragments(frags, t.n, func(f LobFragment) bool {
			return !redoBefore(t.rsid, t.ssn, f.rsid, f.ssn)
		})
		t.applied = applied
		a.trims = append(a.trims, t)
		a.emptied = a.emptied || t.n == 0
	}
	a.Fragments = frags
}

// replaySplit separates the accumulator by row from raw, so a trim by one row
// does not cut another's writes. It reports false when no operation belongs to
// a taken-over segment.
func (a *LobAccumulator) replaySplit(tks []keyTakeover, segment func(string, int64) int, part func(int) *LobAccumulator) bool {
	segs := make([]segmentOps, len(tks)+1)
	note := func(i int, rsid string, ssn int64) {
		segs[i].hasOperations = true
		segs[i].lastRSID, segs[i].lastSSN = maxPosition(segs[i].lastRSID, segs[i].lastSSN, rsid, ssn)
	}
	for _, f := range a.raw {
		i := segment(f.rsid, f.ssn)
		segs[i].frags = append(segs[i].frags, f)
		note(i, f.rsid, f.ssn)
	}
	for _, t := range a.trims {
		i := segment(t.rsid, t.ssn)
		segs[i].trims = append(segs[i].trims, t)
		note(i, t.rsid, t.ssn)
	}
	if !slices.ContainsFunc(segs[:len(tks)], func(o segmentOps) bool { return o.hasOperations }) {
		return false
	}
	for i, ops := range segs[:len(tks)] {
		if !ops.hasOperations {
			continue
		}
		p := part(i)
		p.replay(ops)
		p.SetLastWrite(ops.lastRSID, ops.lastSSN)
	}
	rest := segs[len(tks)]
	a.replay(rest)
	if slices.ContainsFunc(tks, func(tk keyTakeover) bool {
		return positionBefore(a.lastWriteRSID, a.lastWriteSSN, tk.boundary)
	}) {
		a.lastWriteRSID, a.lastWriteSSN = rest.lastRSID, rest.lastSSN
	}
	return true
}

// moveSplit separates the accumulator by row from the fragments it holds, for
// when raw cannot be replayed. It reports false when nothing is moved.
func (a *LobAccumulator) moveSplit(tks []keyTakeover, segment func(string, int64) int, part func(int) *LobAccumulator) bool {
	var (
		frags      []LobFragment
		trims      []lobTrim
		moved      bool
		movedZero  bool
		remainZero bool
	)
	for _, f := range a.Fragments {
		if i := segment(f.rsid, f.ssn); i < len(tks) {
			p := part(i)
			p.Fragments = append(p.Fragments, f)
			p.SetLastWrite(maxPosition(p.lastWriteRSID, p.lastWriteSSN, f.rsid, f.ssn))
			moved = true
			continue
		}
		frags = append(frags, f)
	}
	for _, t := range a.trims {
		if i := segment(t.rsid, t.ssn); i < len(tks) {
			p := part(i)
			p.trims = append(p.trims, t)
			p.emptied = p.emptied || t.n == 0
			p.SetLastWrite(maxPosition(p.lastWriteRSID, p.lastWriteSSN, t.rsid, t.ssn))
			movedZero = movedZero || t.n == 0
			moved = true
			continue
		}
		trims = append(trims, t)
		remainZero = remainZero || t.n == 0
	}
	if !moved {
		return false
	}
	a.Fragments, a.trims = frags, trims
	if movedZero && !remainZero {
		a.emptied = false
	}
	if slices.ContainsFunc(tks, func(tk keyTakeover) bool {
		return positionBefore(a.lastWriteRSID, a.lastWriteSSN, tk.boundary)
	}) {
		a.resetLastWrite()
	}
	return true
}

// writeGroup returns the position that stands for the change a write or trim at
// (rsid, ssn) belongs to: the one of its locator. known is false when the write
// has no locator, or was read before it. The position is then its own.
func writeGroup(locator redoPosition, rsid string, ssn int64) (group redoPosition, known bool) {
	if locator.rsid == "" || redoBefore(rsid, ssn, locator.rsid, locator.ssn) {
		return redoPosition{rsid, ssn}, false
	}
	return locator, true
}

// appendUndoables adds one entry to order for each write and trim, at the
// position of its writeGroup.
func (a *LobAccumulator) appendUndoables(order []undoable) []undoable {
	add := func(locator redoPosition, rsid string, ssn int64) {
		group, known := writeGroup(locator, rsid, ssn)
		order = append(order, undoable{redoPosition: group, lob: a, noLocator: !known})
	}
	for _, f := range a.uncut() {
		add(f.locator, f.rsid, f.ssn)
	}
	for _, t := range a.trims {
		add(t.locator, t.rsid, t.ssn)
	}
	return order
}

// uncut returns the fragments as received.
func (a *LobAccumulator) uncut() []LobFragment {
	if a.rawKept {
		return a.raw
	}
	return a.Fragments
}

// keepWrites removes the writes and trims that are not in live, because the
// transaction undid them. The value is then what the other writes make it.
// Accumulators left without a write are removed.
func (s *TxnLOBState) keepWrites(live []undoable) {
	groups := make(map[redoPosition]struct{})
	for _, c := range live {
		if c.lob != nil {
			groups[c.redoPosition] = struct{}{}
		}
	}
	undone := func(locator redoPosition, rsid string, ssn int64) bool {
		group, _ := writeGroup(locator, rsid, ssn)
		_, isLive := groups[group]
		return !isLive
	}
	undoneWrite := func(f LobFragment) bool { return undone(f.locator, f.rsid, f.ssn) }
	undoneTrim := func(t lobTrim) bool { return undone(t.locator, t.rsid, t.ssn) }
	for key, acc := range s.Accumulators {
		if !slices.ContainsFunc(acc.uncut(), undoneWrite) && !slices.ContainsFunc(acc.trims, undoneTrim) {
			continue
		}
		ops := segmentOps{
			frags: slices.DeleteFunc(slices.Clone(acc.uncut()), undoneWrite),
			trims: slices.DeleteFunc(slices.Clone(acc.trims), undoneTrim),
		}
		if len(ops.frags) == 0 && len(ops.trims) == 0 {
			delete(s.Accumulators, key)
			continue
		}
		if acc.rawKept {
			// replay cuts the fragments in place.
			acc.raw = slices.Clone(ops.frags)
		}
		acc.replay(ops)
		acc.resetLastWrite()
	}
}

// resetLastWrite sets the last write to the latest write or trim still held.
func (a *LobAccumulator) resetLastWrite() {
	a.lastWriteRSID, a.lastWriteSSN = "", 0
	for _, f := range a.Fragments {
		a.lastWriteRSID, a.lastWriteSSN = maxPosition(a.lastWriteRSID, a.lastWriteSSN, f.rsid, f.ssn)
	}
	for _, t := range a.trims {
		a.lastWriteRSID, a.lastWriteSSN = maxPosition(a.lastWriteRSID, a.lastWriteSSN, t.rsid, t.ssn)
	}
}

// releaseRaw drops the uncut fragments, which only splitTakenOver reads.
func (a *LobAccumulator) releaseRaw() {
	a.raw, a.rawKept = nil, false
}

// maxPosition returns the later of two redo positions, where an unknown
// position loses to a known one.
func maxPosition(aRSID string, aSSN int64, bRSID string, bSSN int64) (string, int64) {
	if bRSID == "" || (aRSID != "" && !redoBefore(aRSID, aSSN, bRSID, bSSN)) {
		return aRSID, aSSN
	}
	return bRSID, bSSN
}

// lobMember is an accumulator with the key it is stored under.
type lobMember struct {
	key LobKey
	acc *LobAccumulator
}

// joinMembers folds the accumulators of one row and column into one and stores
// it under the key of its final identity. When another row's accumulator holds
// that key, the first member's key is kept, so that the two stay apart.
func (s *TxnLOBState) joinMembers(rows *TxnRows, row int, members []lobMember) {
	slices.SortStableFunc(members, func(a, b lobMember) int {
		aRSID, aSSN, aKnown := a.acc.firstWrite()
		bRSID, bSSN, bKnown := b.acc.firstWrite()
		switch {
		case aKnown && !bKnown:
			return -1
		case !aKnown && bKnown:
			return 1
		}
		return cmp.Or(strings.Compare(aRSID, bRSID), cmp.Compare(aSSN, bSSN), compareLobKeys(a.key, b.key))
	})
	for _, m := range members {
		delete(s.Accumulators, m.key)
	}
	var identities []map[string]any
	for _, m := range members {
		identities = append(identities, m.acc.PKValues)
		identities = append(identities, m.acc.identities...)
	}
	survivor := members[0].acc
	for _, m := range members[1:] {
		survivor.foldInto(m.acc)
		delete(rows.accRow, survivor)
		survivor = m.acc
	}
	survivor.PKValues = rows.currentIdentity(row, survivor.PKValues)
	survivor.identities = identities

	first := members[0].key
	key := LobKey{Schema: first.Schema, Table: first.Table, Column: first.Column, PKString: FormatPKString(survivor.PKValues)}
	if _, taken := s.Accumulators[key]; taken {
		key = first
	}
	s.Accumulators[key] = survivor
	if s.ActiveKey != nil && slices.ContainsFunc(members, func(m lobMember) bool { return m.key == *s.ActiveKey }) {
		s.ActiveKey = &key
	}
}

// firstWrite returns the earliest known redo position of a write or trim.
func (a *LobAccumulator) firstWrite() (rsid string, ssn int64, known bool) {
	consider := func(r string, n int64) {
		if r == "" || (known && !redoBefore(r, n, rsid, ssn)) {
			return
		}
		rsid, ssn, known = r, n, true
	}
	for _, f := range a.Fragments {
		consider(f.rsid, f.ssn)
	}
	for _, t := range a.trims {
		consider(t.rsid, t.ssn)
	}
	return rsid, ssn, known
}

// foldInto merges a, recorded under another key of the row, into cur. The two
// interleave in redo order, so each trim applies to the other accumulator's
// earlier fragments and fragments are ordered by position, the last write
// winning. Where a position is unknown, a is assumed to precede cur.
func (a *LobAccumulator) foldInto(cur *LobAccumulator) {
	for i, t := range cur.trims {
		var applied bool
		a.Fragments, applied = a.trimFragments(a.Fragments, t.n, func(f LobFragment) bool {
			return !redoBefore(t.rsid, t.ssn, f.rsid, f.ssn)
		})
		cur.trims[i].applied = t.applied || applied
	}
	for i, t := range a.trims {
		var applied bool
		cur.Fragments, applied = cur.trimFragments(cur.Fragments, t.n, func(f LobFragment) bool {
			return redoBefore(f.rsid, f.ssn, t.rsid, t.ssn)
		})
		a.trims[i].applied = t.applied || applied
	}

	frags := slices.Concat(a.Fragments, cur.Fragments)
	if !slices.ContainsFunc(frags, func(f LobFragment) bool { return f.rsid == "" }) {
		slices.SortStableFunc(frags, func(x, y LobFragment) int {
			return cmp.Or(strings.Compare(x.rsid, y.rsid), cmp.Compare(x.ssn, y.ssn))
		})
	}
	cur.Fragments = frags

	trims := slices.Concat(a.trims, cur.trims)
	if !slices.ContainsFunc(trims, func(t lobTrim) bool { return t.rsid == "" }) {
		slices.SortStableFunc(trims, func(x, y lobTrim) int {
			return cmp.Or(strings.Compare(x.rsid, y.rsid), cmp.Compare(x.ssn, y.ssn))
		})
	}
	cur.trims = trims

	// A trim to zero leaves the value empty rather than unknown, and stays so
	// when a later trim cuts every fragment written after it.
	cur.emptied = cur.emptied || a.emptied
	if a.lastWriteRSID != "" && (cur.lastWriteRSID == "" || redoBefore(cur.lastWriteRSID, cur.lastWriteSSN, a.lastWriteRSID, a.lastWriteSSN)) {
		cur.lastWriteRSID, cur.lastWriteSSN = a.lastWriteRSID, a.lastWriteSSN
	}
}

// MergeLOBsIntoDMLEvents matches each LOB accumulator to its corresponding DML
// event (by schema, table, and PK values) and overwrites the LOB column value
// with the assembled data. It returns any accumulators whose data could not be
// merged — the caller should synthesize DML events for these (see logminer.go).
//
// For small LOBs stored inline, Oracle emits both the original INSERT (with empty
// LOB placeholders) and a subsequent LOB-initialisation UPDATE (with only LOB columns).
// To land the LOB values on the INSERT rather than the UPDATE, this function
// first looks for the INSERT of the accumulator's row, then for an INSERT with
// matching PK values, then for the latest matching DML event of any type. A
// row the resolver knows to be another row never matches by value.
//
// Oracle SecureFile out-of-row LOBs may emit only SELECT_LOB_LOCATOR + LOB_WRITE +
// LOB_TRIM with no DML UPDATE. In that case all three passes find nothing and the
// accumulator is returned as unmerged so the caller can synthesize a synthetic UPDATE.
//
// LOBs are never written into DELETE events, which have nil Data. When the only
// match is a DELETE, the LOB is dropped: the row no longer exists, and a
// synthesized UPDATE would be emitted after the DELETE.
func MergeLOBsIntoDMLEvents(state *TxnLOBState, events []*DMLEvent, log *service.Logger) []*LobAccumulator {
	logDebugf := func(msg string, args ...any) {
		if log != nil {
			log.Debugf(msg, args...)
		}
	}
	logWarnf := func(msg string, args ...any) {
		if log != nil {
			log.Warnf(msg, args...)
		}
	}

	if state == nil || len(state.Accumulators) == 0 {
		return nil
	}
	var unmerged []*LobAccumulator
	rows := state.rowsFor(events)

	// Writes before a DELETE of the key belong to the deleted row, not to one
	// inserted under the key again.
	for _, acc := range state.Accumulators {
		if del := rows.deleteOf(acc); del != nil {
			acc.dropBefore(del)
		}
	}

	// Snapshot the inline LOB UPDATEs before a merge writes assembled values
	// into Data, which would look inline.
	wanted := make(map[lobColumnRef]struct{}, len(state.Accumulators))
	for _, acc := range state.Accumulators {
		wanted[lobColumnRef{acc.Schema, acc.Table, acc.Column}] = struct{}{}
	}
	var (
		inlineUpdates = make(map[lobColumnRef][]*DMLEvent)
		origInline    = make(map[eventColumn]any)
	)
	for _, ev := range events {
		if ev.Operation != OpUpdate {
			continue
		}
		for col := range ev.Data {
			ref := lobColumnRef{ev.Schema, ev.Table, col}
			if _, isLOB := wanted[ref]; !isLOB {
				continue
			}
			inlineUpdates[ref] = append(inlineUpdates[ref], ev)
			origInline[eventColumn{ev, col}] = ev.Data[col]
		}
	}
	state.coveredByInsert = nil

	// Sort the keys so the result does not depend on map iteration order.
	for _, key := range sortedLobKeys(state.Accumulators) {
		acc := state.Accumulators[key]
		ref := lobColumnRef{acc.Schema, acc.Table, acc.Column}
		// A keyed inline UPDATE replaces the value, so earlier writes are
		// stale. INSERTs do not count: with BASICFILE storage LOB_WRITEs can
		// precede their INSERT in redo.
		var latestInline *DMLEvent
		for _, ev := range slices.Backward(inlineUpdates[ref]) {
			if belongsToRow(rows, acc, ev, func(pk map[string]any) bool { return pkMatches(ev.OldValues, pk) }) {
				acc.dropWritesBefore(ev)
				latestInline = ev
				break
			}
		}
		if latestInline != nil && !acc.baseOnInline(latestInline, origInline[eventColumn{latestInline, acc.Column}]) {
			acc.applyTrimsToInline(latestInline)
		}
		assembled := acc.Assemble()
		if assembled == nil {
			logDebugf("LOB merge: skipping %s.%s.%s — no fragments accumulated", acc.Schema, acc.Table, acc.Column)
			continue
		}

		merged := false

		// Pass 1: prefer an INSERT event with matching PK so that Oracle's
		// LOB-initialisation UPDATE does not shadow the original INSERT. The
		// accumulator's own row is tried first, so a deleted and re-inserted
		// key gets the value on the later row.
		var insert *DMLEvent
		for _, byRow := range [...]bool{true, false} {
			for _, ev := range events {
				if ev.Operation != OpInsert || ev.Schema != acc.Schema || ev.Table != acc.Table {
					continue
				}
				if byRow && rows.sameRow(acc, ev) ||
					!byRow && !rows.differ(acc, ev) && acc.matchesIdentity(func(pk map[string]any) bool { return pkMatches(ev.Data, pk) }) {
					insert = ev
					break
				}
			}
			if insert != nil {
				break
			}
		}
		if insert != nil {
			insert.Data[acc.Column] = assembled
			merged = true
			logDebugf("LOB merge: set %s.%s.%s into INSERT (pks=%v, fragments=%d)", acc.Schema, acc.Table, acc.Column, acc.PKValues, len(acc.Fragments))
			// An inline UPDATE the last write supersedes must not deliver an
			// older value after the INSERT.
			for _, upd := range inlineUpdates[ref] {
				sameRow := belongsToRow(rows, acc, upd, func(pk map[string]any) bool {
					return pkMatches(upd.OldValues, pk) || pkMatches(upd.Data, pk) || postImageMatches(upd, pk)
				})
				if !sameRow || !acc.supersedes(upd) {
					continue
				}
				upd.Data[acc.Column] = assembled
				if state.coveredByInsert == nil {
					state.coveredByInsert = make(map[eventColumn]struct{})
				}
				state.coveredByInsert[eventColumn{upd, acc.Column}] = struct{}{}
			}
		}

		if merged {
			continue
		}

		// Pass 2: fall back to the most-recent DML event of any type with a matching PK.
		// For LOB-only UPDATE events the SET clause contains only LOB columns, so
		// PK columns are not in ev.Data — they are in ev.OldValues (WHERE clause).
		// DELETEs are skipped, so an earlier INSERT or UPDATE of the row can match.
		// An UPDATE also matches on its post-image: the locator's WHERE reflects
		// the row after earlier updates in the txn, not its pre-update OldValues.
		//
		// An inline UPDATE of this column after the last LOB write is final, so
		// the assembled value is dropped. Otherwise it goes to the latest match.
		var (
			deleted bool
			target  *DMLEvent
		)
		for _, ev := range slices.Backward(events) {
			if ev.Schema != acc.Schema || ev.Table != acc.Table {
				continue
			}
			matched := belongsToRow(rows, acc, ev, func(pk map[string]any) bool {
				return pkMatches(ev.Data, pk) || pkMatches(ev.OldValues, pk) ||
					(ev.Operation == OpUpdate && postImageMatches(ev, pk))
			})
			if !matched {
				continue
			}
			if ev.Operation == OpDelete {
				deleted = true
				continue
			}
			if _, inline := origInline[eventColumn{ev, acc.Column}]; inline && !acc.supersedes(ev) {
				// The inline value was set last, so it is final.
				merged = true
				target = nil
				logDebugf("LOB merge: keeping inline %s.%s.%s (pks=%v), set after the last LOB write", acc.Schema, acc.Table, acc.Column, acc.PKValues)
				break
			}
			if target == nil {
				target = ev
			}
		}
		if target != nil {
			target.Data[acc.Column] = assembled
			merged = true
			logDebugf("LOB merge: set %s.%s.%s (pks=%v, fragments=%d)", acc.Schema, acc.Table, acc.Column, acc.PKValues, len(acc.Fragments))
		}

		if merged {
			continue
		}

		// Only a DELETE matched: the row is gone, so drop the LOB.
		if deleted {
			logDebugf("LOB merge: dropping %s.%s.%s (pks=%v) — row deleted later in transaction", acc.Schema, acc.Table, acc.Column, acc.PKValues)
			continue
		}

		// Pass 3: schema/table-only fallback. Oracle SecureFile LOB-init UPDATEs
		// sometimes carry only ROWID in their WHERE clause (no PK columns), making
		// PK matching impossible. Only merge when exactly one candidate event exists
		// for this table; if multiple exist, rows cannot be distinguished and the
		// accumulator is left unmerged so the caller synthesizes a separate UPDATE.
		// DELETEs count toward the ambiguity check but are never written to.
		//
		// An accumulator with PK values that matched nothing belongs to a row
		// with no DML in this transaction, such as a committed row whose CLOB is
		// rewritten. It stays unmerged rather than joining another row's event.
		var candidates []*DMLEvent
		if len(acc.PKValues) == 0 {
			for _, ev := range events {
				if ev.Schema == acc.Schema && ev.Table == acc.Table {
					candidates = append(candidates, ev)
				}
			}
		}
		switch len(candidates) {
		case 1:
			if candidates[0].Operation == OpDelete {
				logDebugf("LOB merge: dropping %s.%s.%s — row deleted later in transaction (schema/table fallback)", acc.Schema, acc.Table, acc.Column)
				continue
			}
			candidates[0].Data[acc.Column] = assembled
			merged = true
			logDebugf("LOB merge: set %s.%s.%s via schema/table fallback (fragments=%d)", acc.Schema, acc.Table, acc.Column, len(acc.Fragments))
		case 0:
			// no candidates — fall through to unmerged
		default:
			logWarnf("LOB merge: %s.%s.%s has %d candidate events with no PK in WHERE clause — cannot distinguish rows; will synthesize UPDATE", acc.Schema, acc.Table, acc.Column, len(candidates))
		}

		if !merged {
			logDebugf("LOB merge: no matching DML event for %s.%s.%s (pks=%v) — will synthesize UPDATE", acc.Schema, acc.Table, acc.Column, acc.PKValues)
			unmerged = append(unmerged, acc)
		}
	}

	return unmerged
}

// MergeInlineLOBValues merges LOB column values from an inline-LOB-only UPDATE into the
// matching INSERT event for the same row, reporting whether a matching INSERT was found.
// The pkValues parameter (sourced from the WHERE clause of the LOB-init UPDATE) is used
// to identify the correct INSERT event. When pkValues is empty, all INSERT events for
// schema.table are updated as a fallback.
//
// This handles Oracle's behaviour of omitting LOB columns from INSERT SQL_REDO and
// instead emitting a separate UPDATE whose SET clause carries the actual LOB data. The
// caller must check the return value: a false result means the LOB-only UPDATE is still
// the only place this row's LOB data lives, and must not be suppressed as "already merged".
//
// EMPTY_CLOB()/EMPTY_BLOB() placeholders are skipped: Oracle emits one in a LOB-init
// UPDATE before it writes the real data out of row.
func MergeInlineLOBValues(lobData map[string]any, schema, table string, pkValues map[string]any, events []*DMLEvent, log *service.Logger) bool {
	return mergeInlineLOBValues(lobData, schema, table, pkValues, events, log, false)
}

// MergeFinalInlineLOBValues is MergeInlineLOBValues that also applies empty
// placeholders. Filter lobData with DropSupersededInlineLOBs first, so any
// placeholder left is final. A keyless placeholder UPDATE is not applied,
// because Oracle uses it to mark a savepoint rollback of a LOB write.
func MergeFinalInlineLOBValues(lobData map[string]any, schema, table string, pkValues map[string]any, events []*DMLEvent, log *service.Logger) bool {
	return mergeInlineLOBValues(lobData, schema, table, pkValues, events, log, true)
}

func mergeInlineLOBValues(lobData map[string]any, schema, table string, pkValues map[string]any, events []*DMLEvent, log *service.Logger, applyEmpty bool) bool {
	applyEmpty = applyEmpty && len(pkValues) > 0
	merged := false
	for _, ev := range events {
		if ev.Operation != OpInsert {
			continue
		}
		if ev.Schema != schema || ev.Table != table {
			continue
		}
		if len(pkValues) > 0 && !pkMatches(ev.Data, pkValues) {
			continue
		}
		for col, val := range lobData {
			if b, isBytes := val.([]byte); isBytes && len(b) == 0 && !applyEmpty {
				continue
			}
			ev.Data[col] = val
		}
		merged = true
		if log != nil {
			log.Debugf("inline LOB merge: set %d LOB columns into INSERT for %s.%s (pks=%v)", len(lobData), schema, table, pkValues)
		}
	}
	return merged
}

// pkMatches returns true when every key in pkValues is present in data and the
// string representations are equal.
//
// An empty pkValues set returns false rather than vacuously matching: a
// ROWID-only SELECT_LOB_LOCATOR yields no PK values, and treating that as a match
// against the first candidate event would merge the LOB into an arbitrary row.
// Returning false forces callers to fall back to the schema/table disambiguation
// (see MergeLOBsIntoDMLEvents Pass 3).
func pkMatches(data map[string]any, pkValues map[string]any) bool {
	if len(pkValues) == 0 {
		return false
	}
	for k, pkVal := range pkValues {
		dataVal, ok := data[k]
		if !ok {
			return false
		}
		if !valuesEqual(dataVal, pkVal) {
			return false
		}
	}
	return true
}

// postImageMatches reports whether pkValues equal the row as it is after ev:
// each key is taken from ev.Data, falling back to ev.OldValues when the column
// was not changed. An empty pkValues returns false, like pkMatches.
func postImageMatches(ev *DMLEvent, pkValues map[string]any) bool {
	if len(pkValues) == 0 {
		return false
	}
	for k, pkVal := range pkValues {
		val, exists := ev.Data[k]
		if !exists {
			if val, exists = ev.OldValues[k]; !exists {
				return false
			}
		}
		if !valuesEqual(val, pkVal) {
			return false
		}
	}
	return true
}

// valuesEqual reports whether a and b format identically with %v. Common
// same-typed values are compared directly to avoid the allocations of
// formatting, since nearly all PK comparisons are mismatches.
func valuesEqual(a, b any) bool {
	switch x := a.(type) {
	case string:
		if y, ok := b.(string); ok {
			return x == y
		}
	case int64:
		if y, ok := b.(int64); ok {
			return x == y
		}
	case json.Number:
		if y, ok := b.(json.Number); ok {
			return x == y
		}
	case []byte:
		if y, ok := b.([]byte); ok {
			return bytes.Equal(x, y)
		}
	case time.Time:
		if y, ok := b.(time.Time); ok && x.Location() == y.Location() {
			// Both hold a time.Time, so == compares the instant and the
			// monotonic reading, which %v prints and Equal ignores.
			return a == b
		}
	}
	return fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
}
