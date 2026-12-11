// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// This file builds randomly generated LOB scenarios for the runner in
// integration_lob_values_test.go. Each scenario owns a block of lvBlockSlots
// ids and holds an optional first transaction that inserts and commits a few
// rows, then one transaction of random operations over those rows: primary keys
// are moved and reused, and CLOBs are written, rewritten and trimmed. The
// operations are valid in a small model of the block, so every scenario can be
// run and judged by the runner: the CLOB the connector delivers for every row
// must be the CLOB the database holds.
//
// A scenario prints as a compact list of operations, one transaction after the
// other separated by "|":
//
//	ins 3 L20000; mv 3->5; ins 3 L15000; rw 3 L7000; trim 5 300
//
// where the numbers are slots of the block. The same notation is accepted
// as a script (LV_SCRIPT_FILE) so a failing scenario can be reduced by hand or
// by a program.
//
// Environment:
//
//	LV_RANDOM_SEED      seed of the generator (default lvDefaultSeed)
//	LV_RANDOM_COUNT     number of random scenarios (default lvDefaultCount)
//	LV_RANDOM_FROM      index of the first random scenario (default 0)
//	LV_RANDOM_VARIANTS  comma separated variant names, or "all" (default
//	                    "securefile,basicfile out of row,basicfile in row")
//	LV_SKIP_DETERMINISTIC=1 skips the deterministic scenarios
//	LV_ONLY             comma separated substrings: only deterministic
//	                    scenarios whose name contains one are run
//	LV_SCRIPT_FILE      a file with one "name<TAB>script" scenario per line
//	LV_DUMP             a substring: scenarios whose name contains it log
//	                    their events even when they pass
const (
	lvDefaultSeed  = 1
	lvDefaultCount = 300

	// lvModelFirstID is the first id of the deterministic scenarios built from
	// a script (lvScripted). They use blocks of ten ids below lvModelLastID.
	lvModelFirstID = 300
	lvModelLastID  = 1000

	// lvRandomFirstID is the first id of the random scenarios. A scenario uses
	// ids from lvRandomFirstID+10*k, lvBlockSlots of them.
	lvRandomFirstID = 100_000
	// lvScriptFirstID is the first id of the scripted scenarios.
	lvScriptFirstID = 500_000
	lvBlockSlots    = 8
)

// lvOp is one operation of a generated scenario. slot, and to for a move, are
// slots of the block.
type lvOp struct {
	kind string // ins, del, mv, tag, rw, trim, app
	slot int
	to   int
	// n is the length of the value an ins or rw writes, of the chunk an app
	// appends, and the length a trim cuts the value to.
	n int
}

func (o lvOp) String() string {
	switch o.kind {
	case "ins", "rw", "app":
		return fmt.Sprintf("%s %d L%d", o.kind, o.slot, o.n)
	case "trim":
		return fmt.Sprintf("trim %d %d", o.slot, o.n)
	case "mv":
		return fmt.Sprintf("mv %d->%d", o.slot, o.to)
	default:
		return fmt.Sprintf("%s %d", o.kind, o.slot)
	}
}

// lvParseOps parses "ins 3 L20000; mv 3->5; trim 5 300".
func lvParseOps(s string) ([]lvOp, error) {
	var ops []lvOp
	for part := range strings.SplitSeq(s, ";") {
		f := strings.Fields(part)
		if len(f) == 0 {
			continue
		}
		num := func(i int, prefix string) (int, error) {
			if i >= len(f) {
				return 0, fmt.Errorf("%q: missing argument", part)
			}
			return strconv.Atoi(strings.TrimPrefix(f[i], prefix))
		}
		op := lvOp{kind: f[0]}
		var err error
		switch f[0] {
		case "ins", "rw", "app":
			if op.slot, err = num(1, ""); err == nil {
				op.n, err = num(2, "L")
			}
		case "trim":
			if op.slot, err = num(1, ""); err == nil {
				op.n, err = num(2, "")
			}
		case "mv":
			a, b, ok := strings.Cut(strings.Join(f[1:], ""), "->")
			if !ok {
				return nil, fmt.Errorf("%q: want mv A->B", part)
			}
			if op.slot, err = strconv.Atoi(a); err == nil {
				op.to, err = strconv.Atoi(b)
			}
		case "del", "tag":
			op.slot, err = num(1, "")
		default:
			err = fmt.Errorf("unknown operation %q", f[0])
		}
		if err != nil {
			return nil, fmt.Errorf("%q: %w", part, err)
		}
		ops = append(ops, op)
	}
	return ops, nil
}

// lvRow is a row of the model of a block.
type lvRow struct {
	val string
	// whole is true when the whole value was written in the current
	// transaction, by an insert or a full rewrite. Only then can the value be
	// trimmed or appended to: the redo of a trim or an append of a committed
	// value does not hold the base value.
	whole bool
}

// lvModel is the state of the ids of a block while a scenario is built.
type lvModel struct {
	base    int64
	prefix  string
	rows    [lvBlockSlots]*lvRow
	vacated [lvBlockSlots]bool // a move or delete freed the slot in this transaction
	counter int
}

func (m *lvModel) id(slot int) int64 { return m.base + int64(slot) }

// endTxn commits: every value now belongs to a committed row.
func (m *lvModel) endTxn() {
	for _, r := range m.rows {
		if r != nil {
			r.whole = false
		}
	}
	m.vacated = [lvBlockSlots]bool{}
}

func (m *lvModel) tag() string {
	m.counter++
	return fmt.Sprintf("%sv%d", m.prefix, m.counter)
}

func (m *lvModel) free(slot int) bool {
	return slot >= 0 && slot < lvBlockSlots && m.rows[slot] == nil
}

func (m *lvModel) held(slot int) bool {
	return slot >= 0 && slot < lvBlockSlots && m.rows[slot] != nil
}

// apply runs op on the model and returns the step that does it.
func (m *lvModel) apply(op lvOp) (lvStep, error) {
	bad := func(why string) (lvStep, error) { return lvStep{}, fmt.Errorf("%s: %s", op, why) }
	switch op.kind {
	case "ins":
		if !m.free(op.slot) || op.n < 1 {
			return bad("slot not free")
		}
		val := *lvClob(m.tag(), op.n)
		m.rows[op.slot], m.vacated[op.slot] = &lvRow{val: val, whole: true}, false
		return lvStep{insert: true, id: m.id(op.slot), clob: &val}, nil
	case "del":
		if !m.held(op.slot) {
			return bad("no row")
		}
		m.rows[op.slot], m.vacated[op.slot] = nil, true
		return lvStep{id: m.id(op.slot), sql: `DELETE FROM $T WHERE id = :1`, deleted: true}, nil
	case "mv":
		if !m.held(op.slot) || !m.free(op.to) {
			return bad("no row or target not free")
		}
		m.rows[op.to], m.rows[op.slot] = m.rows[op.slot], nil
		m.vacated[op.slot], m.vacated[op.to] = true, false
		return lvStep{id: m.id(op.slot), moveTo: m.id(op.to)}, nil
	case "tag":
		if !m.held(op.slot) {
			return bad("no row")
		}
		val := m.rows[op.slot].val
		to := []string{"a", "b"}[m.counter%2]
		m.counter++
		return lvStep{id: m.id(op.slot), sql: `UPDATE $T SET tag = '` + to + `' WHERE id = :1`, clob: &val, noWrite: true}, nil
	case "rw":
		if !m.held(op.slot) || op.n < 1 {
			return bad("no row")
		}
		val := *lvClob(m.tag(), op.n)
		m.rows[op.slot].val, m.rows[op.slot].whole = val, true
		return lvStep{id: m.id(op.slot), clob: &val}, nil
	case "trim":
		if !m.held(op.slot) || !m.rows[op.slot].whole || op.n < 1 || op.n >= len(m.rows[op.slot].val) {
			return bad("no row written whole in this transaction, or not shorter")
		}
		row := m.rows[op.slot]
		step := lvTrim(m.id(op.slot), &row.val, op.n)
		row.val = row.val[:op.n]
		return step, nil
	case "app":
		if !m.held(op.slot) || !m.rows[op.slot].whole || op.n < 1 {
			return bad("no row written whole in this transaction")
		}
		row := m.rows[op.slot]
		chunk := *lvClob(m.tag(), op.n)
		row.val += chunk
		val := row.val
		return lvStep{id: m.id(op.slot), sql: lvPatch(fmt.Sprintf(`DBMS_LOB.WRITEAPPEND(l, %d, '%s');`, len(chunk), chunk)), clob: &val}, nil
	}
	return bad("unknown operation")
}

// lvBuild builds a scenario from the operations of its transactions, in the
// block of ids starting at base.
func lvBuild(name, prefix string, base int64, txns ...[]lvOp) (lvScenario, error) {
	m := &lvModel{base: base, prefix: prefix}
	sc := lvScenario{name: name}
	for _, ops := range txns {
		var steps []lvStep
		for _, op := range ops {
			st, err := m.apply(op)
			if err != nil {
				return lvScenario{}, err
			}
			steps = append(steps, st)
		}
		if len(steps) > 0 {
			sc.txns = append(sc.txns, steps)
		}
		m.endTxn()
	}
	return sc, nil
}

// lvRandomScenario generates scenario k of seed. It is a function of both only.
func lvRandomScenario(seed int64, k int) lvScenario {
	rnd := rand.New(rand.NewPCG(uint64(seed), uint64(k)))
	prefix := fmt.Sprintf("r%dk%d", seed, k)
	m := &lvModel{base: lvRandomFirstID + 10*int64(k), prefix: prefix}

	large := func() int { return 9000 + rnd.IntN(11001) }
	size := func(pLarge float64) int {
		if rnd.Float64() < pLarge {
			return large()
		}
		return 50
	}
	pick := func(slots []int) int { return slots[rnd.IntN(len(slots))] }
	// slots lists the slots satisfying ok.
	slots := func(ok func(slot int) bool) []int {
		var out []int
		for s := range lvBlockSlots {
			if ok(s) {
				out = append(out, s)
			}
		}
		return out
	}
	held := func() []int { return slots(m.held) }
	free := func() []int { return slots(m.free) }
	vacatedFree := func() []int { return slots(func(s int) bool { return m.free(s) && m.vacated[s] }) }
	whole := func() []int {
		return slots(func(s int) bool { return m.held(s) && m.rows[s].whole && len(m.rows[s].val) > 1 })
	}
	// target picks a free slot, a vacated one most of the time when there is one.
	target := func(exclude ...int) int {
		ok := func(s int) bool { return !slices.Contains(exclude, s) }
		if v := lvFilter(vacatedFree(), ok); len(v) > 0 && rnd.Float64() < 0.75 {
			return pick(v)
		}
		return pick(lvFilter(free(), ok))
	}

	var pre, ops []lvOp
	do := func(list *[]lvOp, op lvOp) {
		if _, err := m.apply(op); err != nil {
			panic("lvRandomScenario: " + err.Error())
		}
		*list = append(*list, op)
	}

	// The first transaction commits 0 to 3 rows.
	if rnd.IntN(4) > 0 {
		for range rnd.IntN(4) {
			do(&pre, lvOp{kind: "ins", slot: pick(free()), n: size(0.7)})
		}
	}
	m.endTxn()

	budget := 3 + rnd.IntN(10)
	// follow is the list of slots, of rows a macro moved, to rewrite or trim.
	var follow []int
	trimTo := func(s int) int {
		l := len(m.rows[s].val)
		if rnd.IntN(2) == 0 {
			return 1 + rnd.IntN(min(300, l-1))
		}
		return 1 + rnd.IntN(l-1)
	}
	for len(ops) < budget {
		left := budget - len(ops)
		// A row a macro moved is rewritten or trimmed next.
		if len(follow) > 0 {
			s := follow[0]
			follow = follow[1:]
			if m.held(s) {
				switch {
				case slices.Contains(whole(), s) && rnd.IntN(10) < 7:
					do(&ops, lvOp{kind: "trim", slot: s, n: trimTo(s)})
				default:
					do(&ops, lvOp{kind: "rw", slot: s, n: size(0.8)})
				}
			}
			continue
		}
		type choice struct {
			weight float64
			run    func()
		}
		var cs []choice
		add := func(w float64, run func()) { cs = append(cs, choice{w, run}) }
		h, f, w, vf := held(), free(), whole(), vacatedFree()
		if len(f) > 0 {
			wt := 3.0
			if len(vf) > 0 {
				wt += 3
			}
			add(wt, func() { do(&ops, lvOp{kind: "ins", slot: target(), n: size(0.7)}) })
		}
		if len(h) > 0 {
			add(1.5, func() { do(&ops, lvOp{kind: "del", slot: pick(h)}) })
			add(1, func() { do(&ops, lvOp{kind: "tag", slot: pick(h)}) })
			add(2.5, func() {
				s := pick(h)
				n := size(0.75)
				for n == len(m.rows[s].val) {
					n = size(0.75)
				}
				do(&ops, lvOp{kind: "rw", slot: s, n: n})
			})
		}
		if len(h) > 0 && len(f) > 0 {
			wt := 3.0
			if len(vf) > 0 {
				wt += 3
			}
			add(wt, func() {
				s := pick(h)
				do(&ops, lvOp{kind: "mv", slot: s, to: target(s)})
			})
		}
		if len(w) > 0 {
			add(3, func() {
				s := pick(w)
				do(&ops, lvOp{kind: "trim", slot: s, n: trimTo(s)})
			})
			add(1.5, func() {
				do(&ops, lvOp{kind: "app", slot: pick(w), n: []int{20, 500, 3000, 9000}[rnd.IntN(4)]})
			})
		}
		// Swap two rows through a free slot.
		if len(h) >= 2 && len(f) >= 1 && left >= 3 {
			add(2, func() {
				a := pick(h)
				b := pick(lvFilter(h, func(s int) bool { return s != a }))
				t := pick(f)
				do(&ops, lvOp{kind: "mv", slot: a, to: t})
				do(&ops, lvOp{kind: "mv", slot: b, to: a})
				do(&ops, lvOp{kind: "mv", slot: t, to: b})
				follow = append(follow, a, b)
			})
		}
		// Rotate three rows through a free slot: a->b->c->a.
		if len(h) >= 3 && len(f) >= 1 && left >= 4 {
			add(1.5, func() {
				perm := rnd.Perm(len(h))
				a, b, c := h[perm[0]], h[perm[1]], h[perm[2]]
				t := pick(f)
				do(&ops, lvOp{kind: "mv", slot: c, to: t})
				do(&ops, lvOp{kind: "mv", slot: b, to: c})
				do(&ops, lvOp{kind: "mv", slot: a, to: b})
				do(&ops, lvOp{kind: "mv", slot: t, to: a})
				follow = append(follow, a, b, c)
			})
		}
		// A row returns to its key: A moves away, B takes A's slot and moves
		// away, A moves back.
		if len(h) >= 1 && len(f) >= 2 && left >= 4 {
			add(1.5, func() {
				a := pick(h)
				x := pick(f)
				y := pick(lvFilter(f, func(s int) bool { return s != x }))
				do(&ops, lvOp{kind: "mv", slot: a, to: x})
				do(&ops, lvOp{kind: "ins", slot: a, n: size(0.8)})
				do(&ops, lvOp{kind: "mv", slot: a, to: y})
				do(&ops, lvOp{kind: "mv", slot: x, to: a})
				follow = append(follow, a, y)
			})
		}
		var total float64
		for _, c := range cs {
			total += c.weight
		}
		r := rnd.Float64() * total
		for _, c := range cs {
			if r -= c.weight; r < 0 {
				c.run()
				break
			}
		}
	}

	sc, err := lvBuild(fmt.Sprintf("random seed %d #%d", seed, k), prefix, m.base, pre, ops)
	if err != nil {
		panic("lvRandomScenario: " + err.Error())
	}
	return sc
}

func lvFilter(s []int, ok func(int) bool) []int {
	var out []int
	for _, x := range s {
		if ok(x) {
			out = append(out, x)
		}
	}
	return out
}

func lvEnvInt(name string, def int64) int64 {
	if s := os.Getenv(name); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			panic(fmt.Sprintf("%s: %v", name, err))
		}
		return n
	}
	return def
}

// lvRandomRuns reports whether the random scenarios run on variant name.
func lvRandomRuns(name string) bool {
	want := os.Getenv("LV_RANDOM_VARIANTS")
	if want == "" {
		want = "securefile,basicfile out of row,basicfile in row"
	}
	return want == "all" || slices.Contains(strings.Split(want, ","), name)
}

// lvScriptScenarios reads the scenarios of LV_SCRIPT_FILE: lines of
// "name<TAB>script", where script is "ops" or "first transaction | ops".
func lvScriptScenarios() []lvScenario {
	path := os.Getenv("LV_SCRIPT_FILE")
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	var out []lvScenario
	for i, line := range strings.Split(string(data), "\n") {
		name, script, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if !ok {
			continue
		}
		var txns [][]lvOp
		for part := range strings.SplitSeq(script, "|") {
			ops, err := lvParseOps(part)
			if err != nil {
				panic(fmt.Sprintf("%s: %v", name, err))
			}
			txns = append(txns, ops)
		}
		sc, err := lvBuild("script "+name, fmt.Sprintf("s%d", i), lvScriptFirstID+10*int64(i), txns...)
		if err != nil {
			// A script a reduction made invalid is skipped.
			fmt.Fprintf(os.Stderr, "LV_SCRIPT_INVALID %s: %v\n", name, err)
			continue
		}
		out = append(out, sc)
	}
	return out
}

// lvScenariosFor returns the scenarios the runner runs on variant v.
func lvScenariosFor(v lvVariant) []lvScenario {
	var out []lvScenario
	if os.Getenv("LV_SKIP_DETERMINISTIC") == "" {
		for _, sc := range lvScenarios() {
			if only := os.Getenv("LV_ONLY"); only != "" {
				match := false
				for s := range strings.SplitSeq(only, ",") {
					match = match || strings.Contains(sc.name, s)
				}
				if !match {
					continue
				}
			}
			out = append(out, sc)
		}
	}
	if lvRandomRuns(v.name) {
		seed := lvEnvInt("LV_RANDOM_SEED", lvDefaultSeed)
		from := int(lvEnvInt("LV_RANDOM_FROM", 0))
		for k := from; k < from+int(lvEnvInt("LV_RANDOM_COUNT", lvDefaultCount)); k++ {
			out = append(out, lvRandomScenario(seed, k))
		}
		out = append(out, lvScriptScenarios()...)
	}
	return out
}

var (
	lvTrimRe   = regexp.MustCompile(`DBMS_LOB\.TRIM\(l, (\d+)\)`)
	lvAppendRe = regexp.MustCompile(`DBMS_LOB\.WRITEAPPEND\(l, (\d+),`)
)

// lvGenerated reports whether id belongs to a scenario built from the model: a
// random or scripted one, or a deterministic one written as a script.
func lvGenerated(id int64) bool {
	return id >= lvModelFirstID && id < lvModelLastID || id >= lvRandomFirstID && id < lvPrefixFirstID
}

// lvShortID prints the ids of the generated blocks as slots.
func lvShortID(id int64) string {
	if lvGenerated(id) {
		return strconv.FormatInt(id%10, 10)
	}
	return strconv.FormatInt(id, 10)
}

// lvScripted builds a deterministic scenario from a script in the notation of
// lvParseOps, over the ids base..base+lvBlockSlots-1. The transactions are
// separated by "|".
func lvScripted(name string, base int64, script string) lvScenario {
	var txns [][]lvOp
	for part := range strings.SplitSeq(script, "|") {
		ops, err := lvParseOps(part)
		if err != nil {
			panic(fmt.Sprintf("%s: %v", name, err))
		}
		txns = append(txns, ops)
	}
	sc, err := lvBuild(name, fmt.Sprintf("d%d", base), base, txns...)
	if err != nil {
		panic(fmt.Sprintf("%s: %v", name, err))
	}
	return sc
}

func lvLen(s *string) string {
	if s == nil {
		return "NULL"
	}
	return "L" + strconv.Itoa(len(*s))
}

// lvDescribeStep prints a step in the notation of lvParseOps.
func lvDescribeStep(st lvStep) string {
	id := lvShortID(st.id)
	switch {
	case st.moveTo != 0:
		return "mv " + id + "->" + lvShortID(st.moveTo)
	case st.deleted:
		return "del " + id
	case st.tagOnly:
		return "tag " + id
	case st.sql != "":
		if m := lvTrimRe.FindStringSubmatch(st.sql); m != nil {
			return "trim " + id + " " + m[1]
		}
		if m := lvAppendRe.FindStringSubmatch(st.sql); m != nil {
			return "app " + id + " L" + m[1]
		}
		if strings.Contains(st.sql, "SET tag") {
			return "tag " + id
		}
		if strings.Contains(st.sql, "EMPTY_CLOB") {
			return "empty " + id
		}
		return "sql " + id
	case st.insert:
		return "ins " + id + " " + lvLen(st.clob)
	default:
		return "rw " + id + " " + lvLen(st.clob)
	}
}

// lvDescribe prints the transactions of a scenario in the notation of lvParseOps.
func lvDescribe(sc lvScenario) string {
	txns := make([]string, len(sc.txns))
	for i, txn := range sc.txns {
		ops := make([]string, len(txn))
		for j, st := range txn {
			ops[j] = lvDescribeStep(st)
		}
		txns[i] = strings.Join(ops, "; ")
	}
	return strings.Join(txns, " | ")
}

// lvRandomFindings are failures the random scenarios found, reduced by hand and
// by program to the smallest list of operations that still fails. Each is a
// wrong result of the connector, checked against the database. Slots are ids
// base..base+7.
func lvRandomFindings() []lvScenario {
	return []lvScenario{
		// gA: a committed row A moves away, B is inserted under A's key and moves
		// on, A returns and is rewritten with a small (inline) value. B's INSERT
		// carries A's value and B's own CLOB is delivered nowhere.
		lvScripted("finding gA: returning row rewritten small, inserted row's CLOB lost", 300,
			"ins 3 L17207 | mv 3->6; ins 3 L11984; mv 3->0; mv 6->3; rw 3 L50"),
		// gB: two rows are inserted under the key of a committed row and move on,
		// then the committed row moves onto the key and is rewritten small. Both
		// INSERTs carry the committed row's value.
		lvScripted("finding gB: rows inserted under a key all get the value of the row that moves onto it", 310,
			"ins 6 L50 | ins 5 L11524; mv 5->7; ins 5 L9291; mv 5->0; mv 6->5; rw 5 L50"),
		// gC: a committed row is rewritten with a small value, moves away, and a
		// row is inserted under its old key. The moved row's value is delivered
		// by no message.
		lvScripted("finding gC: committed row rewritten small then moved, insert under its key", 320,
			"ins 5 L9301 | rw 5 L50; mv 5->4; ins 5 L19572"),
		// gD: a large row moves away, a small (inline) row is inserted under its
		// key and moves on, the large row returns and is trimmed. The small row's
		// INSERT is delivered with an empty CLOB.
		lvScripted("finding gD: small inserted row delivered empty after a trim of the row that returns", 330,
			"ins 5 L14874; mv 5->6; ins 5 L50; mv 5->2; mv 6->5; trim 5 87"),
	}
}
