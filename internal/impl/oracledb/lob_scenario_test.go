// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

// Helpers for the file-driven LOB scenarios in testdata/lob. Nothing in this
// file needs Oracle, so lob_scenario_unit_test.go covers it with plain unit
// tests. The Oracle-dependent runner is in integration_lob_scenarios_test.go.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/tools/txtar"
	"gopkg.in/yaml.v3"
)

// lobInlineMax is the longest string, in bytes, that a scenario's want section
// holds literally. A longer string in the event data is replaced by its length
// and SHA-256.
const lobInlineMax = 64

const (
	dimLOBEnabled = "lob_enabled"
	dimStorage    = "storage"
)

// lobStorageClauses maps the names that config.yaml lists under "storage" to
// the clause that ${LOB_STORAGE} expands to.
var lobStorageClauses = map[string]string{
	"securefile_in_row":     "SECUREFILE (ENABLE STORAGE IN ROW)",
	"securefile_out_of_row": "SECUREFILE (DISABLE STORAGE IN ROW)",
	"basicfile_in_row":      "BASICFILE (ENABLE STORAGE IN ROW)",
	"basicfile_out_of_row":  "BASICFILE (DISABLE STORAGE IN ROW)",
}

const defaultLOBStorage = "securefile_out_of_row"

// lobScenario is a parsed txtar file.
type lobScenario struct {
	archive  *txtar.Archive
	setup    string
	txn      string
	variants []lobVariant
}

// lobVariant is one cell of the matrix that a scenario's config.yaml lists.
type lobVariant struct {
	// dims lists the dimensions that config.yaml names, in a fixed order.
	dims []string
	// vals holds a value for every dimension, listed or not.
	vals map[string]string
}

// name returns "lob_enabled=true,storage=securefile_out_of_row", with only the
// dimensions that config.yaml lists, or "default" if it lists none.
func (v lobVariant) name() string {
	if len(v.dims) == 0 {
		return "default"
	}
	parts := make([]string, len(v.dims))
	for i, d := range v.dims {
		parts[i] = d + "=" + v.vals[d]
	}
	return strings.Join(parts, ",")
}

// parseLOBScenario parses the txtar data of one scenario file.
func parseLOBScenario(data []byte) (*lobScenario, error) {
	ar := txtar.Parse(data)
	s := &lobScenario{archive: ar}
	var config []byte
	var haveTxn bool
	for _, f := range ar.Files {
		switch {
		case f.Name == "config.yaml":
			config = f.Data
		case f.Name == "setup.sql":
			s.setup = string(f.Data)
		case f.Name == "txn.sql":
			s.txn, haveTxn = string(f.Data), true
		case isWantSection(f.Name):
			if _, _, err := parseWantName(f.Name); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unknown section %q", f.Name)
		}
	}
	if !haveTxn {
		return nil, fmt.Errorf("missing txn.sql section")
	}
	var err error
	if s.variants, err = parseLOBConfig(config); err != nil {
		return nil, fmt.Errorf("config.yaml: %w", err)
	}
	return s, nil
}

// parseLOBConfig parses config.yaml into the cartesian product of the
// dimensions it lists. Each value may be a scalar or a list.
func parseLOBConfig(data []byte) ([]lobVariant, error) {
	raw := map[string]any{}
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	asList := func(v any) []any {
		if l, ok := v.([]any); ok {
			return l
		}
		return []any{v}
	}

	var dims []string
	values := map[string][]string{}
	for key, v := range raw {
		switch key {
		case dimLOBEnabled:
			for _, e := range asList(v) {
				b, ok := e.(bool)
				if !ok {
					return nil, fmt.Errorf("%s: %v is not a bool", key, e)
				}
				values[key] = append(values[key], strconv.FormatBool(b))
			}
		case dimStorage:
			for _, e := range asList(v) {
				name, _ := e.(string)
				if _, ok := lobStorageClauses[name]; !ok {
					return nil, fmt.Errorf("%s: unknown storage %v", key, e)
				}
				values[key] = append(values[key], name)
			}
		default:
			return nil, fmt.Errorf("unknown key %q", key)
		}
		if len(values[key]) == 0 {
			return nil, fmt.Errorf("%s: empty list", key)
		}
	}
	for _, d := range []string{dimLOBEnabled, dimStorage} {
		if _, ok := values[d]; ok {
			dims = append(dims, d)
		}
	}

	variants := []lobVariant{{dims: dims, vals: map[string]string{
		dimLOBEnabled: "true",
		dimStorage:    defaultLOBStorage,
	}}}
	for _, d := range dims {
		var next []lobVariant
		for _, base := range variants {
			for _, val := range values[d] {
				v := lobVariant{dims: dims, vals: maps.Clone(base.vals)}
				v.vals[d] = val
				next = append(next, v)
			}
		}
		variants = next
	}
	return variants, nil
}

// lobPlaceholders expands ${SCHEMA}, ${TABLE} and ${LOB_STORAGE}.
func lobPlaceholders(src, schema, table string, v lobVariant) string {
	return strings.NewReplacer(
		"${SCHEMA}", schema,
		"${TABLE}", table,
		"${LOB_STORAGE}", lobStorageClauses[v.vals[dimStorage]],
	).Replace(src)
}

var plsqlStart = regexp.MustCompile(`(?is)^\s*(declare|begin|create\s+(or\s+replace\s+)?(procedure|function|package|trigger|type))\b`)

// splitSQL splits a script into statements. A plain statement ends at a ";"
// outside a string literal, and the ";" is not part of the statement. A PL/SQL
// block (BEGIN, DECLARE, or CREATE of a procedure, function, package, trigger
// or type) ends at a line that holds only "/", and it keeps its own final ";".
// "--" comments are dropped. "/* */" comments are not supported.
func splitSQL(src string) ([]string, error) {
	var (
		out   []string
		cur   strings.Builder
		inStr bool
	)
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" {
			out = append(out, s)
		}
		cur.Reset()
	}
	for line := range strings.SplitSeq(src, "\n") {
		line = strings.TrimRight(line, "\r")
		if !inStr && strings.TrimSpace(line) == "/" && plsqlStart.MatchString(cur.String()) {
			flush()
			continue
		}
	scan:
		for i := 0; i < len(line); i++ {
			c := line[i]
			switch {
			case inStr:
				// A doubled quote ends and reopens the literal.
				inStr = c != '\''
			case c == '\'':
				inStr = true
			case c == '-' && i+1 < len(line) && line[i+1] == '-':
				break scan
			case c == ';' && !plsqlStart.MatchString(cur.String()):
				flush()
				continue
			}
			cur.WriteByte(c)
		}
		cur.WriteByte('\n')
	}
	if inStr {
		return nil, fmt.Errorf("unterminated string literal")
	}
	if rest := strings.TrimSpace(cur.String()); rest != "" {
		if plsqlStart.MatchString(rest) {
			return nil, fmt.Errorf("PL/SQL block not terminated by a line with a single /: %.40q", rest)
		}
		return nil, fmt.Errorf("statement not terminated by ;: %.40q", rest)
	}
	return out, nil
}

// lobStmt is one statement of setup.sql or txn.sql, with the values of its
// ${BIND:...} placeholders as positional bind arguments.
type lobStmt struct {
	sql  string
	args []any
}

var lobBindRe = regexp.MustCompile(`\$\{BIND:([a-z]+)\(([^)]*)\)\}`)

// lobBinds replaces each ${BIND:fn(args)} in stmts with :1, :2, ... and
// collects the generated values as the bind arguments of the statement, so
// that the driver sends them like db.Exec(sql, value) does. The functions are
//
//	repeat(S,N)  a string of N copies of the text S (bound as a string)
//	bytes(HH,N)  N copies of the byte HH, two hex digits (bound as []byte)
//	hex(HEX)     the bytes of the hex string HEX (bound as []byte)
func lobBinds(stmts []string) ([]lobStmt, error) {
	out := make([]lobStmt, 0, len(stmts))
	for _, stmt := range stmts {
		var (
			args []any
			err  error
		)
		sql := lobBindRe.ReplaceAllStringFunc(stmt, func(m string) string {
			sub := lobBindRe.FindStringSubmatch(m)
			v, verr := lobBindValue(sub[1], sub[2])
			if verr != nil {
				err = fmt.Errorf("%s: %w", m, verr)
				return m
			}
			args = append(args, v)
			return ":" + strconv.Itoa(len(args))
		})
		if err != nil {
			return nil, err
		}
		if strings.Contains(sql, "${BIND") {
			return nil, fmt.Errorf("malformed ${BIND:...} in %.60q", stmt)
		}
		out = append(out, lobStmt{sql: sql, args: args})
	}
	return out, nil
}

// lobBindMax bounds a generated value, so that a typo does not allocate
// gigabytes.
const lobBindMax = 64 << 20

func lobBindValue(fn, arg string) (any, error) {
	parts := strings.Split(arg, ",")
	count := func(s string) (int, error) {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 0 || n > lobBindMax {
			return 0, fmt.Errorf("bad count %q", s)
		}
		return n, nil
	}
	switch fn {
	case "repeat":
		if len(parts) != 2 {
			return nil, fmt.Errorf("want repeat(TEXT,COUNT)")
		}
		n, err := count(parts[1])
		if err != nil {
			return nil, err
		}
		if len(parts[0])*n > lobBindMax {
			return nil, fmt.Errorf("value too large")
		}
		return strings.Repeat(parts[0], n), nil
	case "bytes":
		if len(parts) != 2 {
			return nil, fmt.Errorf("want bytes(HH,COUNT)")
		}
		b, err := hex.DecodeString(strings.TrimSpace(parts[0]))
		if err != nil || len(b) != 1 {
			return nil, fmt.Errorf("want one byte as two hex digits, got %q", parts[0])
		}
		n, err := count(parts[1])
		if err != nil {
			return nil, err
		}
		return bytes.Repeat(b, n), nil
	case "hex":
		b, err := hex.DecodeString(strings.TrimSpace(arg))
		if err != nil {
			return nil, fmt.Errorf("bad hex: %w", err)
		}
		return b, nil
	}
	return nil, fmt.Errorf("unknown bind function %q", fn)
}

// lobEvent is one published event, reduced to the stable fields.
type lobEvent struct {
	Operation string         `json:"operation"`
	Table     string         `json:"table"`
	Data      map[string]any `json:"data"`
}

// lobTablePlaceholder replaces the scenario's table name in want sections.
const lobTablePlaceholder = "${TABLE}"

// normalizeLOBEvent builds the comparable form of a published message. The
// payload carries the row after the change and nothing else, so there are no
// old values to compare. The SCN, timestamps, transaction ID, rs_id and
// schema name are metadata and are not part of the result.
func normalizeLOBEvent(operation, table string, payload []byte, scenarioTable string) (lobEvent, error) {
	ev := lobEvent{Operation: operation, Table: table}
	if strings.EqualFold(table, scenarioTable) {
		ev.Table = lobTablePlaceholder
	}
	if err := json.Unmarshal(payload, &ev.Data); err != nil {
		return ev, fmt.Errorf("payload is not a JSON object: %w", err)
	}
	for k, v := range ev.Data {
		if s, ok := v.(string); ok && len(s) > lobInlineMax {
			sum := sha256.Sum256([]byte(s))
			ev.Data[k] = map[string]any{"len": len(s), "sha256": hex.EncodeToString(sum[:])}
		}
	}
	return ev, nil
}

// formatLOBEvents renders events as JSON lines, in order.
func formatLOBEvents(events []lobEvent) (string, error) {
	var sb strings.Builder
	for _, ev := range events {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(ev); err != nil {
			return "", err
		}
		sb.Write(buf.Bytes())
	}
	return sb.String(), nil
}

func isWantSection(name string) bool {
	return name == "want.jsonl" || (strings.HasPrefix(name, "want.") && strings.HasSuffix(name, ".jsonl"))
}

// parseWantName returns the key/value pairs of "want.k=v,k=v.jsonl".
func parseWantName(name string) (pairs [][2]string, plain bool, err error) {
	if name == "want.jsonl" {
		return nil, true, nil
	}
	spec := strings.TrimSuffix(strings.TrimPrefix(name, "want."), ".jsonl")
	for kv := range strings.SplitSeq(spec, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || (k != dimLOBEnabled && k != dimStorage) {
			return nil, false, fmt.Errorf("bad want section name %q", name)
		}
		pairs = append(pairs, [2]string{k, v})
	}
	return pairs, false, nil
}

// selectWant returns the want section for a variant: the one whose pairs all
// match the variant, preferring the most pairs.
func selectWant(ar *txtar.Archive, v lobVariant) (string, bool) {
	best, bestN, found := "", -1, false
	for _, f := range ar.Files {
		if !isWantSection(f.Name) {
			continue
		}
		pairs, _, err := parseWantName(f.Name)
		if err != nil {
			continue
		}
		match := true
		for _, p := range pairs {
			if v.vals[p[0]] != p[1] {
				match = false
			}
		}
		if match && len(pairs) > bestN {
			best, bestN, found = string(f.Data), len(pairs), true
		}
	}
	return best, found
}

// withWantSections returns the archive with its want sections replaced by the
// smallest set that describes the actual output of every variant. It drops
// each dimension that the output does not depend on.
func withWantSections(ar *txtar.Archive, variants []lobVariant, outputs map[string]string) []byte {
	var dims []string
	if len(variants) > 0 {
		dims = variants[0].dims
	}

	keyOf := func(v lobVariant, subset []string) string {
		parts := make([]string, len(subset))
		for i, d := range subset {
			parts[i] = d + "=" + v.vals[d]
		}
		return strings.Join(parts, ",")
	}

	// Subsets of dims in order of size, then declaration order.
	subsets := [][]string{nil}
	for _, d := range dims {
		for _, s := range slices.Clone(subsets) {
			subsets = append(subsets, append(slices.Clone(s), d))
		}
	}
	sort.SliceStable(subsets, func(i, j int) bool { return len(subsets[i]) < len(subsets[j]) })

	var chosen []string
	groups := map[string]string{}
	for _, subset := range subsets {
		g := map[string]string{}
		ok := true
		for _, v := range variants {
			k := keyOf(v, subset)
			if prev, seen := g[k]; seen && prev != outputs[v.name()] {
				ok = false
				break
			}
			g[k] = outputs[v.name()]
		}
		if ok {
			chosen, groups = subset, g
			break
		}
	}

	out := &txtar.Archive{Comment: ar.Comment}
	for _, f := range ar.Files {
		if !isWantSection(f.Name) {
			out.Files = append(out.Files, f)
		}
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		name := "want.jsonl"
		if len(chosen) > 0 {
			name = "want." + k + ".jsonl"
		}
		out.Files = append(out.Files, txtar.File{Name: name, Data: []byte(groups[k])})
	}
	return txtar.Format(out)
}
