// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

// Helpers that the file-driven scenario suites share: the LOB suite in
// testdata/lob and the schema suite in testdata/schema. Both read txtar files
// with SQL sections, run them against Oracle for each variant of a matrix of
// connector settings, and compare the output to golden sections in the file.
// Nothing in this file needs Oracle, so scenario_unit_test.go covers it with
// plain unit tests.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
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

// inlineMax is the longest string, in bytes, that a golden section holds
// literally. A longer string in the row data is replaced by its length and
// SHA-256.
const inlineMax = 64

// abbreviateLong replaces each string in data that is longer than inlineMax
// bytes by {"len":N,"sha256":"..."}, in place.
func abbreviateLong(data map[string]any) {
	for k, v := range data {
		if s, ok := v.(string); ok && len(s) > inlineMax {
			sum := sha256.Sum256([]byte(s))
			data[k] = map[string]any{"len": len(s), "sha256": hex.EncodeToString(sum[:])}
		}
	}
}

// dimSpec describes one dimension of a scenario's config.yaml matrix: a
// connector setting that the scenario varies.
type dimSpec struct {
	name string
	// def is the value of a variant that does not list the dimension.
	def string
	// parse validates one element of the YAML value and returns its string
	// form.
	parse func(v any) (string, error)
}

// boolDim parses a bool.
func boolDim(v any) (string, error) {
	b, ok := v.(bool)
	if !ok {
		return "", fmt.Errorf("%v is not a bool", v)
	}
	return strconv.FormatBool(b), nil
}

// enumDim returns a parser for one of the listed strings.
func enumDim(allowed ...string) func(any) (string, error) {
	return func(v any) (string, error) {
		s, _ := v.(string)
		if !slices.Contains(allowed, s) {
			return "", fmt.Errorf("%v is not one of %s", v, strings.Join(allowed, ", "))
		}
		return s, nil
	}
}

// scenarioVariant is one cell of the matrix that a scenario's config.yaml
// lists.
type scenarioVariant struct {
	// dims lists the dimensions that config.yaml names, in the order of the
	// suite's dimSpecs.
	dims []string
	// vals holds a value for every dimension of the suite, listed or not.
	vals map[string]string
}

// name returns "lob_enabled=true,storage=securefile_out_of_row", with only the
// dimensions that config.yaml lists, or "default" if it lists none.
func (v scenarioVariant) name() string {
	if len(v.dims) == 0 {
		return "default"
	}
	return selectorKey(v, v.dims)
}

// selectorKey returns "k=v,k=v" for the given dimensions of v.
func selectorKey(v scenarioVariant, subset []string) string {
	parts := make([]string, len(subset))
	for i, d := range subset {
		parts[i] = d + "=" + v.vals[d]
	}
	return strings.Join(parts, ",")
}

// parseMatrix parses config.yaml into the cartesian product of the dimensions
// it lists. Each value may be a scalar or a list. A key that is not one of
// specs is an error.
func parseMatrix(data []byte, specs []dimSpec) ([]scenarioVariant, error) {
	raw := map[string]any{}
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	for key := range raw {
		if !slices.ContainsFunc(specs, func(s dimSpec) bool { return s.name == key }) {
			return nil, fmt.Errorf("unknown key %q", key)
		}
	}

	var dims []string
	values := map[string][]string{}
	defaults := map[string]string{}
	for _, spec := range specs {
		defaults[spec.name] = spec.def
		v, ok := raw[spec.name]
		if !ok {
			continue
		}
		list, isList := v.([]any)
		if !isList {
			list = []any{v}
		}
		for _, e := range list {
			s, err := spec.parse(e)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", spec.name, err)
			}
			values[spec.name] = append(values[spec.name], s)
		}
		if len(values[spec.name]) == 0 {
			return nil, fmt.Errorf("%s: empty list", spec.name)
		}
		dims = append(dims, spec.name)
	}

	variants := []scenarioVariant{{dims: dims, vals: defaults}}
	for _, d := range dims {
		var next []scenarioVariant
		for _, base := range variants {
			for _, val := range values[d] {
				v := scenarioVariant{dims: dims, vals: maps.Clone(base.vals)}
				v.vals[d] = val
				next = append(next, v)
			}
		}
		variants = next
	}
	return variants, nil
}

// parseSelector parses the "k=v,k=v" selector of a golden section name. Each
// key must be one of valid.
func parseSelector(spec string, valid []string) ([][2]string, error) {
	var pairs [][2]string
	for kv := range strings.SplitSeq(spec, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || !slices.Contains(valid, k) {
			return nil, fmt.Errorf("bad selector %q", spec)
		}
		pairs = append(pairs, [2]string{k, v})
	}
	return pairs, nil
}

// selectSection returns the data of the golden section for a variant: of the
// sections that sel accepts, the one whose selector pairs all match the
// variant, preferring the most pairs. sel returns false for a file that is not
// a golden section of the kind wanted.
func selectSection(ar *txtar.Archive, v scenarioVariant, sel func(name string) ([][2]string, bool)) (string, bool) {
	best, bestN, found := "", -1, false
	for _, f := range ar.Files {
		pairs, ok := sel(f.Name)
		if !ok {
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

// minimalDims finds the smallest set of the variants' dimensions that the
// outputs depend on, trying subsets in order of size and then declaration
// order. It returns that set, and the output for each value of it, keyed by
// selectorKey. The key is empty when the output does not depend on any
// dimension.
func minimalDims(variants []scenarioVariant, outputs map[string]string) (chosen []string, groups map[string]string) {
	var dims []string
	if len(variants) > 0 {
		dims = variants[0].dims
	}
	subsets := [][]string{nil}
	for _, d := range dims {
		for _, s := range slices.Clone(subsets) {
			subsets = append(subsets, append(slices.Clone(s), d))
		}
	}
	sort.SliceStable(subsets, func(i, j int) bool { return len(subsets[i]) < len(subsets[j]) })

	for _, subset := range subsets {
		g := map[string]string{}
		ok := true
		for _, v := range variants {
			k := selectorKey(v, subset)
			if prev, seen := g[k]; seen && prev != outputs[v.name()] {
				ok = false
				break
			}
			g[k] = outputs[v.name()]
		}
		if ok {
			return subset, g
		}
	}
	return nil, map[string]string{}
}

// sortedKeys returns the keys of m in order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// scenarioTableName returns a table name that is unique per scenario and
// variant. It is at most 25 bytes, so that the marker table name, which adds
// "_MARK", is at most 30. A scenario table with a longer name publishes no
// events at all (see the LOB README).
func scenarioTableName(prefix string, scenarioIdx int, base string, variantIdx int) string {
	prefix = fmt.Sprintf("%s%d_%d_", prefix, scenarioIdx, variantIdx)
	name := strings.Trim(nonIdent.ReplaceAllString(strings.ToUpper(base), "_"), "_")
	if room := 25 - len(prefix); len(name) > room {
		name = name[:room]
	}
	return prefix + name
}

var nonIdent = regexp.MustCompile(`[^A-Z0-9]+`)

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

// sqlStmt is one statement of a scenario SQL section, with the values of its
// ${BIND:...} placeholders as positional bind arguments.
type sqlStmt struct {
	sql  string
	args []any
}

var bindRe = regexp.MustCompile(`\$\{BIND:([a-z]+)\(([^)]*)\)\}`)

// expandBinds replaces each ${BIND:fn(args)} in stmts with :1, :2, ... and
// collects the generated values as the bind arguments of the statement, so
// that the driver sends them like db.Exec(sql, value) does. The functions are
//
//	repeat(S,N)  a string of N copies of the text S (bound as a string)
//	bytes(HH,N)  N copies of the byte HH, two hex digits (bound as []byte)
//	hex(HEX)     the bytes of the hex string HEX (bound as []byte)
func expandBinds(stmts []string) ([]sqlStmt, error) {
	out := make([]sqlStmt, 0, len(stmts))
	for _, stmt := range stmts {
		var (
			args []any
			err  error
		)
		sql := bindRe.ReplaceAllStringFunc(stmt, func(m string) string {
			sub := bindRe.FindStringSubmatch(m)
			v, verr := bindValue(sub[1], sub[2])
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
		out = append(out, sqlStmt{sql: sql, args: args})
	}
	return out, nil
}

// bindMax bounds a generated value, so that a typo does not allocate
// gigabytes.
const bindMax = 64 << 20

func bindValue(fn, arg string) (any, error) {
	parts := strings.Split(arg, ",")
	count := func(s string) (int, error) {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 0 || n > bindMax {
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
		if len(parts[0])*n > bindMax {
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
