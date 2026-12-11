// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

// Helpers for the file-driven schema scenarios in testdata/schema. The helpers
// that the LOB suite shares are in scenario_test.go. Nothing in this file needs
// Oracle, so schema_scenario_unit_test.go covers it with plain unit tests. The
// Oracle-dependent runner is in integration_schema_scenarios_test.go.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/tools/txtar"
)

const (
	dimUnboundedNumber = "unbounded_number_handling"

	// schemaTablePlaceholder replaces the table name in the schema sections.
	schemaTablePlaceholder = "${TABLE}"

	// schemaIDColumn is the column that the value comparison skips: its value
	// is the ${ID} of the phase, so it differs by design.
	schemaIDColumn = "ID"

	// Kinds of golden section.
	kindSchema = "schema"
	kindValues = "values"
)

// schemaDims are the dimensions that a schema scenario's config.yaml can list.
// Both are connector settings that change what the connector publishes.
var schemaDims = []dimSpec{
	{name: dimUnboundedNumber, def: "precise", parse: enumDim("precise", "float64")},
	{name: dimLOBEnabled, def: "true", parse: boolDim},
}

// schemaScenario is a parsed txtar file.
type schemaScenario struct {
	archive  *txtar.Archive
	setup    string
	rows     string
	changes  string
	variants []scenarioVariant
}

// parseSchemaScenario parses the txtar data of one scenario file.
func parseSchemaScenario(data []byte) (*schemaScenario, error) {
	ar := txtar.Parse(data)
	s := &schemaScenario{archive: ar}
	var (
		config   []byte
		haveRows bool
	)
	for _, f := range ar.Files {
		switch {
		case f.Name == "config.yaml":
			config = f.Data
		case f.Name == "setup.sql":
			s.setup = string(f.Data)
		case f.Name == "rows.sql":
			s.rows, haveRows = string(f.Data), true
		case f.Name == "changes.sql":
			s.changes = string(f.Data)
		case strings.HasPrefix(f.Name, "want."):
			if _, err := parseSchemaWantName(f.Name); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unknown section %q", f.Name)
		}
	}
	if !haveRows {
		return nil, fmt.Errorf("missing rows.sql section")
	}
	if strings.Contains(s.setup, "${ID}") {
		return nil, fmt.Errorf("setup.sql must not use ${ID}: it runs once for all phases")
	}
	var err error
	if s.variants, err = parseMatrix(config, schemaDims); err != nil {
		return nil, fmt.Errorf("config.yaml: %w", err)
	}
	return s, nil
}

// schemaPlaceholders expands ${SCHEMA}, ${TABLE} and ${ID}.
func schemaPlaceholders(src, schema, table string, id int) string {
	return strings.NewReplacer(
		"${SCHEMA}", schema,
		"${TABLE}", table,
		"${ID}", strconv.Itoa(id),
	).Replace(src)
}

// schemaWant is the parsed name of a golden section,
// "want.KIND[.PHASES][.SELECTOR].jsonl".
type schemaWant struct {
	kind string
	// phases is "" for the section that holds every phase, or the phases
	// that the section holds joined by "+", for example "insert+update".
	phases string
	// pairs is the variant selector, "k=v,k=v".
	pairs [][2]string
}

// stem is the name of the section without the selector: "schema" or
// "values.snapshot".
func (w schemaWant) stem() string {
	if w.phases == "" {
		return w.kind
	}
	return w.kind + "." + w.phases
}

func parseSchemaWantName(name string) (schemaWant, error) {
	bad := func() (schemaWant, error) { return schemaWant{}, fmt.Errorf("bad want section name %q", name) }
	if !strings.HasPrefix(name, "want.") || !strings.HasSuffix(name, ".jsonl") {
		return bad()
	}
	parts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(name, "want."), ".jsonl"), ".")
	var w schemaWant
	w.kind = parts[0]
	if w.kind != kindSchema && w.kind != kindValues {
		return bad()
	}
	var haveSel bool
	for _, p := range parts[1:] {
		if strings.Contains(p, "=") {
			if haveSel {
				return bad()
			}
			pairs, err := parseSelector(p, dimNames(schemaDims))
			if err != nil {
				return bad()
			}
			w.pairs, haveSel = pairs, true
			continue
		}
		if w.phases != "" || p == "" || haveSel {
			return bad()
		}
		w.phases = p
	}
	return w, nil
}

func dimNames(specs []dimSpec) []string {
	out := make([]string, len(specs))
	for i, s := range specs {
		out[i] = s.name
	}
	return out
}

// phaseObs is what the connector published in one phase of a variant.
type phaseObs struct {
	// name is the phase: "snapshot", "insert", "update", "delete" or
	// "restart", with "#2", "#3" for a second event of the same operation.
	name string
	// schema is the normalised schema, see renderSchema.
	schema string
	// fingerprint is the fingerprint that the schema metadata carries.
	fingerprint string
	// values is the normalised row, see renderValues. It is empty for a phase
	// that is not compared by value.
	values string
}

// noEvent is the text of a phase in which the connector published no event for
// the row, in both the schema and the values sections.
const noEvent = "(no event published)\n"

// missingPhase is the observation of a phase in which the connector published
// nothing for the row. The golden records it, so that the loss shows in review.
func missingPhase(name string) phaseObs {
	return phaseObs{name: name, schema: noEvent, fingerprint: "(none)", values: noEvent}
}

// renderSchema turns the schema metadata of a message into the text of the
// golden: one JSON line per node, parent before children, children indented by
// two spaces per level. The fingerprints are not part of the text, because the
// root one depends on the table name, and the table name at the root is
// replaced by ${TABLE}. The root fingerprint is returned apart.
func renderSchema(raw any, table string) (text, fingerprint string, err error) {
	b, err := json.Marshal(raw)
	if err != nil {
		return "", "", err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var root map[string]any
	if err := dec.Decode(&root); err != nil {
		return "", "", fmt.Errorf("schema metadata is not an object: %w", err)
	}
	fingerprint, _ = root["fingerprint"].(string)
	delete(root, "fingerprint")
	if name, _ := root["name"].(string); strings.EqualFold(name, table) {
		root["name"] = schemaTablePlaceholder
	}

	var sb strings.Builder
	var walk func(node map[string]any, depth int) error
	walk = func(node map[string]any, depth int) error {
		children, _ := node["children"].([]any)
		own := make(map[string]any, len(node))
		for k, v := range node {
			if k != "children" && k != "fingerprint" {
				own[k] = v
			}
		}
		line, err := marshalNoEscape(own)
		if err != nil {
			return err
		}
		sb.WriteString(strings.Repeat("  ", depth))
		sb.WriteString(line)
		for _, c := range children {
			cm, ok := c.(map[string]any)
			if !ok {
				return fmt.Errorf("child is not an object: %v", c)
			}
			if err := walk(cm, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(root, 0); err != nil {
		return "", "", err
	}
	return sb.String(), fingerprint, nil
}

// marshalNoEscape renders v as one JSON line, with sorted keys and without
// HTML escaping.
func marshalNoEscape(v any) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// renderValues turns a published row into one JSON line, in the same form in
// every phase: numbers stay numbers and strings stay strings, so a phase that
// renders a value differently gives a different line. The ID column is left
// out, and a string longer than inlineMax bytes is replaced by its length and
// SHA-256.
func renderValues(payload []byte) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	var data map[string]any
	if err := dec.Decode(&data); err != nil {
		return "", fmt.Errorf("payload is not a JSON object: %w", err)
	}
	delete(data, schemaIDColumn)
	abbreviateLong(data)
	return marshalNoEscape(data)
}

// phaseGroup is a set of phases that published the same thing.
type phaseGroup struct {
	phases  []string
	content string
}

// groupPhases groups the phases by key, in the order in which each group first
// appears.
func groupPhases(names []string, key func(i int) string, content func(i int) string) []phaseGroup {
	var groups []phaseGroup
	index := map[string]int{}
	for i, n := range names {
		k := key(i)
		gi, ok := index[k]
		if !ok {
			gi = len(groups)
			index[k] = gi
			groups = append(groups, phaseGroup{content: content(i)})
		}
		groups[gi].phases = append(groups[gi].phases, n)
	}
	return groups
}

// groupsToSections names the groups of one kind. One group, which holds every
// phase, is "KIND". Several groups are "KIND.PHASES" each, which is what marks
// a divergence between the phases.
func groupsToSections(kind string, groups []phaseGroup) []txtar.File {
	var out []txtar.File
	for _, g := range groups {
		name := kind
		if len(groups) > 1 {
			name += "." + strings.Join(g.phases, "+")
		}
		out = append(out, txtar.File{Name: name, Data: []byte(g.content)})
	}
	return out
}

// kindSections returns, for each kind, the sections that describe the phases:
// the schema is compared in every phase, and the values only in the phases
// that have them. A phase that has the same schema text but another
// fingerprint than an earlier phase gets its own group, with the same content,
// so a fingerprint divergence shows in the golden too.
func kindSections(obs []phaseObs) map[string][]txtar.File {
	names := make([]string, len(obs))
	for i, o := range obs {
		names[i] = o.name
	}
	fpClass := map[string]int{}
	for _, o := range obs {
		if _, ok := fpClass[o.fingerprint]; !ok {
			fpClass[o.fingerprint] = len(fpClass)
		}
	}
	schemaGroups := groupPhases(names,
		func(i int) string { return strconv.Itoa(fpClass[obs[i].fingerprint]) + "\x00" + obs[i].schema },
		func(i int) string { return obs[i].schema })

	var valNames []string
	var valObs []phaseObs
	for _, o := range obs {
		if o.values != "" {
			valNames = append(valNames, o.name)
			valObs = append(valObs, o)
		}
	}
	valueGroups := groupPhases(valNames,
		func(i int) string { return valObs[i].values },
		func(i int) string { return valObs[i].values })

	return map[string][]txtar.File{
		kindSchema: groupsToSections(kindSchema, schemaGroups),
		kindValues: groupsToSections(kindValues, valueGroups),
	}
}

// diverges reports whether any kind has more than one group of phases.
func diverges(sections map[string][]txtar.File) bool {
	for _, files := range sections {
		if len(files) > 1 {
			return true
		}
	}
	return false
}

// sectionsText renders sections as the txtar text that is compared with the
// golden. Sections are in a fixed order.
func sectionsText(files []txtar.File) string {
	files = append([]txtar.File(nil), files...)
	sort.SliceStable(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return string(txtar.Format(&txtar.Archive{Files: files}))
}

// wantText returns the golden sections of one kind that apply to a variant, in
// the form of sectionsText. For each stem the section with the most matching
// selector pairs wins. It returns false if the file has no section of the kind
// for the variant.
func wantText(ar *txtar.Archive, kind string, v scenarioVariant) (string, bool) {
	stems := map[string]struct{}{}
	for _, f := range ar.Files {
		if w, err := parseSchemaWantName(f.Name); err == nil && w.kind == kind {
			stems[w.stem()] = struct{}{}
		}
	}
	var files []txtar.File
	for stem := range stems {
		data, ok := selectSection(ar, v, func(name string) ([][2]string, bool) {
			w, err := parseSchemaWantName(name)
			return w.pairs, err == nil && w.stem() == stem
		})
		if ok {
			files = append(files, txtar.File{Name: stem, Data: []byte(data)})
		}
	}
	if len(files) == 0 {
		return "", false
	}
	return sectionsText(files), true
}

// withSchemaWantSections returns the archive with its want sections replaced by
// the smallest set that describes the actual output of every variant. outputs
// holds, per kind and variant name, the sectionsText of the actual output. It
// drops each dimension that the output of a kind does not depend on.
func withSchemaWantSections(ar *txtar.Archive, variants []scenarioVariant, outputs map[string]map[string]string) []byte {
	out := &txtar.Archive{Comment: ar.Comment}
	for _, f := range ar.Files {
		if !strings.HasPrefix(f.Name, "want.") {
			out.Files = append(out.Files, f)
		}
	}
	for _, kind := range []string{kindSchema, kindValues} {
		chosen, groups := minimalDims(variants, outputs[kind])
		for _, k := range sortedKeys(groups) {
			for _, f := range txtar.Parse([]byte(groups[k])).Files {
				name := "want." + f.Name
				if len(chosen) > 0 {
					name += "." + k
				}
				out.Files = append(out.Files, txtar.File{Name: name + ".jsonl", Data: f.Data})
			}
		}
	}
	return txtar.Format(out)
}

// columnDiffs lists, column by column, how the schema text of two phases
// differ. Each line of a schema text is one JSON node with a "name".
func columnDiffs(a, b string) []string {
	index := func(text string) (names []string, byName map[string]string) {
		byName = map[string]string{}
		for line := range strings.SplitSeq(strings.TrimRight(text, "\n"), "\n") {
			var n struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal([]byte(strings.TrimSpace(line)), &n)
			names = append(names, n.Name)
			byName[n.Name] = strings.TrimSpace(line)
		}
		return names, byName
	}
	an, am := index(a)
	bn, bm := index(b)
	var out []string
	for _, n := range an {
		switch {
		case bm[n] == "":
			out = append(out, fmt.Sprintf("column %s only in first: %s", n, am[n]))
		case am[n] != bm[n]:
			out = append(out, fmt.Sprintf("column %s: %s  vs  %s", n, am[n], bm[n]))
		}
	}
	for _, n := range bn {
		if am[n] == "" {
			out = append(out, fmt.Sprintf("column %s only in second: %s", n, bm[n]))
		}
	}
	return out
}

// divergingKinds names the kinds that have more than one group of phases.
func divergingKinds(sections map[string][]txtar.File) string {
	var kinds []string
	for _, kind := range []string{kindSchema, kindValues} {
		if len(sections[kind]) > 1 {
			kinds = append(kinds, kind)
		}
	}
	return strings.Join(kinds, " and ")
}

// divergenceReport lists what differs between the first phase (the snapshot)
// and each later phase: the schema column by column, the fingerprint, and the
// value of each column. It is empty when the phases agree.
func divergenceReport(obs []phaseObs) []string {
	if len(obs) == 0 {
		return nil
	}
	var out []string
	ref := obs[0]
	for _, o := range obs[1:] {
		if o.schema == noEvent {
			out = append(out, fmt.Sprintf("no event published in phase %s", o.name))
			continue
		}
		for _, d := range columnDiffs(ref.schema, o.schema) {
			out = append(out, fmt.Sprintf("schema %s -> %s: %s", ref.name, o.name, d))
		}
		if ref.fingerprint != o.fingerprint {
			out = append(out, fmt.Sprintf("fingerprint %s=%s -> %s=%s", ref.name, ref.fingerprint, o.name, o.fingerprint))
		}
		if ref.values != "" && o.values != "" && ref.values != o.values {
			for _, d := range valueDiffs(ref.values, o.values) {
				out = append(out, fmt.Sprintf("value %s -> %s: %s", ref.name, o.name, d))
			}
		}
	}
	return out
}

// valueDiffs lists the columns whose rendered value differs between two
// renderValues results.
func valueDiffs(a, b string) []string {
	decode := func(s string) map[string]json.RawMessage {
		m := map[string]json.RawMessage{}
		_ = json.Unmarshal([]byte(s), &m)
		return m
	}
	am, bm := decode(a), decode(b)
	cols := map[string]struct{}{}
	for k := range am {
		cols[k] = struct{}{}
	}
	for k := range bm {
		cols[k] = struct{}{}
	}
	var out []string
	for _, k := range sortedKeys(cols) {
		if !bytes.Equal(am[k], bm[k]) {
			out = append(out, fmt.Sprintf("column %s: %s  vs  %s", k, am[k], bm[k]))
		}
	}
	return out
}
