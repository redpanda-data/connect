// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

// Helpers for the file-driven LOB scenarios in testdata/lob. The helpers that
// the schema suite shares are in scenario_test.go. Nothing in this file needs
// Oracle, so lob_scenario_unit_test.go covers it with plain unit tests. The
// Oracle-dependent runner is in integration_lob_scenarios_test.go.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"golang.org/x/tools/txtar"
)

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
	variants []scenarioVariant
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

// lobDims are the dimensions that a LOB scenario's config.yaml can list.
var lobDims = []dimSpec{
	{name: dimLOBEnabled, def: "true", parse: boolDim},
	{name: dimStorage, def: defaultLOBStorage, parse: func(v any) (string, error) {
		name, _ := v.(string)
		if _, ok := lobStorageClauses[name]; !ok {
			return "", fmt.Errorf("unknown storage %v", v)
		}
		return name, nil
	}},
}

// parseLOBConfig parses config.yaml into the variants of a LOB scenario.
func parseLOBConfig(data []byte) ([]scenarioVariant, error) {
	return parseMatrix(data, lobDims)
}

// lobPlaceholders expands ${SCHEMA}, ${TABLE} and ${LOB_STORAGE}.
func lobPlaceholders(src, schema, table string, v scenarioVariant) string {
	return strings.NewReplacer(
		"${SCHEMA}", schema,
		"${TABLE}", table,
		"${LOB_STORAGE}", lobStorageClauses[v.vals[dimStorage]],
	).Replace(src)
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
	abbreviateLong(ev.Data)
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
	pairs, err = parseSelector(spec, []string{dimLOBEnabled, dimStorage})
	if err != nil {
		return nil, false, fmt.Errorf("bad want section name %q", name)
	}
	return pairs, false, nil
}

// selectWant returns the want section for a variant: the one whose pairs all
// match the variant, preferring the most pairs.
func selectWant(ar *txtar.Archive, v scenarioVariant) (string, bool) {
	return selectSection(ar, v, func(name string) ([][2]string, bool) {
		if !isWantSection(name) {
			return nil, false
		}
		pairs, _, err := parseWantName(name)
		return pairs, err == nil
	})
}

// withWantSections returns the archive with its want sections replaced by the
// smallest set that describes the actual output of every variant. It drops
// each dimension that the output does not depend on.
func withWantSections(ar *txtar.Archive, variants []scenarioVariant, outputs map[string]string) []byte {
	chosen, groups := minimalDims(variants, outputs)
	out := &txtar.Archive{Comment: ar.Comment}
	for _, f := range ar.Files {
		if !isWantSection(f.Name) {
			out.Files = append(out.Files, f)
		}
	}
	for _, k := range sortedKeys(groups) {
		name := "want.jsonl"
		if len(chosen) > 0 {
			name = "want." + k + ".jsonl"
		}
		out.Files = append(out.Files, txtar.File{Name: name, Data: []byte(groups[k])})
	}
	return txtar.Format(out)
}
