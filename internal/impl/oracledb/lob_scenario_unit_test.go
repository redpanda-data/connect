// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/tools/txtar"
)

func TestLOBScenarioConfigMatrix(t *testing.T) {
	tests := []struct {
		name        string
		conf        string
		wantNames   []string
		errContains string
	}{
		{name: "empty", conf: "", wantNames: []string{"default"}},
		{name: "scalar", conf: "lob_enabled: false", wantNames: []string{"lob_enabled=false"}},
		{
			name:      "list",
			conf:      "lob_enabled: [true, false]",
			wantNames: []string{"lob_enabled=true", "lob_enabled=false"},
		},
		{
			name: "product",
			conf: "lob_enabled: [true, false]\nstorage: [securefile_in_row, basicfile_out_of_row]",
			wantNames: []string{
				"lob_enabled=true,storage=securefile_in_row",
				"lob_enabled=true,storage=basicfile_out_of_row",
				"lob_enabled=false,storage=securefile_in_row",
				"lob_enabled=false,storage=basicfile_out_of_row",
			},
		},
		{name: "unknown key", conf: "foo: 1", errContains: `unknown key "foo"`},
		{name: "unknown storage", conf: "storage: nope", errContains: "unknown storage"},
		{name: "not a bool", conf: "lob_enabled: maybe", errContains: "not a bool"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseLOBConfig([]byte(test.conf))
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			var names []string
			for _, v := range got {
				names = append(names, v.name())
			}
			assert.Equal(t, test.wantNames, names)
		})
	}
}

func TestLOBScenarioPlaceholders(t *testing.T) {
	v := scenarioVariant{vals: map[string]string{dimStorage: "basicfile_in_row"}}
	got := lobPlaceholders("CREATE TABLE ${SCHEMA}.${TABLE} (b CLOB) LOB (b) STORE AS ${LOB_STORAGE}", "S", "T", v)
	assert.Equal(t, "CREATE TABLE S.T (b CLOB) LOB (b) STORE AS BASICFILE (ENABLE STORAGE IN ROW)", got)
}

func TestLOBScenarioNormalizeEvent(t *testing.T) {
	long := strings.Repeat("x", 65)
	ev, err := normalizeLOBEvent("update", "LS0_X_0", []byte(`{"ID":"1","SHORT":"`+strings.Repeat("y", 64)+`","BODY":"`+long+`","N":null}`), "LS0_X_0")
	require.NoError(t, err)
	got, err := formatLOBEvents([]lobEvent{ev})
	require.NoError(t, err)
	assert.Equal(t, `{"operation":"update","table":"${TABLE}","data":{"BODY":{"len":65,"sha256":"`+
		"9537c5fdf120482f7d58d25e9ed583f52c02b4e304ea814db1633ad565aed7e9"+`"},"ID":"1","N":null,"SHORT":"`+
		strings.Repeat("y", 64)+`"}}`+"\n", got)

	_, err = normalizeLOBEvent("insert", "T", []byte(`[1]`), "T")
	require.Error(t, err)
}

func TestLOBScenarioSelectWantAndUpdate(t *testing.T) {
	src := "# header\n\n-- txn.sql --\nCOMMIT;\n-- want.jsonl --\nold\n-- want.lob_enabled=false.jsonl --\nold false\n"
	sc := txtar.Parse([]byte(src))
	on := scenarioVariant{dims: []string{dimLOBEnabled}, vals: map[string]string{dimLOBEnabled: "true"}}
	off := scenarioVariant{dims: []string{dimLOBEnabled}, vals: map[string]string{dimLOBEnabled: "false"}}

	got, ok := selectWant(sc, on)
	require.True(t, ok)
	assert.Equal(t, "old\n", got)
	got, ok = selectWant(sc, off)
	require.True(t, ok)
	assert.Equal(t, "old false\n", got)

	variants := []scenarioVariant{on, off}

	// Identical output collapses to one section.
	out := string(withWantSections(sc, variants, map[string]string{on.name(): "a\n", off.name(): "a\n"}))
	assert.Equal(t, "# header\n\n-- txn.sql --\nCOMMIT;\n-- want.jsonl --\na\n", out)

	// Differing output gets one section per value.
	out = string(withWantSections(sc, variants, map[string]string{on.name(): "a\n", off.name(): "b\n"}))
	assert.Equal(t, "# header\n\n-- txn.sql --\nCOMMIT;\n-- want.lob_enabled=false.jsonl --\nb\n-- want.lob_enabled=true.jsonl --\na\n", out)
}

func TestLOBScenarioParse(t *testing.T) {
	_, err := parseLOBScenario([]byte("-- setup.sql --\nx;\n"))
	require.ErrorContains(t, err, "missing txn.sql")

	_, err = parseLOBScenario([]byte("-- txn.sql --\nCOMMIT;\n-- bogus.txt --\n"))
	require.ErrorContains(t, err, `unknown section "bogus.txt"`)

	_, err = parseLOBScenario([]byte("-- txn.sql --\nCOMMIT;\n-- want.foo=1.jsonl --\n"))
	require.ErrorContains(t, err, "bad want section name")

	sc, err := parseLOBScenario([]byte("-- config.yaml --\nlob_enabled: [true, false]\n-- txn.sql --\nCOMMIT;\n-- want.jsonl --\n"))
	require.NoError(t, err)
	assert.Len(t, sc.variants, 2)
}
