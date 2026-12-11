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

func TestLOBScenarioSplitSQL(t *testing.T) {
	tests := []struct {
		name        string
		src         string
		want        []string
		errContains string
	}{
		{
			name: "plain statements",
			src:  "INSERT INTO t VALUES (1);\nUPDATE t SET a = 1;\nCOMMIT;\n",
			want: []string{"INSERT INTO t VALUES (1)", "UPDATE t SET a = 1", "COMMIT"},
		},
		{
			name: "multi line statement and two on one line",
			src:  "INSERT INTO t\n  VALUES (1);  DELETE FROM t;",
			want: []string{"INSERT INTO t\n  VALUES (1)", "DELETE FROM t"},
		},
		{
			name: "semicolon in string literal",
			src:  "INSERT INTO t VALUES ('a;b', 'it''s; fine');",
			want: []string{"INSERT INTO t VALUES ('a;b', 'it''s; fine')"},
		},
		{
			name: "comments",
			src:  "-- leading\nINSERT INTO t VALUES (1); -- trailing; comment\n-- only\n",
			want: []string{"INSERT INTO t VALUES (1)"},
		},
		{
			name: "double dash inside string",
			src:  "INSERT INTO t VALUES ('--x');",
			want: []string{"INSERT INTO t VALUES ('--x')"},
		},
		{
			name: "plsql block keeps inner semicolons",
			src:  "BEGIN\n  DBMS_LOB.TRIM(l, 1);\n  NULL;\nEND;\n/\nCOMMIT;",
			want: []string{"BEGIN\n  DBMS_LOB.TRIM(l, 1);\n  NULL;\nEND;", "COMMIT"},
		},
		{
			name: "declare block, lowercase, slash with spaces",
			src:  "declare\n  x number;\nbegin\n  x := 1;\nend;\n  /  \nINSERT INTO t VALUES (2);",
			want: []string{"declare\n  x number;\nbegin\n  x := 1;\nend;", "INSERT INTO t VALUES (2)"},
		},
		{
			name: "create procedure",
			src:  "CREATE OR REPLACE PROCEDURE p AS\nBEGIN\n  NULL;\nEND;\n/",
			want: []string{"CREATE OR REPLACE PROCEDURE p AS\nBEGIN\n  NULL;\nEND;"},
		},
		{
			name: "empty",
			src:  "\n  -- nothing\n",
			want: nil,
		},
		{
			name:        "missing terminator",
			src:         "INSERT INTO t VALUES (1)",
			errContains: "not terminated by ;",
		},
		{
			name:        "plsql without slash",
			src:         "BEGIN\n  NULL;\nEND;\n",
			errContains: "PL/SQL block not terminated",
		},
		{
			name:        "unterminated string",
			src:         "INSERT INTO t VALUES ('abc);",
			errContains: "unterminated string literal",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := splitSQL(test.src)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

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
	v := lobVariant{vals: map[string]string{dimStorage: "basicfile_in_row"}}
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
	on := lobVariant{dims: []string{dimLOBEnabled}, vals: map[string]string{dimLOBEnabled: "true"}}
	off := lobVariant{dims: []string{dimLOBEnabled}, vals: map[string]string{dimLOBEnabled: "false"}}

	got, ok := selectWant(sc, on)
	require.True(t, ok)
	assert.Equal(t, "old\n", got)
	got, ok = selectWant(sc, off)
	require.True(t, ok)
	assert.Equal(t, "old false\n", got)

	variants := []lobVariant{on, off}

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

func TestLOBScenarioBinds(t *testing.T) {
	tests := []struct {
		name        string
		stmts       []string
		wantSQL     []string
		wantArgs    [][]any
		errContains string
	}{
		{
			name:     "no binds",
			stmts:    []string{"COMMIT", "UPDATE t SET b = 'x' WHERE id = 1"},
			wantSQL:  []string{"COMMIT", "UPDATE t SET b = 'x' WHERE id = 1"},
			wantArgs: [][]any{nil, nil},
		},
		{
			name:     "string bind",
			stmts:    []string{"INSERT INTO t VALUES (1, ${BIND:repeat(A,5)})"},
			wantSQL:  []string{"INSERT INTO t VALUES (1, :1)"},
			wantArgs: [][]any{{"AAAAA"}},
		},
		{
			name:     "several binds restart numbering per statement",
			stmts:    []string{"UPDATE t SET a = ${BIND:repeat(ab,2)}, b = ${BIND:bytes(0f,3)} WHERE id = 1", "UPDATE t SET b = ${BIND:hex(0A0b)}"},
			wantSQL:  []string{"UPDATE t SET a = :1, b = :2 WHERE id = 1", "UPDATE t SET b = :1"},
			wantArgs: [][]any{{"abab", []byte{15, 15, 15}}, {[]byte{10, 11}}},
		},
		{
			name:        "unknown function",
			stmts:       []string{"SELECT ${BIND:nope(1)}"},
			errContains: "unknown bind function",
		},
		{
			name:        "bad count",
			stmts:       []string{"SELECT ${BIND:repeat(A,x)}"},
			errContains: "bad count",
		},
		{
			name:        "bad byte",
			stmts:       []string{"SELECT ${BIND:bytes(zz,1)}"},
			errContains: "two hex digits",
		},
		{
			name:        "too large",
			stmts:       []string{"SELECT ${BIND:repeat(A,999999999)}"},
			errContains: "bad count",
		},
		{
			name:        "malformed",
			stmts:       []string{"SELECT ${BIND:repeat(A,5}"},
			errContains: "malformed",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := lobBinds(test.stmts)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, len(test.wantSQL))
			for i, g := range got {
				assert.Equal(t, test.wantSQL[i], g.sql)
				assert.Equal(t, test.wantArgs[i], g.args)
			}
		})
	}
}

func TestLOBScenarioBindsAfterSplit(t *testing.T) {
	stmts, err := splitSQL("INSERT INTO t VALUES (${BIND:repeat(A,3)});\nCOMMIT;\n")
	require.NoError(t, err)
	got, err := lobBinds(stmts)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "INSERT INTO t VALUES (:1)", got[0].sql)
	assert.Equal(t, []any{"AAA"}, got[0].args)
	assert.Equal(t, "COMMIT", got[1].sql)
}
