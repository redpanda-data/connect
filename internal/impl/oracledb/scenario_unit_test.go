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

func TestScenarioSplitSQL(t *testing.T) {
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

func TestScenarioBinds(t *testing.T) {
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
			got, err := expandBinds(test.stmts)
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

func TestScenarioBindsAfterSplit(t *testing.T) {
	stmts, err := splitSQL("INSERT INTO t VALUES (${BIND:repeat(A,3)});\nCOMMIT;\n")
	require.NoError(t, err)
	got, err := expandBinds(stmts)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "INSERT INTO t VALUES (:1)", got[0].sql)
	assert.Equal(t, []any{"AAA"}, got[0].args)
	assert.Equal(t, "COMMIT", got[1].sql)
}

func TestScenarioParseMatrix(t *testing.T) {
	tests := []struct {
		name        string
		conf        string
		wantNames   []string
		wantVals    map[string]string // of the first variant
		errContains string
	}{
		{name: "empty", conf: "", wantNames: []string{"default"}, wantVals: map[string]string{dimUnboundedNumber: "precise", dimLOBEnabled: "true"}},
		{name: "scalar", conf: "unbounded_number_handling: float64", wantNames: []string{"unbounded_number_handling=float64"}},
		{
			name: "product follows the order of the specs, not of the file",
			conf: "lob_enabled: [true, false]\nunbounded_number_handling: [precise, float64]",
			wantNames: []string{
				"unbounded_number_handling=precise,lob_enabled=true",
				"unbounded_number_handling=precise,lob_enabled=false",
				"unbounded_number_handling=float64,lob_enabled=true",
				"unbounded_number_handling=float64,lob_enabled=false",
			},
		},
		{name: "unknown key", conf: "foo: 1", errContains: `unknown key "foo"`},
		{name: "key of the other suite", conf: "storage: securefile_in_row", errContains: `unknown key "storage"`},
		{name: "bad enum", conf: "unbounded_number_handling: double", errContains: "double is not one of precise, float64"},
		{name: "bad bool", conf: "lob_enabled: maybe", errContains: "lob_enabled: maybe is not a bool"},
		{name: "empty list", conf: "lob_enabled: []", errContains: "lob_enabled: empty list"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseMatrix([]byte(test.conf), schemaDims)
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
			for k, v := range test.wantVals {
				assert.Equal(t, v, got[0].vals[k])
			}
		})
	}
}

func TestScenarioMinimalDims(t *testing.T) {
	variants, err := parseMatrix([]byte("unbounded_number_handling: [precise, float64]\nlob_enabled: [true, false]"), schemaDims)
	require.NoError(t, err)
	out := func(f func(v scenarioVariant) string) map[string]string {
		m := map[string]string{}
		for _, v := range variants {
			m[v.name()] = f(v)
		}
		return m
	}

	chosen, groups := minimalDims(variants, out(func(scenarioVariant) string { return "same" }))
	assert.Empty(t, chosen)
	assert.Equal(t, map[string]string{"": "same"}, groups)

	chosen, groups = minimalDims(variants, out(func(v scenarioVariant) string { return v.vals[dimLOBEnabled] }))
	assert.Equal(t, []string{dimLOBEnabled}, chosen)
	assert.Equal(t, map[string]string{"lob_enabled=true": "true", "lob_enabled=false": "false"}, groups)

	chosen, groups = minimalDims(variants, out(func(v scenarioVariant) string { return v.name() }))
	assert.Equal(t, []string{dimUnboundedNumber, dimLOBEnabled}, chosen)
	assert.Len(t, groups, 4)
}

func TestScenarioAbbreviateLong(t *testing.T) {
	data := map[string]any{"short": strings.Repeat("y", inlineMax), "long": strings.Repeat("x", inlineMax+1), "n": nil}
	abbreviateLong(data)
	assert.Equal(t, strings.Repeat("y", inlineMax), data["short"])
	assert.Equal(t, map[string]any{"len": 65, "sha256": "9537c5fdf120482f7d58d25e9ed583f52c02b4e304ea814db1633ad565aed7e9"}, data["long"])
	assert.Nil(t, data["n"])
}

func TestScenarioTableName(t *testing.T) {
	assert.Equal(t, "SS3_1_01_NUMBERS", scenarioTableName("SS", 3, "01_numbers", 1))
	got := scenarioTableName("SS", 12, "07_a_very_long_scenario_file_name", 10)
	assert.LessOrEqual(t, len(got), 25)
	assert.True(t, strings.HasPrefix(got, "SS12_10_07_A_VERY"), got)
}

func TestScenarioSelectSectionAndMinimalRewrite(t *testing.T) {
	// Selection is generic: only the sections that sel accepts count.
	ar := txtar.Parse([]byte("-- x.jsonl --\nplain\n-- x.lob_enabled=false.jsonl --\nfalse\n-- other --\nignored\n"))
	sel := func(name string) ([][2]string, bool) {
		if name == "x.jsonl" {
			return nil, true
		}
		if spec, ok := strings.CutPrefix(name, "x."); ok {
			pairs, err := parseSelector(strings.TrimSuffix(spec, ".jsonl"), []string{dimLOBEnabled})
			return pairs, err == nil
		}
		return nil, false
	}
	on := scenarioVariant{vals: map[string]string{dimLOBEnabled: "true"}}
	off := scenarioVariant{vals: map[string]string{dimLOBEnabled: "false"}}
	got, ok := selectSection(ar, on, sel)
	require.True(t, ok)
	assert.Equal(t, "plain\n", got)
	got, ok = selectSection(ar, off, sel)
	require.True(t, ok)
	assert.Equal(t, "false\n", got)

	_, err := parseSelector("lob_enabled=true,nope=1", []string{dimLOBEnabled})
	require.ErrorContains(t, err, "bad selector")
}
