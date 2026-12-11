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

func TestSchemaScenarioParse(t *testing.T) {
	tests := []struct {
		name        string
		src         string
		variants    int
		errContains string
	}{
		{name: "minimal", src: "-- rows.sql --\nINSERT INTO t VALUES (${ID});\n", variants: 1},
		{name: "matrix and sections", src: "# c\n-- config.yaml --\nlob_enabled: [true, false]\n-- rows.sql --\nx;\n-- changes.sql --\ny;\n-- want.schema.jsonl --\n-- want.values.snapshot.lob_enabled=true.jsonl --\n", variants: 2},
		{name: "no rows", src: "-- setup.sql --\nx;\n", errContains: "missing rows.sql"},
		{name: "unknown section", src: "-- rows.sql --\nx;\n-- txn.sql --\n", errContains: `unknown section "txn.sql"`},
		{name: "bad want", src: "-- rows.sql --\nx;\n-- want.nope.jsonl --\n", errContains: `bad want section name "want.nope.jsonl"`},
		{name: "bad selector", src: "-- rows.sql --\nx;\n-- want.schema.storage=a.jsonl --\n", errContains: "bad want section name"},
		{name: "id in setup", src: "-- setup.sql --\nINSERT ${ID};\n-- rows.sql --\nx;\n", errContains: "setup.sql must not use ${ID}"},
		{name: "bad config", src: "-- config.yaml --\nfoo: 1\n-- rows.sql --\nx;\n", errContains: `config.yaml: unknown key "foo"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sc, err := parseSchemaScenario([]byte(test.src))
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Len(t, sc.variants, test.variants)
		})
	}
}

func TestSchemaScenarioWantName(t *testing.T) {
	w, err := parseSchemaWantName("want.schema.jsonl")
	require.NoError(t, err)
	assert.Equal(t, "schema", w.stem())
	assert.Empty(t, w.pairs)

	w, err = parseSchemaWantName("want.values.insert+restart.unbounded_number_handling=float64,lob_enabled=false.jsonl")
	require.NoError(t, err)
	assert.Equal(t, kindValues, w.kind)
	assert.Equal(t, "values.insert+restart", w.stem())
	assert.Equal(t, [][2]string{{dimUnboundedNumber, "float64"}, {dimLOBEnabled, "false"}}, w.pairs)

	for _, name := range []string{
		"want.jsonl", "want.schema", "want.json.jsonl", "want.schema..jsonl",
		"want.schema.a=1.b=2.jsonl", "want.schema.lob_enabled=true.snapshot.jsonl", "want.schema.snapshot.insert.jsonl",
	} {
		_, err := parseSchemaWantName(name)
		require.Errorf(t, err, name)
	}
}

func TestSchemaScenarioPlaceholders(t *testing.T) {
	got := schemaPlaceholders("INSERT INTO ${SCHEMA}.${TABLE} VALUES (${ID}, 'k-${ID}')", "S", "T", 7)
	assert.Equal(t, "INSERT INTO S.T VALUES (7, 'k-7')", got)
}

func TestSchemaScenarioRenderSchema(t *testing.T) {
	raw := map[string]any{
		"name":        "SS0_0_T",
		"type":        "OBJECT",
		"fingerprint": "root-fp",
		"children": []any{
			map[string]any{"name": "ID", "type": "INT64", "optional": true, "fingerprint": "a"},
			map[string]any{"name": "N", "type": "OBJECT", "fingerprint": "b", "children": []any{
				map[string]any{"name": "INNER", "type": "STRING"},
			}},
		},
	}
	text, fp, err := renderSchema(raw, "ss0_0_t")
	require.NoError(t, err)
	assert.Equal(t, "root-fp", fp)
	assert.Equal(t, `{"name":"${TABLE}","type":"OBJECT"}
  {"name":"ID","optional":true,"type":"INT64"}
  {"name":"N","type":"OBJECT"}
    {"name":"INNER","type":"STRING"}
`, text)

	_, _, err = renderSchema([]any{1}, "T")
	require.ErrorContains(t, err, "not an object")
}

func TestSchemaScenarioRenderValues(t *testing.T) {
	got, err := renderValues([]byte(`{"ID":"2","A":1.50,"B":"1.50","C":null,"D":"` + strings.Repeat("x", 65) + `","E":"a<b"}`))
	require.NoError(t, err)
	assert.Equal(t, `{"A":1.50,"B":"1.50","C":null,"D":{"len":65,"sha256":"9537c5fdf120482f7d58d25e9ed583f52c02b4e304ea814db1633ad565aed7e9"},"E":"a<b"}`+"\n", got)

	_, err = renderValues([]byte(`[1]`))
	require.ErrorContains(t, err, "not a JSON object")
}

func obsFixture(name, schema, fp, values string) phaseObs {
	return phaseObs{name: name, schema: schema, fingerprint: fp, values: values}
}

func TestSchemaScenarioKindSections(t *testing.T) {
	t.Run("parity gives one section per kind", func(t *testing.T) {
		secs := kindSections([]phaseObs{
			obsFixture("snapshot", "S\n", "f", "V\n"),
			obsFixture("insert", "S\n", "f", "V\n"),
			obsFixture("update", "S\n", "f", ""),
			obsFixture("restart", "S\n", "f", "V\n"),
		})
		assert.False(t, diverges(secs))
		assert.Equal(t, "-- schema --\nS\n", sectionsText(secs[kindSchema]))
		assert.Equal(t, "-- values --\nV\n", sectionsText(secs[kindValues]))
	})

	t.Run("a value divergence splits only the values", func(t *testing.T) {
		secs := kindSections([]phaseObs{
			obsFixture("snapshot", "S\n", "f", "V1\n"),
			obsFixture("insert", "S\n", "f", "V2\n"),
			obsFixture("restart", "S\n", "f", "V2\n"),
		})
		assert.True(t, diverges(secs))
		assert.Equal(t, "schema", sectionsText(secs[kindSchema])[3:9])
		assert.Equal(t, "-- values.insert+restart --\nV2\n-- values.snapshot --\nV1\n", sectionsText(secs[kindValues]))
		assert.Equal(t, "values", divergingKinds(secs))
	})

	t.Run("a schema divergence in the update only", func(t *testing.T) {
		secs := kindSections([]phaseObs{
			obsFixture("snapshot", "S\n", "f", "V\n"),
			obsFixture("insert", "S\n", "f", "V\n"),
			obsFixture("update", "S2\n", "f", ""),
		})
		assert.Equal(t, "-- schema.snapshot+insert --\nS\n-- schema.update --\nS2\n", sectionsText(secs[kindSchema]))
	})

	t.Run("a fingerprint divergence with the same schema text", func(t *testing.T) {
		secs := kindSections([]phaseObs{
			obsFixture("snapshot", "S\n", "f1", "V\n"),
			obsFixture("insert", "S\n", "f2", "V\n"),
		})
		assert.True(t, diverges(secs))
		assert.Equal(t, "-- schema.insert --\nS\n-- schema.snapshot --\nS\n", sectionsText(secs[kindSchema]))
		assert.Equal(t, "schema", divergingKinds(secs))
	})

	t.Run("a missing phase", func(t *testing.T) {
		secs := kindSections([]phaseObs{
			obsFixture("snapshot", "S\n", "f", "V\n"),
			missingPhase("insert"),
			missingPhase("restart"),
		})
		assert.Equal(t, "-- schema.insert+restart --\n"+noEvent+"-- schema.snapshot --\nS\n", sectionsText(secs[kindSchema]))
	})
}

func TestSchemaScenarioWantTextAndRewrite(t *testing.T) {
	variants, err := parseMatrix([]byte("unbounded_number_handling: [precise, float64]"), schemaDims)
	require.NoError(t, err)
	precise, float64Mode := variants[0], variants[1]

	src := "# header\n-- rows.sql --\nx;\n" +
		"-- want.schema.jsonl --\nold\n" +
		"-- want.values.unbounded_number_handling=float64.jsonl --\nold values\n"
	ar := txtar.Parse([]byte(src))

	got, ok := wantText(ar, kindSchema, precise)
	require.True(t, ok)
	assert.Equal(t, "-- schema --\nold\n", got)
	_, ok = wantText(ar, kindValues, precise)
	assert.False(t, ok, "values are only wanted for float64")
	got, ok = wantText(ar, kindValues, float64Mode)
	require.True(t, ok)
	assert.Equal(t, "-- values --\nold values\n", got)

	outputs := map[string]map[string]string{
		kindSchema: {precise.name(): "-- schema --\nS\n", float64Mode.name(): "-- schema --\nS\n"},
		kindValues: {
			precise.name():     "-- values.insert --\nB\n-- values.snapshot --\nA\n",
			float64Mode.name(): "-- values --\nC\n",
		},
	}
	out := string(withSchemaWantSections(ar, variants, outputs))
	assert.Equal(t, "# header\n-- rows.sql --\nx;\n"+
		"-- want.schema.jsonl --\nS\n"+
		"-- want.values.unbounded_number_handling=float64.jsonl --\nC\n"+
		"-- want.values.insert.unbounded_number_handling=precise.jsonl --\nB\n"+
		"-- want.values.snapshot.unbounded_number_handling=precise.jsonl --\nA\n", out)
}

func TestSchemaScenarioDivergenceReport(t *testing.T) {
	assert.Empty(t, divergenceReport([]phaseObs{
		obsFixture("snapshot", `{"name":"A","type":"INT64"}`+"\n", "f", `{"A":1}`+"\n"),
		obsFixture("insert", `{"name":"A","type":"INT64"}`+"\n", "f", `{"A":1}`+"\n"),
	}))

	got := divergenceReport([]phaseObs{
		obsFixture("snapshot", `{"name":"A","type":"INT64"}`+"\n"+`{"name":"B","type":"STRING"}`+"\n", "f1", `{"A":1,"B":"x"}`+"\n"),
		obsFixture("insert", `{"name":"A","type":"STRING"}`+"\n"+`{"name":"C","type":"STRING"}`+"\n", "f2", `{"A":"1","B":"x"}`+"\n"),
		missingPhase("restart"),
	})
	assert.Equal(t, []string{
		`schema snapshot -> insert: column A: {"name":"A","type":"INT64"}  vs  {"name":"A","type":"STRING"}`,
		`schema snapshot -> insert: column B only in first: {"name":"B","type":"STRING"}`,
		`schema snapshot -> insert: column C only in second: {"name":"C","type":"STRING"}`,
		`fingerprint snapshot=f1 -> insert=f2`,
		`value snapshot -> insert: column A: 1  vs  "1"`,
		`no event published in phase restart`,
	}, got)
}
