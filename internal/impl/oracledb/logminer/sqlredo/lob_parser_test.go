// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseSelectLobLocator(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		wantErr    bool
		wantSchema string
		wantTable  string
		wantColumn string
		wantPKs    map[string]any
	}{
		{
			name:       "CLOB column (loc_c)",
			sql:        "DECLARE \n loc_c CLOB; \n buf_c VARCHAR2(6216); \n loc_b BLOB; \n buf_b RAW(6216); \n loc_nc NCLOB; \n buf_nc NVARCHAR2(6216); \nBEGIN\n select \"CONTENT\" into loc_c from \"MYSCHEMA\".\"MYTABLE\" where \"ID\" = '42' and ROWID = 'AAAXxxx' for update;\nEND;",
			wantSchema: "MYSCHEMA",
			wantTable:  "MYTABLE",
			wantColumn: "CONTENT",
			wantPKs:    map[string]any{"ID": "42"},
		},
		{
			name:       "NCLOB column (loc_nc)",
			sql:        "DECLARE \n loc_c CLOB; \n buf_c VARCHAR2(6216); \n loc_b BLOB; \n buf_b RAW(6216); \n loc_nc NCLOB; \n buf_nc NVARCHAR2(6216); \nBEGIN\n select \"DESCRIPTION\" into loc_nc from \"TESTDB\".\"PRODUCTS\" where \"ID\" = '1' and ROWID = 'AAAXxxx' for update;\nEND;",
			wantSchema: "TESTDB",
			wantTable:  "PRODUCTS",
			wantColumn: "DESCRIPTION",
			wantPKs:    map[string]any{"ID": "1"},
		},
		{
			name:       "single variable declaration (lob_1)",
			sql:        `DECLARE lob_1 CLOB; lob_1_f BOOLEAN; BEGIN select "CONTENT" into lob_1 from "MYSCHEMA"."MYTABLE" where "ID" = '42' and ROWID = 'AAAXxxx' for update; lob_1_f := dbms_lob.isopen(lob_1) = 0; if lob_1_f then dbms_lob.open(lob_1, dbms_lob.lob_readwrite); end if; END;`,
			wantSchema: "MYSCHEMA",
			wantTable:  "MYTABLE",
			wantColumn: "CONTENT",
			wantPKs:    map[string]any{"ID": "42"},
		},
		{
			name:       "multi-column PK",
			sql:        `DECLARE lob_1 CLOB; lob_1_f BOOLEAN; BEGIN select "DATA" into lob_1 from "S"."T" where "PK1" = 'A' and "PK2" = '99' and ROWID = 'xxx' for update; END;`,
			wantSchema: "S",
			wantTable:  "T",
			wantColumn: "DATA",
			wantPKs:    map[string]any{"PK1": "A", "PK2": "99"},
		},
		{
			name:       "escaped single quote in PK value",
			sql:        `DECLARE lob_1 CLOB; lob_1_f BOOLEAN; BEGIN select "NOTE" into lob_1 from "S"."T" where "KEY" = 'it''s' and ROWID = 'xxx' for update; END;`,
			wantSchema: "S",
			wantTable:  "T",
			wantColumn: "NOTE",
			wantPKs:    map[string]any{"KEY": "it's"},
		},
		{
			name:    "empty SQL",
			sql:     "",
			wantErr: true,
		},
		{
			name:    "missing select into",
			sql:     `DECLARE lob_1 CLOB; lob_1_f BOOLEAN; BEGIN no select here from "S"."T" where "ID" = '1' and ROWID = 'x' for update; END;`,
			wantErr: true,
		},
		{
			name:    "missing from clause",
			sql:     `DECLARE lob_1 CLOB; lob_1_f BOOLEAN; BEGIN select "COL" into lob_1 no table here where "ID" = '1' and ROWID = 'x' for update; END;`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseSelectLobLocator(tc.sql, nil)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantSchema, got.Schema)
			assert.Equal(t, tc.wantTable, got.Table)
			assert.Equal(t, tc.wantColumn, got.Column)
			assert.Equal(t, tc.wantPKs, got.PKValues)
		})
	}
}

func TestParseLobWrite(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		isBinary   bool
		wantErr    bool
		wantData   []byte
		wantOffset int64
		wantLength int64
	}{
		{
			name:       "CLOB buffer assignment",
			sql:        " buf_c := 'Hello World';\n  dbms_lob.write(loc_c, 11, 1, buf_c);",
			isBinary:   false,
			wantData:   []byte("Hello World"),
			wantOffset: 1,
			wantLength: 11,
		},
		{
			name:       "BLOB HEXTORAW buffer assignment",
			sql:        " buf_b := HEXTORAW('48656C6C6F');\n  dbms_lob.write(loc_b, 5, 1, buf_b);",
			isBinary:   true,
			wantData:   []byte("Hello"),
			wantOffset: 1,
			wantLength: 5,
		},
		{
			name:       "non-1 offset",
			sql:        " buf_c := 'ing';\n  dbms_lob.write(loc_c, 3, 6, buf_c);",
			isBinary:   false,
			wantData:   []byte("ing"),
			wantOffset: 6,
			wantLength: 3,
		},
		{
			name:       "escaped quote in CLOB",
			sql:        " buf_c := 'it''s!';\n  dbms_lob.write(loc_c, 5, 1, buf_c);",
			isBinary:   false,
			wantData:   []byte("it's!"),
			wantOffset: 1,
			wantLength: 5,
		},
		{
			name:     "invalid SQL",
			sql:      "not a lob write",
			isBinary: false,
			wantErr:  true,
		},
		{
			name:     "BLOB data without HEXTORAW",
			sql:      " buf_b := 'hello';\n  dbms_lob.write(loc_b, 5, 1, buf_b);",
			isBinary: true,
			wantErr:  true,
		},
		{
			// Oracle sometimes emits HEXTORAW() for CLOB/NCLOB data (e.g. zero-padded segments).
			name:       "CLOB HEXTORAW fallback",
			sql:        " buf_c := HEXTORAW('48656C6C6F');\n  dbms_lob.write(loc_c, 5, 1, buf_c);",
			isBinary:   false,
			wantData:   []byte("Hello"),
			wantOffset: 1,
			wantLength: 5,
		},
		{
			// Zero-padded CLOB segment — the case that triggered the original warning.
			name:       "CLOB HEXTORAW fallback with zero bytes",
			sql:        " buf_b := HEXTORAW('000000000000');\n  dbms_lob.write(loc_c, 6, 1, buf_b);",
			isBinary:   false,
			wantData:   []byte{0, 0, 0, 0, 0, 0},
			wantOffset: 1,
			wantLength: 6,
		},
		{
			name:       "uppercase DBMS_LOB.WRITE and mixed-case hextoraw",
			sql:        " buf_b := hextoraw('48656c6C6F');\n  DBMS_LOB.WRITE(loc_b, 5, 1, buf_b);",
			isBinary:   true,
			wantData:   []byte("Hello"),
			wantOffset: 1,
			wantLength: 5,
		},
		{
			name:       "extra whitespace",
			sql:        "\n\t buf_c  :=   'abc' ;\n  dbms_lob.write  (  loc_c ,  3  ,\t7 ,  buf_c );",
			wantData:   []byte("abc"),
			wantOffset: 7,
			wantLength: 3,
		},
		{
			name:       "escaped quotes at start and end",
			sql:        " buf_c := '''a''';\n  dbms_lob.write(loc_c, 3, 1, buf_c);",
			wantData:   []byte("'a'"),
			wantOffset: 1,
			wantLength: 3,
		},
		{
			name:       "only escaped quote",
			sql:        " buf_c := '''';\n  dbms_lob.write(loc_c, 1, 1, buf_c);",
			wantData:   []byte("'"),
			wantOffset: 1,
			wantLength: 1,
		},
		{
			name:       "data containing assignment and write call text",
			sql:        " buf_c := 'x := ''y''; dbms_lob.write(loc_c, 99, 99, buf_c); z';\n  dbms_lob.write(loc_c, 54, 3, buf_c);",
			wantData:   []byte("x := 'y'; dbms_lob.write(loc_c, 99, 99, buf_c); z"),
			wantOffset: 3,
			wantLength: 54,
		},
		{
			name:       "empty literal",
			sql:        " buf_c := '';\n  dbms_lob.write(loc_c, 0, 1, buf_c);",
			wantData:   []byte{},
			wantOffset: 1,
			wantLength: 0,
		},
		{
			name:       "empty HEXTORAW",
			sql:        " buf_b := HEXTORAW('');\n  dbms_lob.write(loc_b, 0, 1, buf_b);",
			isBinary:   true,
			wantData:   []byte{},
			wantOffset: 1,
			wantLength: 0,
		},
		{
			name:       "11g unescaped lone quote",
			sql:        " buf_c := 'it's fine';\n  dbms_lob.write(loc_c, 9, 1, buf_c);",
			wantData:   []byte("it's fine"),
			wantOffset: 1,
			wantLength: 9,
		},
		{
			name:       "11g quote at start and end",
			sql:        " buf_c := ''a'';\n  dbms_lob.write(loc_c, 3, 1, buf_c);",
			wantData:   []byte("'a'"),
			wantOffset: 1,
			wantLength: 3,
		},
		{
			name:       "11g data containing quote semicolon and text",
			sql:        " buf_c := 'a'; b := 'c';\n  dbms_lob.write(loc_c, 11, 1, buf_c);",
			wantData:   []byte("a'; b := 'c"),
			wantOffset: 1,
			wantLength: 11,
		},
		{
			name:       "11g fake write call inside data",
			sql:        " buf_c := 'x';\n  dbms_lob.write(loc_c, 9, 9, buf_c); y';\n  dbms_lob.write(loc_c, 40, 1, buf_c);",
			wantData:   []byte("x';\n  dbms_lob.write(loc_c, 9, 9, buf_c); y"),
			wantOffset: 1,
			wantLength: 40,
		},
		{
			name:       "11g data with legitimate adjacent quotes is not unescaped",
			sql:        " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 14, 1, buf_c);",
			wantData:   []byte("say ''hi'' now"),
			wantOffset: 1,
			wantLength: 14,
		},
		{
			name:       "21c escaped data with declared length of unescaped text",
			sql:        " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 12, 1, buf_c);",
			wantData:   []byte("say 'hi' now"),
			wantOffset: 1,
			wantLength: 12,
		},
		{
			name:       "length matches neither style falls back to unescaped",
			sql:        " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 99, 1, buf_c);",
			wantData:   []byte("say 'hi' now"),
			wantOffset: 1,
			wantLength: 99,
		},
		{
			name:       "NCLOB multibyte 21c escaped",
			sql:        " buf_c := 'héllo ''wörld'' 日本';\n  dbms_lob.write(loc_c, 15, 1, buf_c);",
			wantData:   []byte("héllo 'wörld' 日本"),
			wantOffset: 1,
			wantLength: 15,
		},
		{
			name:       "NCLOB multibyte 11g unescaped quotes",
			sql:        " buf_c := 'é'日'本'';\n  dbms_lob.write(loc_c, 6, 1, buf_c);",
			wantData:   []byte("é'日'本'"),
			wantOffset: 1,
			wantLength: 6,
		},
		{
			name:       "non-BMP char counted as one character, 11g adjacent quotes",
			sql:        " buf_c := '😀''x';\n  dbms_lob.write(loc_c, 4, 1, buf_c);",
			wantData:   []byte("😀''x"),
			wantOffset: 1,
			wantLength: 4,
		},
		{
			name:       "non-BMP char counted as one character, 21c escaped",
			sql:        " buf_c := '😀''x';\n  dbms_lob.write(loc_c, 3, 1, buf_c);",
			wantData:   []byte("😀'x"),
			wantOffset: 1,
			wantLength: 3,
		},
		{
			// Captured from Oracle XE 11.2.0.2: the unescaped form has the declared
			// length in UTF-16 units, which must not be mistaken for a match.
			name:       "11g NCLOB with emoji and adjacent quotes is not unescaped",
			sql:        " buf_nc := '😀a''b'c';\n  dbms_lob.write(loc_nc, 7, 1, buf_nc);\nEND;",
			wantData:   []byte("😀a''b'c"),
			wantOffset: 1,
			wantLength: 7,
		},
		{
			name:       "11g NCLOB with one emoji per adjacent quote pair is not unescaped",
			sql:        " buf_nc := '" + strings.Repeat("😀''q", 3) + "';\n  dbms_lob.write(loc_nc, 12, 820, buf_nc);\nEND;",
			wantData:   []byte(strings.Repeat("😀''q", 3)),
			wantOffset: 820,
			wantLength: 12,
		},
		{name: "malformed: missing write call", sql: " buf_c := 'abc';", wantErr: true},
		{name: "malformed: missing assignment", sql: " dbms_lob.write(loc_c, 3, 1, buf_c);", wantErr: true},
		{name: "malformed: unterminated literal", sql: " buf_c := 'abc;\n dbms_lob.write(loc_c, 3, 1, buf_c);", wantErr: true},
		{name: "malformed: unterminated HEXTORAW", sql: " buf_b := HEXTORAW('4865;\n dbms_lob.write(loc_b, 2, 1, buf_b);", isBinary: true, wantErr: true},
		{name: "malformed: odd-length hex", sql: " buf_b := HEXTORAW('486');\n dbms_lob.write(loc_b, 2, 1, buf_b);", isBinary: true, wantErr: true},
		{name: "malformed: non-hex chars", sql: " buf_b := HEXTORAW('zz');\n dbms_lob.write(loc_b, 1, 1, buf_b);", isBinary: true, wantErr: true},
		{name: "malformed: non-numeric length", sql: " buf_c := 'a';\n dbms_lob.write(loc_c, x, 1, buf_c);", wantErr: true},
		{name: "malformed: missing offset", sql: " buf_c := 'a';\n dbms_lob.write(loc_c, 1);", wantErr: true},
		{name: "malformed: overflowing length", sql: " buf_c := 'a';\n dbms_lob.write(loc_c, 99999999999999999999, 1, buf_c);", wantErr: true},
		{
			name:     "CLOB with no string literal and no HEXTORAW",
			sql:      " buf_c := SOMEFUNCTION('x');\n  dbms_lob.write(loc_c, 1, 1, buf_c);",
			isBinary: false,
			wantErr:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseLobWrite(tc.sql, tc.isBinary)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantData, got.Data)
			assert.Equal(t, tc.wantOffset, got.Offset)
			assert.Equal(t, tc.wantLength, got.Length)
		})
	}
}

func TestParseSelectLobLocatorWhereValues(t *testing.T) {
	conv := NewOracleValueConverter(time.UTC)
	const head = "DECLARE\n loc_c CLOB;\nBEGIN\n select \"BODY\" into loc_c from \"DDLT\".\"LOBT\" where "

	got, err := ParseSelectLobLocator(head+`"ID" = '104' and "EV_TIME" = TO_TIMESTAMP('2026-12-14 17:03:29.734480') and "NAME" = 'a rowid note' and "ROWID_REF" = 7 and "X" IS NULL and ROWID = 'AAA' for update;`, &conv)
	require.NoError(t, err)
	require.NoError(t, got.WhereErr)
	assert.Equal(t, map[string]any{
		"ID":        "104",
		"EV_TIME":   time.Date(2026, 12, 14, 17, 3, 29, 734480000, time.UTC),
		"NAME":      "a rowid note",
		"ROWID_REF": int64(7),
	}, got.PKValues)

	got, err = ParseSelectLobLocator(head+`"ID" = '1' and "BAD" ~ '2' for update;`, &conv)
	require.NoError(t, err)
	require.Error(t, got.WhereErr)
	assert.Equal(t, map[string]any{"ID": "1"}, got.PKValues)
}

const lobLocatorDeclare = "DECLARE\n loc_c CLOB;\n buf_c VARCHAR2(6210);\n loc_b BLOB;\n buf_b RAW(6210);\n loc_nc NCLOB;\n buf_nc NVARCHAR2(6210);\nBEGIN\n "

func TestParseSelectLobLocatorWhere(t *testing.T) {
	conv := NewOracleValueConverter(time.UTC)
	ts := time.Date(2026, 12, 14, 17, 3, 29, 734480000, time.UTC)

	tests := []struct {
		name    string
		where   string // text after `where `, up to and excluding the trailing `for update;`
		want    map[string]any
		wantIns string // value list expression for the "C" column used to cross-check against INSERT; empty to skip
		wantCol string
	}{
		{
			name:    "sqlplus default NLS timestamp",
			where:   `"ID" = '104' and "EV_TIME" = TO_TIMESTAMP('14-DEC-26 05.03.29.734480 PM') and "NAME" = 'big104'`,
			want:    map[string]any{"ID": "104", "EV_TIME": ts, "NAME": "big104"},
			wantIns: `TO_TIMESTAMP('14-DEC-26 05.03.29.734480 PM')`,
			wantCol: "EV_TIME",
		},
		{
			name:    "connector NLS timestamp",
			where:   `"ID" = '104' and "EV_TIME" = TO_TIMESTAMP('2026-12-14 17:03:29.734480000') and "NAME" = 'big104'`,
			want:    map[string]any{"ID": "104", "EV_TIME": ts, "NAME": "big104"},
			wantIns: `TO_TIMESTAMP('2026-12-14 17:03:29.734480000')`,
			wantCol: "EV_TIME",
		},
		{
			name:    "to_date",
			where:   `"ID" = '1' and "D" = TO_DATE('2026-12-14 17:03:29', 'YYYY-MM-DD HH24:MI:SS')`,
			want:    map[string]any{"ID": "1", "D": time.Date(2026, 12, 14, 17, 3, 29, 0, time.UTC)},
			wantIns: `TO_DATE('2026-12-14 17:03:29', 'YYYY-MM-DD HH24:MI:SS')`,
			wantCol: "D",
		},
		{
			// The converter does not parse DD-MON-RR. It leaves the literal as a
			// string in INSERT and locator alike, so they still compare equal.
			name:    "sqlplus default NLS date stays raw",
			where:   `"ID" = '1' and "D" = TO_DATE('14-DEC-26', 'DD-MON-RR')`,
			want:    map[string]any{"ID": "1", "D": `TO_DATE('14-DEC-26', 'DD-MON-RR')`},
			wantIns: `TO_DATE('14-DEC-26', 'DD-MON-RR')`,
			wantCol: "D",
		},
		{
			name:    "to_timestamp_tz",
			where:   `"ID" = '1' and "Z" = TO_TIMESTAMP_TZ('2026-12-14 17:03:29.500000000 +02:00')`,
			want:    map[string]any{"ID": "1", "Z": time.Date(2026, 12, 14, 17, 3, 29, 500000000, time.FixedZone("", 2*3600))},
			wantIns: `TO_TIMESTAMP_TZ('2026-12-14 17:03:29.500000000 +02:00')`,
			wantCol: "Z",
		},
		{
			name:    "hextoraw",
			where:   `"ID" = '1' and "R" = HEXTORAW('48656C6C6F')`,
			want:    map[string]any{"ID": "1", "R": []byte("Hello")},
			wantIns: `HEXTORAW('48656C6C6F')`,
			wantCol: "R",
		},
		{
			name:    "unistr",
			where:   `"ID" = '1' and "U" = UNISTR('caf\00e9')`,
			want:    map[string]any{"ID": "1", "U": "café"},
			wantIns: `UNISTR('caf\00e9')`,
			wantCol: "U",
		},
		{
			name:    "bare integer",
			where:   `"ID" = 42`,
			want:    map[string]any{"ID": int64(42)},
			wantIns: `42`,
			wantCol: "ID",
		},
		{
			name:    "bare decimal",
			where:   `"N" = 1.50`,
			want:    map[string]any{"N": json.Number("1.50")},
			wantIns: `1.50`,
			wantCol: "N",
		},
		{
			name:  "is null and is not null are skipped",
			where: `"ID" = '1' and "A" IS NULL and "B" IS NOT NULL`,
			want:  map[string]any{"ID": "1"},
		},
		{
			name:  "equals NULL is skipped",
			where: `"ID" = '1' and "A" = NULL`,
			want:  map[string]any{"ID": "1"},
		},
		{
			name:    "escaped quotes",
			where:   `"ID" = '1' and "NAME" = 'it''s ''quoted'''`,
			want:    map[string]any{"ID": "1", "NAME": "it's 'quoted'"},
			wantIns: `'it''s ''quoted'''`,
			wantCol: "NAME",
		},
		{
			name:    "string containing rowid",
			where:   `"ID" = '1' and "NAME" = 'has rowid in it' and "ZZ" = 'after'`,
			want:    map[string]any{"ID": "1", "NAME": "has rowid in it", "ZZ": "after"},
			wantIns: `'has rowid in it'`,
			wantCol: "NAME",
		},
		{
			name:    "string containing for update and semicolon",
			where:   `"ID" = '1' and "NAME" = 'a; for update; b' and "ZZ" = 'after'`,
			want:    map[string]any{"ID": "1", "NAME": "a; for update; b", "ZZ": "after"},
			wantIns: `'a; for update; b'`,
			wantCol: "NAME",
		},
		{
			name:    "string containing where and double quote",
			where:   `"ID" = '1' and "NAME" = 'x where "ID" = ''9'' y' and "ZZ" = 'after'`,
			want:    map[string]any{"ID": "1", "NAME": `x where "ID" = '9' y`, "ZZ": "after"},
			wantIns: `'x where "ID" = ''9'' y'`,
			wantCol: "NAME",
		},
		{
			name:  "column named like rowid is kept",
			where: `"ID" = '1' and "ROWID_REF" = 'abc' and "MYROWID" = '2' and ROWID = 'AAAXxxx'`,
			want:  map[string]any{"ID": "1", "ROWID_REF": "abc", "MYROWID": "2"},
		},
		{
			name:  "trailing rowid predicate is skipped",
			where: `"ID" = '1' and "NAME" = 'n' and ROWID = 'AAAXxxxAAAAAAAAAAA'`,
			want:  map[string]any{"ID": "1", "NAME": "n"},
		},
		{
			name:  "leading rowid predicate is skipped",
			where: `ROWID = 'AAAXxxx' and "ID" = '1'`,
			want:  map[string]any{"ID": "1"},
		},
		{
			name:  "quoted rowid predicate is skipped",
			where: `"ID" = '1' and "ROWID" = 'AAAXxxx'`,
			want:  map[string]any{"ID": "1"},
		},
	}

	for _, test := range tests {
		for _, kw := range []struct{ name, sel, from, where, forUpd string }{
			{"lower", "select", "from", " where ", " for update;"},
			{"upper", "SELECT", "FROM", " WHERE ", " FOR UPDATE;"},
		} {
			t.Run(test.name+"/"+kw.name, func(t *testing.T) {
				where := test.where
				if kw.name == "upper" {
					where = strings.ReplaceAll(where, " and ", " AND ")
				}
				sql := lobLocatorDeclare + kw.sel + ` "BODY" into loc_c ` + kw.from + ` "DDLT"."LOBT"` + kw.where + where + kw.forUpd + "\nEND;"
				got, err := ParseSelectLobLocator(sql, &conv)
				require.NoError(t, err)
				require.NoError(t, got.WhereErr)
				assert.Equal(t, "DDLT", got.Schema)
				assert.Equal(t, "LOBT", got.Table)
				assert.Equal(t, "BODY", got.Column)
				assert.Equal(t, test.want, got.PKValues)

				if test.wantIns == "" {
					return
				}
				// The locator value must equal the INSERT value of the same column
				// since pkMatches compares them.
				ins := `insert into "DDLT"."LOBT"("` + test.wantCol + `") values (` + test.wantIns + `);`
				newVals, _, err := ScanSQLCommand(ins, &conv)
				require.NoError(t, err)
				require.Contains(t, newVals, test.wantCol)
				assert.Equal(t, newVals[test.wantCol], got.PKValues[test.wantCol])
				assert.Equal(t, test.want[test.wantCol], newVals[test.wantCol])
				assert.True(t, pkMatches(newVals, map[string]any{test.wantCol: got.PKValues[test.wantCol]}))
			})
		}
	}
}

func TestParseSelectLobLocatorNoWhere(t *testing.T) {
	conv := NewOracleValueConverter(time.UTC)
	for _, sql := range []string{
		lobLocatorDeclare + `select "BODY" into loc_c from "DDLT"."LOBT" for update;`,
		lobLocatorDeclare + `select "BODY" into loc_c from "DDLT"."LOBT"`,
		lobLocatorDeclare + `select "BODY" into loc_c from "DDLT"."LOBT" where ROWID = 'AAAXxxx' for update;`,
	} {
		got, err := ParseSelectLobLocator(sql, &conv)
		require.NoError(t, err)
		require.NoError(t, got.WhereErr)
		assert.Equal(t, "BODY", got.Column)
		assert.Equal(t, "LOBT", got.Table)
		assert.Empty(t, got.PKValues)
	}
}

func TestParseSelectLobLocatorHardErrors(t *testing.T) {
	conv := NewOracleValueConverter(time.UTC)
	tests := []struct {
		name, sql, errContains string
	}{
		{"no column", lobLocatorDeclare + `select from "DDLT"."LOBT" where "ID" = '1' for update;`, "column name"},
		{"no into", lobLocatorDeclare + `select "BODY" from "DDLT"."LOBT" where "ID" = '1' for update;`, "column name"},
		{"no table", lobLocatorDeclare + `select "BODY" into loc_c where "ID" = '1' for update;`, "schema.table"},
		{"unqualified table", lobLocatorDeclare + `select "BODY" into loc_c from "LOBT" where "ID" = '1' for update;`, "schema.table"},
		{"empty", ``, "column name"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseSelectLobLocator(test.sql, &conv)
			require.ErrorContains(t, err, test.errContains)
			assert.Nil(t, got)
		})
	}
}

func TestParseSelectLobLocatorPartialWhere(t *testing.T) {
	conv := NewOracleValueConverter(time.UTC)
	tests := []struct {
		name  string
		where string
		want  map[string]any
		err   string
	}{
		{"unknown operator", `"ID" = '1' and "A" = '2' and "B" ~ '3' and "C" = '4'`, map[string]any{"ID": "1", "A": "2"}, "expected '='"},
		{"unterminated string", `"ID" = '1' and "A" = 'oops`, map[string]any{"ID": "1"}, "unterminated"},
		{"bad is clause", `"ID" = '1' and "A" IS 5`, map[string]any{"ID": "1"}, "NULL"},
		{"missing column", `"ID" = '1' and = '2'`, map[string]any{"ID": "1"}, "WHERE clause"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sql := lobLocatorDeclare + `select "BODY" into loc_c from "DDLT"."LOBT" where ` + test.where + ` for update;`
			got, err := ParseSelectLobLocator(sql, &conv)
			require.NoError(t, err)
			require.ErrorContains(t, got.WhereErr, test.err)
			assert.Equal(t, "BODY", got.Column)
			assert.Equal(t, "LOBT", got.Table)
			assert.Equal(t, test.want, got.PKValues)
		})
	}
}

func TestParseLobTrim(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		want    int64
		wantErr bool
	}{
		{name: "basic", sql: "\n dbms_lob.trim(loc_c, 100);", want: 100},
		{name: "mixed case and whitespace", sql: "DBMS_LOB.Trim  (  loc_c ,\t42 \n) ;", want: 42},
		{name: "zero", sql: "dbms_lob.trim(loc_b, 0);", want: 0},
		{name: "no call", sql: "nothing", wantErr: true},
		{name: "non-numeric", sql: "dbms_lob.trim(loc_b, abc);", wantErr: true},
		{name: "missing paren", sql: "dbms_lob.trim(loc_b, 5;", wantErr: true},
		{name: "empty first arg", sql: "dbms_lob.trim(, 5);", wantErr: true},
		{name: "overflow", sql: "dbms_lob.trim(loc, 99999999999999999999);", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseLobTrim(tc.sql)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestParserParseSelectLobLocatorUsesParserConverter(t *testing.T) {
	got, err := NewParser().ParseSelectLobLocator(lobLocatorDeclare + `select "BODY" into loc_c from "DDLT"."LOBT" where "ID" = '1' and "T" = TO_TIMESTAMP('2026-12-14 17:03:29.734480000') for update;`)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 12, 14, 17, 3, 29, 734480000, time.UTC), got.PKValues["T"])
}

func BenchmarkParseLobWrite(b *testing.B) {
	const (
		blobBytes = 2048
		clobChars = 4000
	)
	rng := rand.New(rand.NewSource(1))
	raw := make([]byte, blobBytes)
	_, _ = rng.Read(raw)
	blobSQL := fmt.Sprintf("\n buf_b := HEXTORAW('%s');\n  dbms_lob.write(loc_b, %d, 65057, buf_b);",
		strings.ToUpper(hex.EncodeToString(raw)), blobBytes)

	var sb strings.Builder
	for sb.Len() < clobChars {
		sb.WriteString("The quick brown fox isn''t lazy; it jumps over dogs. ")
	}
	clobSQL := fmt.Sprintf("\n buf_c := '%s';\n  dbms_lob.write(loc_c, %d, 1, buf_c);", sb.String(), sb.Len())

	b.Run("blob", func(b *testing.B) {
		b.SetBytes(int64(len(blobSQL)))
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseLobWrite(blobSQL, true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("clob", func(b *testing.B) {
		b.SetBytes(int64(len(clobSQL)))
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseLobWrite(clobSQL, false); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// A length or offset that does not fit in an int64 must say which value
// failed and why, as ParseLobTrim does.
func TestParseLobWriteParamErrors(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantMsg string
	}{
		{
			name:    "overflowing length",
			sql:     " buf_c := 'a';\n dbms_lob.write(loc_c, 99999999999999999999, 1, buf_c);",
			wantMsg: "parsing LOB write length",
		},
		{
			name:    "overflowing offset",
			sql:     " buf_c := 'a';\n dbms_lob.write(loc_c, 1, 99999999999999999999, buf_c);",
			wantMsg: "parsing LOB write offset",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseLobWrite(tc.sql, false)
			require.ErrorContains(t, err, tc.wantMsg)
			require.ErrorIs(t, err, strconv.ErrRange)
		})
	}

	t.Run("missing call keeps the generic error", func(t *testing.T) {
		_, err := ParseLobWrite(" buf_c := 'abc';", false)
		require.EqualError(t, err, "could not parse dbms_lob.write() call in LOB_WRITE SQL")
	})
}

// When a literal has doubled quotes and the declared length matches it neither
// as written nor unescaped, the choice between the two is a guess. The parser
// must report that, so the caller can log the write.
func TestParseLobWriteLengthMismatch(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		isBinary     bool
		wantData     string
		wantMismatch bool
	}{
		{
			name:         "length matches neither form",
			sql:          " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 99, 1, buf_c);",
			wantData:     "say 'hi' now",
			wantMismatch: true,
		},
		{
			name:     "length matches the unescaped form (21c+)",
			sql:      " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 12, 1, buf_c);",
			wantData: "say 'hi' now",
		},
		{
			name:     "length matches the raw form (11g)",
			sql:      " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 14, 1, buf_c);",
			wantData: "say ''hi'' now",
		},
		{
			// With no doubled quotes there is nothing to choose between.
			name:     "no doubled quotes, wrong length",
			sql:      " buf_c := 'Hello';\n  dbms_lob.write(loc_c, 99, 1, buf_c);",
			wantData: "Hello",
		},
		{
			name:     "HEXTORAW data",
			sql:      " buf_b := HEXTORAW('27273b');\n  dbms_lob.write(loc_b, 99, 1, buf_b);",
			isBinary: true,
			wantData: "'';",
		},
		{
			// The statement does not end the literal right before the write
			// call, so the literal is read up to its first lone quote.
			name:         "fallback scan, length matches neither form",
			sql:          " buf_c := 'a''b' || x;\n  dbms_lob.write(loc_c, 99, 1, buf_c);",
			wantData:     "a'b",
			wantMismatch: true,
		},
		{
			// Read up to the first lone quote, the literal can only hold
			// escaped quotes, so a length that fits it as written is no match.
			name:         "fallback scan, length matches only the raw form",
			sql:          " buf_c := 'a''b' || x;\n  dbms_lob.write(loc_c, 4, 1, buf_c);",
			wantData:     "a'b",
			wantMismatch: true,
		},
		{
			name:     "fallback scan, length matches the unescaped form",
			sql:      " buf_c := 'a''b' || x;\n  dbms_lob.write(loc_c, 3, 1, buf_c);",
			wantData: "a'b",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseLobWrite(tc.sql, tc.isBinary)
			require.NoError(t, err)
			assert.Equal(t, tc.wantData, string(got.Data))
			assert.Equal(t, tc.wantMismatch, got.LengthMismatch)
		})
	}
}
