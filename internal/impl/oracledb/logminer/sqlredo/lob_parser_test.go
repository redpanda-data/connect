// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"encoding/json"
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
			sql:        " buf_c := 'it''s!';\n  dbms_lob.write(loc_c, 6, 1, buf_c);",
			isBinary:   false,
			wantData:   []byte("it's!"),
			wantOffset: 1,
			wantLength: 6,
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

func TestParserParseSelectLobLocatorUsesParserConverter(t *testing.T) {
	got, err := NewParser().ParseSelectLobLocator(lobLocatorDeclare + `select "BODY" into loc_c from "DDLT"."LOBT" where "ID" = '1' and "T" = TO_TIMESTAMP('2026-12-14 17:03:29.734480000') for update;`)
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 12, 14, 17, 3, 29, 734480000, time.UTC), got.PKValues["T"])
}
