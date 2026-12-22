// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// FuzzScanSQLCommand asserts that no SQL_REDO input — however malformed — can
// panic the parser or value converter. The parser only ever returns errors; a
// panic would crash the whole CDC connector.
func FuzzScanSQLCommand(f *testing.F) {
	seeds := []string{
		`insert into "S"."T"("C1","C2") values ('a','b')`,
		`update "S"."T" set "C1" = '1' where "C2" = 'old'`,
		`delete from "S"."T" where "C1" = '1' and ROWID = 'AAAF'`,
		`insert into "S"."T"("C") values (UNISTR('caf\00e9') || UNISTR('\d83d\de00'))`,
		`insert into "S"."T"("C") values (HEXTORAW('123'))`,
		`insert into "S"."T"("C") values (TO_DATE('2020-01-15','YYYY-MM-DD'))`,
		`update "S"."T" a set a."C" = NULL where a."K" IS NOT NULL`,
		`delete from "S"."T" where ROWID = ''`,
		``,
		`garbage`,
	}
	for _, s := range seeds {
		f.Add(s)
	}

	conv := NewOracleValueConverter(time.UTC)
	f.Fuzz(func(_ *testing.T, sql string) {
		// Must never panic, regardless of return value.
		if stmt, err := ParseSQLCommand(sql); err == nil {
			_, _, _ = ExtractValuesFromAST(stmt, &conv)
		}
		_ = conv.ConvertValue(sql)
	})
}

// FuzzParseSelectLobLocator asserts that no SELECT_LOB_LOCATOR input can
// panic or hang the parser.
func FuzzParseSelectLobLocator(f *testing.F) {
	for _, s := range []string{
		`BEGIN select "C" into loc_c from "S"."T" where "ID" = '1' and "T" = TO_TIMESTAMP('2026-01-02 03:04:05') and ROWID = 'x' for update;`,
		`select "C" into l from "S"."T" where "A" IS NULL and "B" = 5 for update;`,
		`select "C" into l from "S"."T"`,
		`select "C" into`,
		``,
	} {
		f.Add(s)
	}
	conv := NewOracleValueConverter(time.UTC)
	f.Fuzz(func(_ *testing.T, sql string) {
		_, _ = ParseSelectLobLocator(sql, &conv)
	})
}

// lobWriteSeeds are LOB_WRITE redo shapes, covering both quote styles.
var lobWriteSeeds = []struct {
	sql      string
	isBinary bool
}{
	{" buf_c := 'Hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", false},
	{" buf_c := 'it''s ''x'' ok;';\n  dbms_lob.write(loc_c, 12, 1, buf_c);\nEND;", false},
	{" buf_c := 'it's 'x' ok;';\n  dbms_lob.write(loc_c, 12, 1, buf_c);\nEND;", false},
	{" buf_nc := '😀a''b'c';\n  dbms_lob.write(loc_nc, 7, 1, buf_nc);\nEND;", false},
	{" buf_c := 'x := 'y'; dbms_lob.write(loc_c, 9, 9, bu';\n  dbms_lob.write(loc_c, 40, 1, buf_c);\nEND;", false},
	{" buf_c := HEXTORAW('48656c6c6f00');\n  dbms_lob.write(loc_c, 6, 1, buf_c);", false},
	{" buf_b := HEXTORAW('27273b');\n  dbms_lob.write(loc_b, 3, 1, buf_b);\nEND;", true},
	{" buf_b := HEXTORAW('486');\n dbms_lob.write(loc_b, 2, 1, buf_b);", true},
	{" buf_c := 'abc;\n dbms_lob.write(loc_c, 3, 1, buf_c);", false},
	{" dbms_lob.write(loc_c, 1);", false},
	{"", false},
}

// FuzzParseLobWrite asserts that no LOB_WRITE SQL_REDO input can panic
// ParseLobWrite, which scans the statement with manual index arithmetic.
func FuzzParseLobWrite(f *testing.F) {
	for _, s := range lobWriteSeeds {
		f.Add(s.sql, s.isBinary)
	}
	f.Fuzz(func(t *testing.T, sql string, isBinary bool) {
		info, err := ParseLobWrite(sql, isBinary)
		if err != nil {
			return
		}
		if info.Length < 0 || info.Offset < 0 {
			t.Fatalf("negative length %d or offset %d from %q", info.Length, info.Offset, sql)
		}
	})
}

// FuzzParseLobWriteRoundTrip builds LOB_WRITE redo for arbitrary CLOB data the
// way Oracle emits it, and requires ParseLobWrite to return that data exactly.
// 11g writes single quotes inside the literal unescaped and 23ai doubles them;
// both declare the length in characters.
func FuzzParseLobWriteRoundTrip(f *testing.F) {
	for _, d := range []string{
		"", "Hello", "'", "''", "it's 'x' ok;", "😀a''b'c", "x := 'y'; dbms_lob.write(loc_c, 9, 9, buf_c);",
		"a';\n  dbms_lob.write(loc_c, 1, 1, buf_c);\nEND;", "HEXTORAW('41')", " trailing space ", "\t\n",
	} {
		f.Add(d, false, uint32(1))
		f.Add(d, true, uint32(1023))
	}
	f.Fuzz(func(t *testing.T, data string, escaped bool, offset uint32) {
		if !utf8.ValidString(data) {
			return // Oracle data reaches the parser as valid UTF-8
		}
		literal := data
		if escaped {
			literal = strings.ReplaceAll(data, "'", "''")
		}
		sql := fmt.Sprintf(" buf_c := '%s';\n  dbms_lob.write(loc_c, %d, %d, buf_c);\nEND;",
			literal, utf8.RuneCountInString(data), int64(offset)+1)

		info, err := ParseLobWrite(sql, false)
		if err != nil {
			t.Fatalf("parsing %q: %v", sql, err)
		}
		if string(info.Data) != data {
			t.Fatalf("data mismatch for %q (escaped=%v)\n got: %q\nwant: %q", sql, escaped, info.Data, data)
		}
		if info.Offset != int64(offset)+1 || info.Length != int64(utf8.RuneCountInString(data)) {
			t.Fatalf("got offset %d length %d from %q", info.Offset, info.Length, sql)
		}

		// The same data written to a BLOB as HEXTORAW must also round-trip.
		blobSQL := fmt.Sprintf(" buf_b := HEXTORAW('%s');\n  dbms_lob.write(loc_b, %d, 1, buf_b);\nEND;",
			strings.ToUpper(hex.EncodeToString([]byte(data))), len(data))
		blob, err := ParseLobWrite(blobSQL, true)
		if err != nil {
			t.Fatalf("parsing %q: %v", blobSQL, err)
		}
		if !bytes.Equal(blob.Data, []byte(data)) {
			t.Fatalf("BLOB data mismatch: got %x want %x", blob.Data, data)
		}
	})
}

// legacyLobTrimRe is the regular expression ParseLobTrim used before it was
// replaced with a manual scanner, kept as a reference implementation.
var legacyLobTrimRe = regexp.MustCompile(`(?i)dbms_lob\.trim\s*\([^,]+,\s*(\d+)\s*\)`)

func legacyParseLobTrim(sql string) (int64, bool) {
	m := legacyLobTrimRe.FindStringSubmatch(sql)
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// FuzzParseLobTrim asserts that ParseLobTrim never panics and agrees with the
// regular expression it replaced.
func FuzzParseLobTrim(f *testing.F) {
	for _, s := range []string{
		"\n  dbms_lob.trim(loc_c, 4);\nEND;",
		"DBMS_LOB.Trim  (  loc_c ,\t42 \n) ;",
		"dbms_lob.trim(loc_b, 0);",
		"dbms_lob.trim(loc, 5) dbms_lob.trim(loc, 6)",
		"dbms_lob.trim(x, y) dbms_lob.trim(loc, 6)",
		"dbms_lob.trim((a,b), 5)",
		"dbms_lob.trim(, 5);",
		"dbms_lob.trim(loc_b, 5;",
		"dbms_lob.trim(loc, 99999999999999999999);",
		"nothing",
		"",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		got, err := ParseLobTrim(sql)
		for i := 0; i < len(sql); i++ {
			if sql[i] >= utf8.RuneSelf {
				// The regexp's (?i) also applies Unicode simple folding (e.g.
				// U+017F matches 's'), which the ASCII-only scanner does not;
				// Oracle only emits ASCII keywords, so compare ASCII input only.
				return
			}
		}
		want, ok := legacyParseLobTrim(sql)
		if ok != (err == nil) || got != want {
			t.Fatalf("ParseLobTrim(%q) = %d, %v; legacy regexp = %d, %v", sql, got, err, want, ok)
		}
	})
}
