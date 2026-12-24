// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package sqlredo

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type redoRecord struct {
	op  string
	sql string
}

// loadRedoFixture reads a testdata file of "-- <OPERATION> --" delimited
// SQL_REDO records, skipping the leading "#" comment block.
func loadRedoFixture(t *testing.T, name string) []redoRecord {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)

	var (
		recs []redoRecord
		cur  *redoRecord
		body []string
	)
	flush := func() {
		if cur != nil {
			cur.sql = strings.Join(body, "\n")
			recs = append(recs, *cur)
		}
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if strings.HasPrefix(line, "-- ") && strings.HasSuffix(line, " --") {
			flush()
			cur = &redoRecord{op: strings.TrimSuffix(strings.TrimPrefix(line, "-- "), " --")}
			body = nil
			continue
		}
		if cur != nil {
			body = append(body, line)
		}
	}
	flush()
	// The file ends with a newline, which leaves an empty trailing line.
	if n := len(recs); n > 0 {
		recs[n-1].sql = strings.TrimSuffix(recs[n-1].sql, "\n")
	}
	require.NotEmpty(t, recs)
	return recs
}

// fixtureLOB is one LOB value reassembled from its LOB_WRITE chunks.
type fixtureLOB struct {
	binary bool
	data   []byte
	chunks int
}

// reassembleFixtureLOBs parses every record of a redo fixture and returns the
// LOB values reassembled from their LOB_WRITE chunks, with the lengths of the
// LOB_TRIM records.
func reassembleFixtureLOBs(t *testing.T, file string) (lobs []fixtureLOB, trims []int64) {
	t.Helper()
	type chunk struct {
		offset int64
		data   []byte
	}
	var (
		pending []chunk
		binary  bool
	)
	finish := func() {
		if len(pending) == 0 {
			return
		}
		arrival := slices.Clone(pending)
		slices.SortFunc(pending, func(a, b chunk) int { return int(a.offset - b.offset) })
		var (
			data []byte
			next int64 = 1
		)
		for _, c := range pending {
			require.Equal(t, next, c.offset, "chunks must be contiguous")
			data = append(data, c.data...)
			if binary {
				next += int64(len(c.data))
			} else {
				next += int64(utf8.RuneCount(c.data))
			}
		}
		// Assemble must produce the same value from the chunks in the
		// order LogMiner emitted them.
		acc := &LobAccumulator{IsBinary: binary}
		for _, c := range arrival {
			acc.AddFragment(c.offset, c.data)
		}
		if binary {
			require.Equal(t, data, acc.Assemble(), "Assemble")
		} else {
			require.Equal(t, string(data), acc.Assemble(), "Assemble")
		}
		lobs = append(lobs, fixtureLOB{binary: binary, data: data, chunks: len(pending)})
		pending = nil
	}

	for i, rec := range loadRedoFixture(t, file) {
		switch rec.op {
		case "LOB_TRIM":
			n, err := ParseLobTrim(rec.sql)
			require.NoError(t, err, "record %d", i)
			trims = append(trims, n)
		case "LOB_WRITE":
			isBinary := strings.Contains(rec.sql, "buf_b :=")
			info, err := ParseLobWrite(rec.sql, isBinary)
			require.NoError(t, err, "record %d", i)

			got := int64(utf8.RuneCount(info.Data))
			if isBinary {
				got = int64(len(info.Data))
			}
			require.Equal(t, info.Length, got, "record %d: parsed data must have the declared length", i)

			if info.Offset == 1 {
				finish()
				binary = isBinary
			}
			pending = append(pending, chunk{offset: info.Offset, data: info.Data})
		default:
			t.Fatalf("record %d: unexpected operation %q", i, rec.op)
		}
	}
	finish()
	return lobs, trims
}

// TestParseLobRedoFixtures parses real LogMiner LOB redo captured from Oracle
// 11g and 23ai. 11g emits single quotes inside LOB data unescaped and 23ai
// doubles them, and both declare dbms_lob.write amounts and offsets in
// characters. Both captures come from the same writes, so the reassembled
// values must be identical across versions despite different chunking.
func TestParseLobRedoFixtures(t *testing.T) {
	fixtures := []struct{ version, file string }{
		{"11g", "lob_redo_11g.txt"},
		{"23ai", "lob_redo_23ai.txt"},
	}
	for _, tc := range fixtures {
		t.Run(tc.version, func(t *testing.T) {
			lobs, trims := reassembleFixtureLOBs(t, tc.file)

			assert.Equal(t, []int64{4}, trims)
			require.Len(t, lobs, 7)

			bigCLOB := "q'" + strings.Repeat("ab'", 3000)[:8998]
			assert.Equal(t, "it's 'x' ok;", string(lobs[0].data))
			assert.Equal(t, "😀a''b'c", string(lobs[1].data))
			assert.Equal(t, []byte{0x27, 0x27, 0x3b}, lobs[2].data)
			assert.True(t, lobs[2].binary)
			assert.Equal(t, bigCLOB, string(lobs[3].data))
			assert.Greater(t, lobs[3].chunks, 1)
			assert.Equal(t, "x := 'y'; dbms_lob.write(loc_c, 9, 9, bu", string(lobs[4].data))
			assert.Equal(t, 1200, utf8.RuneCount(lobs[5].data))
			assert.True(t, strings.HasPrefix(string(lobs[5].data), "😀z'😀''q😀''q"))
			assert.Equal(t, 1687, utf8.RuneCount(lobs[6].data))
			assert.True(t, strings.HasPrefix(string(lobs[6].data), "😀'😀'x😀'x"))
		})
	}

	// Each subtest loads the fixtures itself, so that it also passes when it
	// is run alone with -run.
	t.Run("versions agree", func(t *testing.T) {
		v11, _ := reassembleFixtureLOBs(t, fixtures[0].file)
		v23, _ := reassembleFixtureLOBs(t, fixtures[1].file)
		require.NotEmpty(t, v11)
		require.Len(t, v23, len(v11))
		for i := range v11 {
			assert.Equal(t, string(v11[i].data), string(v23[i].data), "LOB %d", i)
		}
	})
}
