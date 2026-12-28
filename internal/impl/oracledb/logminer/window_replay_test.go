// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// TestWindowEndsDoNotChangeDelivery checks that the miner delivers the same
// changes wherever its mining windows end.
//
// LogMiner can withhold a row, or return it without some columns, when a
// session starts or ends in the middle of it. Which rows it does that to is not
// documented, so this test does not model it: every answer the miner gets is
// one that a real Oracle gave for the same session (see TestRecordWindows),
// less the rows that the WHERE clause of the query leaves out.
// The recordings come from a single instance of Oracle Free, and prove nothing
// about RAC or about other versions.
func TestWindowEndsDoNotChangeDelivery(t *testing.T) {
	for _, tt := range []struct {
		workload string
		variants []rigOpts
		want     []string
	}{
		{
			workload: "plain",
			variants: rigVariants(),
			want: []string{
				"insert PLAIN ID=1 V=one",
				"update PLAIN ID=1 N=10 V=one",
				"insert PLAIN ID=2 V=two",
				"delete PLAIN ID=3 V=three",
			},
		},
		{
			workload: "wide_row",
			variants: rigVariants(),
			want:     []string{"insert WIDE ID=1 A=a*3000 B=b*3000 C=c*3000"},
		},
		{
			workload: "lob",
			variants: rigVariants(true),
			want:     []string{"insert DOCS ID=1 DOC=a*1500b*1500 NOTE=new", "update DOCS ID=1 NOTE=changed"},
		},
		{
			workload: "rollback",
			variants: rigVariants(),
			want:     []string{"insert PLAIN ID=2 V=kept"},
		},
		{
			workload: "overlap",
			variants: rigVariants(true),
			want:     []string{"insert PLAIN ID=1 V=short", "insert DOCS ID=1 DOC=a*1500 NOTE=long"},
		},
	} {
		data, err := os.ReadFile(windowRecordingPath(tt.workload))
		require.NoError(t, err)
		rec := &windowRecording{}
		require.NoError(t, json.Unmarshal(data, rec))
		for _, opts := range tt.variants {
			t.Run(tt.workload+"/"+opts.name(), func(t *testing.T) {
				t.Parallel()
				reference := rec.deliver(t, opts, []uint64{rec.LastSCN})
				require.Equal(t, tt.want, describeChanges(reference.changes))
				require.Equal(t, rec.After, applyChanges(rec.Before, reference.changes), "the tables after the delivered changes, against the database")

				runs, failed := rec.windowEnds(), map[string]int{}
				for _, ends := range runs {
					got := rec.deliver(t, opts, ends)
					if assert.ObjectsAreEqual(reference, got) {
						continue
					}
					var kind string
					switch {
					case !slices.Equal(tt.want, describeChanges(got.changes)):
						kind = "rows"
					case !assert.ObjectsAreEqual(reference.changes, got.changes):
						// For example the user name. LogMiner does not know it in
						// a session without the START of the transaction.
						kind = "metadata"
					default:
						kind = "checkpoint only"
					}
					if failed[kind]++; failed[kind] == 1 {
						assert.Equal(t, tt.want, describeChanges(got.changes), "windows that end at %v, from SCN %d", ends, rec.FirstSCN)
						assert.Equal(t, reference, got, "windows that end at %v, from SCN %d", ends, rec.FirstSCN)
					}
				}
				assert.Emptyf(t, failed, "sequences of windows that changed the delivery, of %d", len(runs))
			})
		}
	}
}

// windowRecording is what a real Oracle returned for every LogMiner session
// that starts and ends in the redo of one workload.
type windowRecording struct {
	Oracle string
	// FirstSCN is before the first transaction and LastSCN after the last.
	FirstSCN, LastSCN uint64
	// Before and After are what the tables held at FirstSCN and LastSCN.
	Before, After tableRows
	// LOBColumns are the LOB types that the miner found at startup.
	LOBColumns map[string]string
	Rows       []recordedRow
	// Answers are the distinct results, as indexes in Rows.
	Answers [][]int
	// Sessions has, by STARTSCN, the index in Answers of the sessions that end
	// at STARTSCN, STARTSCN+1 and so on, up to LastSCN.
	Sessions map[uint64][]int
}

// recordedRow is one row of V$LOGMNR_CONTENTS, with the columns that the miner
// selects.
type recordedRow struct {
	SCN       int64
	SQL       *string
	Op        int64
	Table     *string
	Owner     *string
	Time      time.Time
	XID       string // hex
	CommitSCN *int64
	CSF       int64
	Username  *string
	RSID      *string
	SSN       *int64
}

// contentsWhere matches what follows the SCN range in the miner's contents
// query: in a replay, the processed SCN and the XIDs of the replayed
// transactions, then the operations (with the LOB operations or not) and the
// tables.
var contentsWhere = regexp.MustCompile(`^( AND \(SCN > :3(?: OR XID IN \((?:HEXTORAW\(:\d+\)(?:, )?)+\))?\))?` +
	` AND \(OPERATION_CODE IN \(6, 7, 36\) OR \(OPERATION_CODE IN \(1, 2, 3(, 9, 10, 11)?\)` +
	` AND \((?:(?: OR )?\(SEG_OWNER = '[^']+' AND TABLE_NAME = '[^']+'\))+\)\)\)$`)

// selectRows returns the rows that the WHERE clause of the miner's contents
// query selects, without its table filter: all rows of a recording are of
// captured tables. TestRecordWindows compares it with what Oracle selects. It
// returns an error for a query with another WHERE clause. For a new filter on
// the replayed rows, change this function and run TestRecordWindows to check
// it. New recordings are needed only if the query reads other rows or columns.
func selectRows(rows []recordedRow, query string, args []any) (out []recordedRow, err error) {
	_, where, _ := strings.Cut(query, logMinerRangeClause)
	form := contentsWhere.FindStringSubmatch(where)
	if form == nil {
		return nil, fmt.Errorf("selectRows does not know the WHERE clause of this query, see its godoc: %s", query)
	}
	replay, lob := form[1] != "", form[2] != ""
	for _, r := range rows {
		inRange := r.SCN > args[0].(int64) && r.SCN <= args[1].(int64)
		wanted := !replay || r.SCN > args[2].(int64) || slices.Contains(args[3:], any(r.XID))
		isLOB := r.Op >= int64(sqlredo.OpSelectLobLocator) && r.Op <= int64(sqlredo.OpLobTrim)
		if inRange && wanted && (lob || !isLOB) {
			out = append(out, r)
		}
	}
	return out, nil
}

func (r recordedRow) driverValues() []driver.Value {
	xid, _ := hex.DecodeString(r.XID)
	return []driver.Value{
		r.SCN, orNull(r.SQL), r.Op, orNull(r.Table), orNull(r.Owner), r.Time, xid,
		orNull(r.CommitSCN), r.CSF, orNull(r.Username), orNull(r.RSID), orNull(r.SSN),
	}
}

func orNull[T any](v *T) driver.Value {
	if v == nil {
		return nil
	}
	return *v
}

func windowRecordingPath(workload string) string {
	return "testdata/windows/" + workload + ".json"
}

// serve answers the last contents query of the miner with the recording of the
// session that the miner started for it, or with an error if there is none.
func (rec *windowRecording) serve(fc *fakeConn) driver.Rows {
	var session []any
	for _, call := range fc.execCalls {
		if strings.Contains(call.query, "START_LOGMNR") {
			session = call.args
		}
	}
	query := fc.contentCalls[len(fc.contentCalls)-1]
	from, to := query.args[0].(int64), query.args[1].(int64)
	start, end := session[0].(int64), session[1].(int64)
	answers := rec.Sessions[uint64(start)]
	if end < start || end-start >= int64(len(answers)) {
		return &scriptedRows{err: fmt.Errorf("no recording of the session from SCN %d to %d; the recording has SCN %d to %d", start, end, rec.FirstSCN, rec.LastSCN)}
	}
	if from < start-1 || to > end {
		return &scriptedRows{err: fmt.Errorf("the query for SCN > %d AND SCN <= %d is wider than its session, from SCN %d to %d", from, to, start, end)}
	}
	var rows []recordedRow
	for _, i := range rec.Answers[answers[end-start]] {
		rows = append(rows, rec.Rows[i])
	}
	rows, err := selectRows(rows, query.query, query.args)
	res := &scriptedRows{err: err}
	for _, row := range rows {
		res.rows = append(res.rows, row.driverValues())
	}
	return res
}

// windowEnds returns the ends of the windows of each run: every split of the
// redo in two and in three windows, and windows of every size from every
// offset.
func (rec *windowRecording) windowEnds() (runs [][]uint64) {
	first, last := rec.FirstSCN, rec.LastSCN
	for a := first + 1; a < last; a++ {
		for b := a + 1; b <= last; b++ {
			runs = append(runs, slices.Compact([]uint64{a, b, last}))
		}
	}
	for size := uint64(1); size < last-first; size++ {
		for offset := uint64(1); offset <= size; offset++ {
			var ends []uint64
			for end := first + offset; end < last; end += size {
				ends = append(ends, end)
			}
			// The first loop has all the splits in two and three windows.
			if len(ends) > 2 {
				runs = append(runs, append(ends, last))
			}
		}
	}
	return runs
}

// delivery is what a miner did with a recording.
type delivery struct {
	// changes are the published messages. CheckpointSCN is left out: it depends
	// on the open transactions that the miner knows about at the COMMIT, so on
	// the windows.
	changes []replication.MessageEvent
	// checkpoint is the SCN that is safe to checkpoint after the last window. A
	// transaction that the miner does not see end holds it back.
	checkpoint uint64
}

// deliver runs a miner over the recording with windows that end at ends.
func (rec *windowRecording) deliver(t *testing.T, opts rigOpts, ends []uint64) (res delivery) {
	t.Helper()
	r := opts.newRig(t)
	r.lm.currentSCN = rec.FirstSCN
	r.lm.lobColTypes = rec.LOBColumns
	r.fc.contentRows = func() driver.Rows { return rec.serve(r.fc) }
	for _, end := range ends {
		require.NoError(t, r.cycle(end), "windows that end at %v", ends)
	}
	res.checkpoint = r.checkpoint()
	for _, m := range r.pub.messages {
		msg := *m
		msg.CheckpointSCN = 0
		res.changes = append(res.changes, msg)
	}
	return res
}

// compactValues returns the columns that are not NULL as text. A run of more
// than 20 equal characters is written as the character, "*" and the length.
func compactValues(data map[string]any) map[string]string {
	out := map[string]string{}
	for col, v := range data {
		if v == nil {
			continue
		}
		out[col] = ""
		for s := fmt.Sprint(v); s != ""; {
			run := len(s) - len(strings.TrimLeft(s, s[:1]))
			if run > 20 {
				out[col] += fmt.Sprintf("%s*%d", s[:1], run)
			} else {
				out[col] += s[:run]
			}
			s = s[run:]
		}
	}
	return out
}

// describeChanges writes each change on one line, with the ID first.
func describeChanges(msgs []replication.MessageEvent) []string {
	var out []string
	for _, m := range msgs {
		data := compactValues(m.Data.(map[string]any))
		line := fmt.Sprintf("%s %s ID=%s", m.Operation, m.Table, data["ID"])
		delete(data, "ID")
		for _, col := range slices.Sorted(maps.Keys(data)) {
			line += fmt.Sprintf(" %s=%s", col, data[col])
		}
		out = append(out, line)
	}
	return out
}

// tableRows holds rows by "TABLE ID", as compactValues writes them.
type tableRows map[string]map[string]string

// applyChanges returns what the tables hold after the changes.
func applyChanges(before tableRows, msgs []replication.MessageEvent) tableRows {
	out := tableRows{}
	for key, row := range before {
		out[key] = maps.Clone(row)
	}
	for _, m := range msgs {
		data := compactValues(m.Data.(map[string]any))
		key := m.Table + " " + data["ID"]
		switch m.Operation {
		case replication.MessageOperationDelete:
			delete(out, key)
		case replication.MessageOperationInsert:
			out[key] = data
		default:
			if out[key] == nil {
				out[key] = map[string]string{}
			}
			maps.Copy(out[key], data)
		}
	}
	return out
}
