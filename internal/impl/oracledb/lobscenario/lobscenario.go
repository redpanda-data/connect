// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

// Package lobscenario reads and checks the LOB scenario files of
// logminer/testdata/lob_scenarios: the txtar format, the SQL placeholders, the
// compact notation of LOB values, the recorded redo, and the want.json checks.
// Both the miner tests (package logminer) and the live connector test (package
// oracledb) use it, which is why it is not in a _test.go file. The production
// code does not import it. See testdata/lob_scenarios/README.md for the format.
package lobscenario

import (
	"bytes"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/tools/txtar"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	// RecordedSchema is the schema name a recording is normalised to.
	RecordedSchema = "SCEN"
	// Table is the name of the scenario table. The integration tests create the
	// real table as <test schema>.Table.
	Table = "LOBT"
	// IDColumn is the key column of the scenario table.
	IDColumn = "ID"
	// lobRunMin is the length from which a run of one character is written as
	// "NxC" in golden files.
	lobRunMin = 16

	// LoggingKeyOnly is the supplemental logging of the primary key only.
	LoggingKeyOnly = "keyonly"
	// LoggingAllCols is supplemental logging of ALL COLUMNS.
	LoggingAllCols = "allcols"
)

// Loggings are the supplemental logging modes a scenario is recorded in.
var Loggings = []string{LoggingKeyOnly, LoggingAllCols}

// lobStorage is a storage variant of the scenario table. The SQL of a scenario
// refers to it through placeholders, see SQL.
type lobStorage struct {
	// lob is the text of {{lob_storage}}.
	lob string
	// extraColumns is the text of {{extra_columns}}: columns after the others.
	extraColumns string
	// prefixInsert makes {{prefix_insert}} an INSERT of an unrelated row.
	prefixInsert bool
}

// lobStorages are the storage variants by name. The names appear in section
// names, so they have no dots.
var lobStorages = map[string]lobStorage{
	"securefile":      {lob: "store as securefile"},
	"basicfile":       {lob: "store as basicfile (disable storage in row)"},
	"basicfile_inrow": {lob: "store as basicfile"},
	// DATE, NULL and numeric columns appear in the WHERE clause of the redo of
	// an UPDATE (TO_DATE(...), IS NULL), and so in a row's key.
	"securefile_cols": {
		lob:          "store as securefile",
		extraColumns: ", created date default date '2026-01-02' not null, note varchar2(20), amount number default 1",
	},
	// Every transaction starts with an INSERT of an unrelated row, so it also
	// holds an INSERT into the table of the rewritten rows.
	"securefile_prefix": {lob: "store as securefile", prefixInsert: true},
}

// Combo is a storage variant and a logging mode, written "storage.logging".
type Combo struct{ Storage, Logging string }

func (c Combo) String() string { return c.Storage + "." + c.Logging }

// ParseCombo reads "storage.logging".
func ParseCombo(s string) (Combo, error) {
	storage, logging, ok := strings.Cut(s, ".")
	if !ok {
		return Combo{}, fmt.Errorf("%q is not storage.logging", s)
	}
	if _, known := lobStorages[storage]; !known {
		return Combo{}, fmt.Errorf("%q: unknown storage %q", s, storage)
	}
	if !slices.Contains(Loggings, logging) {
		return Combo{}, fmt.Errorf("%q: unknown logging %q", s, logging)
	}
	return Combo{storage, logging}, nil
}

// Scenario is one txtar file of testdata/lob_scenarios.
type Scenario struct {
	Name string
	Path string
	// Comment is the text before the first section, without the lines the
	// recorder owns (recorded-on).
	Comment string
	// RecordedOn is the Oracle version of the recording, "" if never recorded.
	RecordedOn string
	// Combos are the combinations the file records, in file order.
	Combos []Combo
	// KnownBug maps a combination to the description of the unfixed bug it shows.
	KnownBug map[Combo]string
	// NoLOB are the combinations that are also recorded with lob_enabled false
	// (the lob-disabled: line), and NoLOBKnownBug maps one of them to the bug it
	// shows with lob_enabled false (the lob-disabled-known-bug: line).
	NoLOB         []Combo
	NoLOBKnownBug map[Combo]string
	// LOBColumn and LOBType are the LOB column of the table and its type.
	LOBColumn, LOBType string
	Setup              string
	Steps              string
	WantJSON           string
	// OpsJSON maps a logging mode to the content of ops.<logging>.json.
	OpsJSON map[string]string
	// Redo and Messages are the contents of the redo.<combo>.jsonl and
	// messages.<combo>.jsonl sections. NoLOBMessages is the content of
	// nolob.<combo>.jsonl: the messages published with lob_enabled false for
	// the redo of the combination.
	Redo          map[Combo]string
	Messages      map[Combo]string
	NoLOBMessages map[Combo]string
}

const (
	knownBugPrefix       = "known-bug:"
	noLOBKnownBugPrefix  = "lob-disabled-known-bug:"
	noLOBPrefix          = "lob-disabled:"
	recordedOnPrefix     = "recorded-on:"
	recordPrefix         = "record:"
	lobColumnPrefix      = "lob-column:"
	noLOBMessagesSection = "nolob."
)

// Files returns the scenario files of dir.
func Files(t *testing.T, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.txtar"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "no scenario files in %s", dir)
	return paths
}

// Load reads the scenario files of dir.
func Load(t *testing.T, dir string) []*Scenario {
	t.Helper()
	var out []*Scenario
	for _, path := range Files(t, dir) {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		out = append(out, Parse(t, path, data))
	}
	return out
}

// Parse reads one scenario file.
func Parse(t *testing.T, path string, data []byte) *Scenario {
	t.Helper()
	sc := &Scenario{
		Name:          strings.TrimSuffix(filepath.Base(path), ".txtar"),
		Path:          path,
		KnownBug:      map[Combo]string{},
		NoLOBKnownBug: map[Combo]string{},
		Redo:          map[Combo]string{},
		Messages:      map[Combo]string{},
		NoLOBMessages: map[Combo]string{},
		OpsJSON:       map[string]string{},
		LOBColumn:     "CLOBCOL",
		LOBType:       "CLOB",
	}
	ar := txtar.Parse(data)

	combos := func(line, prefix string) []Combo {
		var out []Combo
		for s := range strings.FieldsSeq(strings.TrimPrefix(line, prefix)) {
			combo, err := ParseCombo(s)
			require.NoError(t, err, "%s: %q", path, line)
			out = append(out, combo)
		}
		return out
	}
	bug := func(line, prefix string) (Combo, string) {
		s, desc, _ := strings.Cut(strings.TrimSpace(strings.TrimPrefix(line, prefix)), " ")
		combo, err := ParseCombo(s)
		require.NoError(t, err, "%s: %q", path, line)
		return combo, strings.TrimSpace(desc)
	}

	var comment []string
	lines := strings.Split(strings.TrimRight(string(ar.Comment), "\n"), "\n")
	for i, line := range lines {
		switch {
		case strings.HasPrefix(line, recordedOnPrefix):
			sc.RecordedOn = strings.TrimSpace(strings.TrimPrefix(line, recordedOnPrefix))
			// V$VERSION.BANNER_FULL has two lines, and files recorded before
			// the recorder joined them hold the second one on the next line.
			if i+1 < len(lines) && strings.HasPrefix(lines[i+1], "Version ") {
				sc.RecordedOn += " " + lines[i+1]
				lines[i+1] = ""
				continue
			}
		case strings.HasPrefix(line, recordPrefix):
			sc.Combos = append(sc.Combos, combos(line, recordPrefix)...)
			comment = append(comment, line)
		case strings.HasPrefix(line, noLOBKnownBugPrefix):
			combo, desc := bug(line, noLOBKnownBugPrefix)
			sc.NoLOBKnownBug[combo] = desc
			comment = append(comment, line)
		case strings.HasPrefix(line, noLOBPrefix):
			sc.NoLOB = append(sc.NoLOB, combos(line, noLOBPrefix)...)
			comment = append(comment, line)
		case strings.HasPrefix(line, lobColumnPrefix):
			f := strings.Fields(strings.TrimPrefix(line, lobColumnPrefix))
			require.Len(t, f, 2, "%s: %q", path, line)
			require.Contains(t, []string{"CLOB", "BLOB"}, strings.ToUpper(f[1]), "%s: %q", path, line)
			sc.LOBColumn, sc.LOBType = strings.ToUpper(f[0]), strings.ToUpper(f[1])
			comment = append(comment, line)
		case strings.HasPrefix(line, knownBugPrefix):
			combo, desc := bug(line, knownBugPrefix)
			sc.KnownBug[combo] = desc
			comment = append(comment, line)
		case i > 0 && line == "" && strings.HasPrefix(lines[i-1], recordedOnPrefix):
			// The second line of a version, see above.
		default:
			comment = append(comment, line)
		}
	}
	sc.Comment = strings.Join(comment, "\n")

	comboOf := func(name, prefix, suffix string) Combo {
		combo, err := ParseCombo(strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix))
		require.NoError(t, err, "%s: section %q", path, name)
		return combo
	}
	for _, f := range ar.Files {
		body := string(f.Data)
		switch {
		case f.Name == "setup.sql":
			sc.Setup = body
		case f.Name == "steps.sql":
			sc.Steps = body
		case f.Name == "want.json":
			sc.WantJSON = body
		case strings.HasPrefix(f.Name, "ops.") && strings.HasSuffix(f.Name, ".json"):
			logging := strings.TrimSuffix(strings.TrimPrefix(f.Name, "ops."), ".json")
			require.Contains(t, Loggings, logging, "%s: section %q", path, f.Name)
			sc.OpsJSON[logging] = body
		case strings.HasPrefix(f.Name, "redo.") && strings.HasSuffix(f.Name, ".jsonl"):
			sc.Redo[comboOf(f.Name, "redo.", ".jsonl")] = body
		case strings.HasPrefix(f.Name, "messages.") && strings.HasSuffix(f.Name, ".jsonl"):
			sc.Messages[comboOf(f.Name, "messages.", ".jsonl")] = body
		case strings.HasPrefix(f.Name, noLOBMessagesSection) && strings.HasSuffix(f.Name, ".jsonl"):
			sc.NoLOBMessages[comboOf(f.Name, noLOBMessagesSection, ".jsonl")] = body
		default:
			require.Failf(t, "unknown section", "%s: section %q", path, f.Name)
		}
	}
	require.NotEmpty(t, sc.Setup, "%s: no setup.sql", path)
	require.NotEmpty(t, sc.Steps, "%s: no steps.sql", path)
	require.NotEmpty(t, sc.WantJSON, "%s: no want.json", path)
	require.NotEmpty(t, sc.Combos, "%s: no record: line", path)
	for combo := range sc.Redo {
		require.Contains(t, sc.Combos, combo, "%s: redo section for %s, which the record: line does not list", path, combo)
	}
	for combo := range sc.Messages {
		require.Contains(t, sc.Redo, combo, "%s: messages.%s without redo.%s", path, combo, combo)
	}
	for combo := range sc.KnownBug {
		require.Contains(t, sc.Combos, combo, "%s: known-bug for %s, which the record: line does not list", path, combo)
	}
	for _, combo := range sc.NoLOB {
		require.Contains(t, sc.Combos, combo, "%s: lob-disabled for %s, which the record: line does not list", path, combo)
	}
	for combo := range sc.NoLOBMessages {
		require.Contains(t, sc.NoLOB, combo, "%s: nolob.%s, which the lob-disabled: line does not list", path, combo)
	}
	for combo := range sc.NoLOBKnownBug {
		require.Contains(t, sc.NoLOB, combo, "%s: lob-disabled-known-bug for %s, which the lob-disabled: line does not list", path, combo)
	}
	return sc
}

// Format returns the file in the canonical section order.
func (sc *Scenario) Format() []byte {
	head := sc.Comment
	if sc.RecordedOn != "" {
		head += "\n" + recordedOnPrefix + " " + sc.RecordedOn
	}
	ar := &txtar.Archive{Comment: []byte(strings.TrimSpace(head) + "\n")}
	add := func(name, body string) {
		ar.Files = append(ar.Files, txtar.File{Name: name, Data: []byte(body)})
	}
	add("setup.sql", sc.Setup)
	add("steps.sql", sc.Steps)
	for _, combo := range sc.Combos {
		if body, ok := sc.Redo[combo]; ok {
			add("redo."+combo.String()+".jsonl", body)
		}
	}
	for _, combo := range sc.Combos {
		if body, ok := sc.Messages[combo]; ok {
			add("messages."+combo.String()+".jsonl", body)
		}
	}
	for _, combo := range sc.NoLOB {
		if body, ok := sc.NoLOBMessages[combo]; ok {
			add(noLOBMessagesSection+combo.String()+".jsonl", body)
		}
	}
	for _, logging := range Loggings {
		if body, ok := sc.OpsJSON[logging]; ok {
			add("ops."+logging+".json", body)
		}
	}
	add("want.json", sc.WantJSON)
	return txtar.Format(ar)
}

// lobBlockFunctions creates the functions that build the values of the
// scenarios: blk(k, n) is a CLOB and blkv(k, n) a VARCHAR2 (n up to 4000) of n
// characters in blocks of 250 equal characters, where block j is the letter
// k+j of the alphabet (wrapping). A different k gives a different letter at
// every block, so a stale or misplaced block shows.
const lobBlockFunctions = `create or replace function {{schema}}.blk(k number, n number) return clob is
  r clob;
  c varchar2(250);
begin
  dbms_lob.createtemporary(r, true);
  for j in 0 .. ceil(n / 250) - 1 loop
    c := rpad(chr(97 + mod(k + j, 26)), least(250, n - j * 250), chr(97 + mod(k + j, 26)));
    dbms_lob.writeappend(r, length(c), c);
  end loop;
  return r;
end;
/
create or replace function {{schema}}.blkv(k number, n number) return varchar2 is
  r varchar2(4000);
begin
  for j in 0 .. ceil(n / 250) - 1 loop
    r := r || rpad(chr(97 + mod(k + j, 26)), least(250, n - j * 250), chr(97 + mod(k + j, 26)));
  end loop;
  return r;
end;`

// lobBlobFunction creates blkb(k, n), a BLOB of n bytes in blocks of 250 equal
// bytes, where block j has the value (37k + 53j + 17) mod 256, so the values
// include zero and high bytes.
const lobBlobFunction = `create or replace function {{schema}}.blkb(k number, n number) return blob is
  r blob;
  l number;
  v varchar2(2);
begin
  dbms_lob.createtemporary(r, true);
  for j in 0 .. ceil(n / 250) - 1 loop
    l := least(250, n - j * 250);
    v := lpad(trim(to_char(mod(37 * k + 53 * j + 17, 256), 'XX')), 2, '0');
    dbms_lob.writeappend(r, l, utl_raw.copies(hextoraw(v), l));
  end loop;
  return r;
end;`

// Stmt is a statement of setup.sql or steps.sql, with the driver bind arguments
// that {{bind:...}} and {{bind_raw:...}} placeholders in it stand for.
type Stmt struct {
	SQL  string
	Args []any
}

// bindRe matches {{bind:VALUE}} and {{bind_raw:VALUE}}. VALUE is in the compact
// notation of golden files, see ExpandCLOB and ExpandBLOB.
var bindRe = regexp.MustCompile(`\{\{(bind|bind_raw):(.*?)\}\}`)

// SQL expands the placeholders of setup.sql and steps.sql for the given schema
// and combination and splits the result into statements. Statements end with a
// line that holds only "/". A trailing ";" is removed from a statement that is
// not a PL/SQL block, and a statement that is empty after expansion is dropped.
//
// Placeholders: {{schema}} is the schema, {{block_functions}} and
// {{blob_function}} create the value functions (see lobBlockFunctions),
// {{table}} is <schema>.LOBT, {{supplemental_logging}} is the ALTER TABLE
// statement of the logging mode, {{lob_storage}} the LOB storage clause of the
// storage variant, {{extra_columns}} the columns the variant adds, and
// {{prefix_insert}} an INSERT of an unrelated row for the variants that have
// one. {{bind:VALUE}} is replaced by :1, :2, ... (numbered per statement) and
// the value is passed to the driver as a bind argument, a string for
// {{bind:...}} and []byte for {{bind_raw:...}}, as db.Exec(sql, value) does.
func SQL(t *testing.T, script, schema string, combo Combo) []Stmt {
	t.Helper()
	st := lobStorages[combo.Storage]
	table := schema + "." + Table
	logging := "alter table " + table + " add supplemental log data (primary key) columns"
	if combo.Logging == LoggingAllCols {
		logging = "alter table " + table + " add supplemental log data (all) columns"
	}
	prefix := ""
	if st.prefixInsert {
		prefix = "insert into " + table + " (id, tag, clobcol) values (1000000, 'p', rpad('p', 50, 'p'))"
	}
	script = strings.NewReplacer(
		"{{block_functions}}", lobBlockFunctions,
		"{{blob_function}}", lobBlobFunction,
	).Replace(script)
	script = strings.NewReplacer(
		"{{schema}}", schema,
		"{{table}}", table,
		"{{supplemental_logging}}", logging,
		"{{lob_storage}}", st.lob,
		"{{extra_columns}}", st.extraColumns,
		"{{prefix_insert}}", prefix,
	).Replace(script)

	var (
		stmts []Stmt
		cur   []string
	)
	flush := func() {
		stmt := strings.TrimSpace(strings.Join(cur, "\n"))
		cur = nil
		if stmt == "" {
			return
		}
		lower := strings.ToLower(stmt)
		if !strings.HasPrefix(lower, "begin") && !strings.HasPrefix(lower, "declare") && !strings.HasPrefix(lower, "create or replace") {
			stmt = strings.TrimSpace(strings.TrimSuffix(stmt, ";"))
		}
		var args []any
		stmt = bindRe.ReplaceAllStringFunc(stmt, func(m string) string {
			sub := bindRe.FindStringSubmatch(m)
			var (
				v   any
				err error
			)
			if sub[1] == "bind" {
				v, err = ExpandCLOB(sub[2])
			} else {
				v, err = ExpandBLOB(sub[2])
			}
			require.NoError(t, err, "%s", m)
			args = append(args, v)
			return ":" + strconv.Itoa(len(args))
		})
		stmts = append(stmts, Stmt{SQL: stmt, Args: args})
	}
	for line := range strings.SplitSeq(script, "\n") {
		if strings.TrimSpace(line) == "/" {
			flush()
			continue
		}
		cur = append(cur, line)
	}
	flush()
	return stmts
}

// WithoutLOBOps returns the events the LogMiner query returns when lob_enabled
// is false: it does not ask for SELECT_LOB_LOCATOR, LOB_WRITE and LOB_TRIM rows
// (see NewMiner in logminer.go).
func WithoutLOBOps(events []*sqlredo.RedoEvent) []*sqlredo.RedoEvent {
	out := make([]*sqlredo.RedoEvent, 0, len(events))
	for _, ev := range events {
		switch ev.Operation {
		case sqlredo.OpSelectLobLocator, sqlredo.OpLobWrite, sqlredo.OpLobTrim:
		default:
			out = append(out, ev)
		}
	}
	return out
}

// lobRedoRow is a line of a redo.<mode>.jsonl section: the columns of
// V$LOGMNR_CONTENTS that the miner reads, normalised by NormaliseRedo.
type lobRedoRow struct {
	XID     string  `json:"xid"`
	SCN     uint64  `json:"scn"`
	Op      string  `json:"op"`
	Schema  string  `json:"schema,omitempty"`
	Table   string  `json:"table,omitempty"`
	RSID    *string `json:"rs_id,omitempty"`
	SSN     *int64  `json:"ssn,omitempty"`
	SQLRedo *string `json:"sql_redo,omitempty"`
}

var lobOpByName = func() map[string]sqlredo.Operation {
	m := map[string]sqlredo.Operation{}
	for _, op := range []sqlredo.Operation{
		sqlredo.OpInsert, sqlredo.OpDelete, sqlredo.OpUpdate, sqlredo.OpStart, sqlredo.OpCommit,
		sqlredo.OpRollback, sqlredo.OpSelectLobLocator, sqlredo.OpLobWrite, sqlredo.OpLobTrim,
	} {
		m[op.String()] = op
	}
	return m
}()

// EncodeRedo writes events as one JSON object per line.
func EncodeRedo(events []*sqlredo.RedoEvent) string {
	var sb strings.Builder
	for _, ev := range events {
		row := lobRedoRow{
			XID:    string(ev.TransactionID),
			SCN:    ev.SCN,
			Op:     ev.Operation.String(),
			Schema: ev.SchemaName.String,
			Table:  ev.TableName.String,
		}
		if ev.RSID.Valid {
			row.RSID = &ev.RSID.String
		}
		if ev.SSN.Valid {
			row.SSN = &ev.SSN.Int64
		}
		if ev.SQLRedo.Valid {
			row.SQLRedo = &ev.SQLRedo.String
		}
		sb.WriteString(marshalNoEscape(row))
		sb.WriteByte('\n')
	}
	return sb.String()
}

// DecodeRedo is the inverse of EncodeRedo.
func DecodeRedo(t *testing.T, body string) []*sqlredo.RedoEvent {
	t.Helper()
	var events []*sqlredo.RedoEvent
	for i, line := range strings.Split(body, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var row lobRedoRow
		require.NoError(t, json.Unmarshal([]byte(line), &row), "redo line %d", i+1)
		op, ok := lobOpByName[row.Op]
		require.True(t, ok, "redo line %d: unknown operation %q", i+1, row.Op)
		ev := &sqlredo.RedoEvent{
			SCN:           row.SCN,
			Operation:     op,
			TransactionID: sqlredo.TransactionID(row.XID),
		}
		if row.Schema != "" {
			ev.SchemaName = sql.NullString{String: row.Schema, Valid: true}
		}
		if row.Table != "" {
			ev.TableName = sql.NullString{String: row.Table, Valid: true}
		}
		if row.RSID != nil {
			ev.RSID = sql.NullString{String: *row.RSID, Valid: true}
		}
		if row.SSN != nil {
			ev.SSN = sql.NullInt64{Int64: *row.SSN, Valid: true}
		}
		if row.SQLRedo != nil {
			ev.SQLRedo = sql.NullString{String: *row.SQLRedo, Valid: true}
		}
		events = append(events, ev)
	}
	return events
}

func marshalNoEscape(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		panic(err)
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

// NormaliseRedo turns events captured from a database into what is stored,
// so that recording a scenario again does not change the file when the redo is
// the same:
//   - only the events of transaction xid are kept, in the order read;
//   - the schema name is replaced by RecordedSchema, in SQL_REDO as well;
//   - the transaction is named t1;
//   - SCNs become 1 for START, 3 for COMMIT and 2 for the rows between. The
//     SCNs of the rows between depend on how much else the database does at the
//     time, so any other scheme changes the file on every recording, and the
//     miner only uses them for the SCN and checkpoint of published messages;
//   - RS_ID is replaced by its rank in the same way. The miner only compares
//     RS_IDs, as trimmed strings, for equality and order, so the rank keeps
//     everything it uses. Its surrounding spaces stay as read;
//   - SSN is kept, timestamps and user names are dropped.
func NormaliseRedo(events []*sqlredo.RedoEvent, realSchema string, xid sqlredo.TransactionID) []*sqlredo.RedoEvent {
	var kept []*sqlredo.RedoEvent
	for _, ev := range events {
		if ev.TransactionID == xid {
			kept = append(kept, ev)
		}
	}

	rsids := map[string]struct{}{}
	for _, ev := range kept {
		if ev.RSID.Valid {
			rsids[strings.TrimSpace(ev.RSID.String)] = struct{}{}
		}
	}
	rsRank := map[string]int{}
	for i, rs := range SortedKeys(rsids, strings.Compare) {
		rsRank[rs] = i + 1
	}

	out := make([]*sqlredo.RedoEvent, 0, len(kept))
	for _, ev := range kept {
		n := &sqlredo.RedoEvent{
			SCN:           2,
			Operation:     ev.Operation,
			TransactionID: "t1",
			SSN:           ev.SSN,
		}
		switch ev.Operation {
		case sqlredo.OpStart:
			n.SCN = 1
		case sqlredo.OpCommit:
			n.SCN = 3
		}
		if ev.SchemaName.Valid {
			n.SchemaName = sql.NullString{String: RecordedSchema, Valid: true}
		}
		if ev.TableName.Valid {
			n.TableName = ev.TableName
		}
		if ev.SQLRedo.Valid {
			n.SQLRedo = sql.NullString{String: strings.ReplaceAll(ev.SQLRedo.String, realSchema, RecordedSchema), Valid: true}
		}
		if ev.RSID.Valid {
			raw := ev.RSID.String
			core := strings.TrimSpace(raw)
			lead := raw[:strings.Index(raw, core)]
			trail := raw[len(lead)+len(core):]
			n.RSID = sql.NullString{String: fmt.Sprintf("%s0x%06x.00000000.0000%s", lead, rsRank[core], trail), Valid: true}
		}
		out = append(out, n)
	}
	return out
}

// SortedKeys returns the keys of m in the order of cmp.
func SortedKeys[K comparable, V any](m map[K]V, cmp func(a, b K) int) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return cmp(keys[i], keys[j]) < 0 })
	return keys
}

// lobBlocks reports whether s is made of blocks of 250 equal characters with
// consecutive letters, as blk(k, n) builds it, and returns the first letter.
func lobBlocks(s string) (first byte, ok bool) {
	const block = 250
	if len(s) <= block || s[0] < 'a' || s[0] > 'z' {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] != 'a'+(s[0]-'a'+byte(i/block))%26 {
			return 0, false
		}
	}
	return s[0], true
}

// CompactLOB writes a long value readably: a value of blocks that blk builds is
// written blocks('a', 5600), and otherwise each run of lobRunMin or more equal
// characters is written "NxC" and the characters between runs are quoted, all
// joined with " + ", for example 7000x'b' + 8000x'a'. A value without such a
// run is returned as is.
func CompactLOB(s string) string {
	if first, ok := lobBlocks(s); ok {
		return fmt.Sprintf("blocks('%c', %d)", first, len(s))
	}
	var (
		runes = []rune(s)
		segs  []string
		lit   []rune
		long  bool
	)
	quote := func(r []rune) string {
		q := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(string(r))
		return "'" + q + "'"
	}
	for i := 0; i < len(runes); {
		j := i
		for j < len(runes) && runes[j] == runes[i] {
			j++
		}
		if j-i >= lobRunMin {
			long = true
			if len(lit) > 0 {
				segs = append(segs, quote(lit))
				lit = nil
			}
			segs = append(segs, fmt.Sprintf("%dx%s", j-i, quote(runes[i:i+1])))
		} else {
			lit = append(lit, runes[i:j]...)
		}
		i = j
	}
	if !long {
		return s
	}
	if len(lit) > 0 {
		segs = append(segs, quote(lit))
	}
	return strings.Join(segs, " + ")
}

// CompactBLOB is CompactLOB for bytes: a value of blocks that blkb builds is
// written blocks(0x36, 5600), and otherwise each run of lobRunMin or more equal
// bytes is written "NxHH" (hex), the bytes between runs as one hex string, all
// joined with " + ", for example 250xff + 250x35 + 0a0b0c.
func CompactBLOB(b []byte) string {
	if len(b) > 250 {
		blocks := true
		for i, c := range b {
			if c != b[0]+byte(53*(i/250)) {
				blocks = false
				break
			}
		}
		if blocks {
			return fmt.Sprintf("blocks(0x%02x, %d)", b[0], len(b))
		}
	}
	var (
		segs []string
		lit  []byte
	)
	for i := 0; i < len(b); {
		j := i
		for j < len(b) && b[j] == b[i] {
			j++
		}
		if j-i >= lobRunMin {
			if len(lit) > 0 {
				segs = append(segs, hex.EncodeToString(lit))
				lit = nil
			}
			segs = append(segs, fmt.Sprintf("%dx%02x", j-i, b[i]))
		} else {
			lit = append(lit, b[i:j]...)
		}
		i = j
	}
	if len(lit) > 0 {
		segs = append(segs, hex.EncodeToString(lit))
	}
	return strings.Join(segs, " + ")
}

// compactValue compacts a LOB value of a message: nil for NULL, a string for a
// CLOB, bytes for a BLOB.
func compactValue(v any) (compact string, isNull bool) {
	switch tv := v.(type) {
	case nil:
		return "", true
	case string:
		return CompactLOB(tv), false
	case []byte:
		return CompactBLOB(tv), false
	}
	return fmt.Sprint(v), false
}

// compactData returns the data of a message with LOB values compacted.
func compactData(data any) map[string]any {
	m, _ := data.(map[string]any)
	out := make(map[string]any, len(m))
	for k, v := range m {
		switch tv := v.(type) {
		case string:
			out[k] = CompactLOB(tv)
		case []byte:
			out[k] = CompactBLOB(tv)
		default:
			out[k] = v
		}
	}
	return out
}

// lobScenarioMessage is a published message as stored in messages.<combo>.jsonl.
type lobScenarioMessage struct {
	Op   string         `json:"op"`
	Data map[string]any `json:"data"`
}

// MessagesGolden is the content of a messages.<combo>.jsonl section.
func MessagesGolden(msgs []*replication.MessageEvent) string {
	var sb strings.Builder
	for _, m := range msgs {
		sb.WriteString(marshalNoEscape(lobScenarioMessage{Op: m.Operation.String(), Data: compactData(m.Data)}))
		sb.WriteByte('\n')
	}
	return sb.String()
}

// Want is the expectation of want.json for one row ID. In the file it is a
// string (the last LOB value delivered under the ID, compacted), null (the last
// LOB value delivered is NULL), or an object with these fields:
//
//	value     the LOB value the row holds, as the string or null above. It is
//	          what the integration test compares with the database, and what
//	          the delivery is compared with unless insert or anywhere is set.
//	deleted   the row is deleted: the last message of the ID is a delete
//	unwritten the row's LOB was not written but the row moved onto the ID: the
//	          last message of the ID is an update with no LOB value
//	insert    {"id":"150","nth":1}: the value is the one the nth INSERT of that
//	          ID carries, as a row inserted and moved in one transaction has its
//	          value delivered by its INSERT, under the key it left
//	anywhere  a prefix of the value (its first character, or byte in hex): the
//	          value is the one of the last message of any ID whose LOB value
//	          starts with it, as a key update names no old key, so the value
//	          of a moved row may arrive under any ID
type Want struct {
	HasValue bool
	IsNull   bool
	Value    string
	Deleted  bool
	// Unwritten, Insert and Anywhere are set by the object form.
	Unwritten bool
	Insert    *struct {
		ID  string `json:"id"`
		Nth int    `json:"nth"`
	}
	Anywhere string
	// Final, FinalAllCols and FinalKeyOnly are columns whose values, merged
	// from the non-NULL values of all messages of the ID, must be these (see
	// ColumnText for the notation). Final holds for both loggings.
	Final, FinalAllCols, FinalKeyOnly map[string]string
}

// ColumnText writes a column value of a message or of the database the same
// way: a time as "2006-01-02 15:04:05.999999999" in its own zone, anything else
// as fmt.Sprint writes it.
func ColumnText(v any) string {
	switch tv := v.(type) {
	case time.Time:
		return tv.Format("2006-01-02 15:04:05.999999999")
	case string:
		return CompactLOB(tv)
	case []byte:
		return CompactLOB(string(tv))
	}
	return fmt.Sprint(v)
}

// ParseWant reads the want.json of sc, by row ID.
func ParseWant(t *testing.T, sc *Scenario) map[string]*Want {
	t.Helper()
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(sc.WantJSON), &raw), "%s: want.json", sc.Path)
	require.NotEmpty(t, raw)
	out := map[string]*Want{}
	for id, r := range raw {
		w := &Want{}
		out[id] = w
		setValue := func(r json.RawMessage) {
			w.HasValue = true
			var s *string
			require.NoError(t, json.Unmarshal(r, &s), "%s: want.json %s", sc.Path, id)
			if s == nil {
				w.IsNull = true
			} else {
				w.Value = *s
			}
		}
		if trimmed := bytes.TrimSpace(r); len(trimmed) > 0 && trimmed[0] == '{' {
			var obj struct {
				Value     json.RawMessage `json:"value"`
				Deleted   bool            `json:"deleted"`
				Unwritten bool            `json:"unwritten"`
				Insert    *struct {
					ID  string `json:"id"`
					Nth int    `json:"nth"`
				} `json:"insert"`
				Anywhere string `json:"anywhere"`

				Final        map[string]string `json:"final"`
				FinalAllCols map[string]string `json:"final_allcols"`
				FinalKeyOnly map[string]string `json:"final_keyonly"`
			}
			dec := json.NewDecoder(bytes.NewReader(r))
			dec.DisallowUnknownFields()
			require.NoError(t, dec.Decode(&obj), "%s: want.json %s", sc.Path, id)
			if obj.Value != nil {
				setValue(obj.Value)
			}
			w.Deleted, w.Unwritten, w.Insert, w.Anywhere = obj.Deleted, obj.Unwritten, obj.Insert, obj.Anywhere
			w.Final, w.FinalAllCols, w.FinalKeyOnly = obj.Final, obj.FinalAllCols, obj.FinalKeyOnly
			continue
		}
		setValue(r)
	}
	return out
}

// MsgID is the row ID of a message.
func MsgID(m *replication.MessageEvent) string {
	data, _ := m.Data.(map[string]any)
	return fmt.Sprint(data[IDColumn])
}

// MsgValue returns the LOB column of a message: present is false when the
// message does not carry the column, null when it is NULL.
func MsgValue(m *replication.MessageEvent, column string) (compact, owner string, present, isNull bool) {
	data, _ := m.Data.(map[string]any)
	v, present := data[column]
	if !present {
		return "", "", false, false
	}
	compact, isNull = compactValue(v)
	switch tv := v.(type) {
	case string:
		owner = string([]rune(tv + " ")[:1])
	case []byte:
		if len(tv) > 0 {
			owner = hex.EncodeToString(tv[:1])
		}
	}
	return compact, owner, true, isNull
}

func lobWantString(w *Want) string {
	if w.IsNull {
		return "NULL"
	}
	return fmt.Sprintf("%q", w.Value)
}

// CheckWant returns what differs between the messages and want.json, one
// line for each row ID that is wrong. It returns nothing when the messages
// deliver what want.json says.
func CheckWant(t *testing.T, sc *Scenario, combo Combo, msgs []*replication.MessageEvent) []string {
	t.Helper()
	var problems []string
	want := ParseWant(t, sc)
	for _, id := range SortedKeys(want, strings.Compare) {
		w := want[id]
		var own []*replication.MessageEvent
		for _, m := range msgs {
			if MsgID(m) == id {
				own = append(own, m)
			}
		}
		fail := func(format string, args ...any) {
			problems = append(problems, fmt.Sprintf("id %s: %s", id, fmt.Sprintf(format, args...)))
		}
		got := func(m *replication.MessageEvent) string {
			c, _, present, isNull := MsgValue(m, sc.LOBColumn)
			switch {
			case !present:
				return "no value"
			case isNull:
				return "NULL"
			}
			return fmt.Sprintf("%q", c)
		}
		matches := func(m *replication.MessageEvent) bool {
			c, _, present, isNull := MsgValue(m, sc.LOBColumn)
			return present && isNull == w.IsNull && c == w.Value
		}
		// The columns the messages of the row add up to.
		merged := map[string]string{}
		for _, m := range own {
			data, _ := m.Data.(map[string]any)
			for col, v := range data {
				if v != nil {
					merged[col] = ColumnText(v)
				}
			}
		}
		wantCols := map[string]string{}
		maps.Copy(wantCols, w.Final)
		if combo.Logging == LoggingAllCols {
			maps.Copy(wantCols, w.FinalAllCols)
		} else {
			maps.Copy(wantCols, w.FinalKeyOnly)
		}
		for col, want := range wantCols {
			if got, ok := merged[col]; !ok || got != want {
				fail("column %s: want %q, the messages add up to %q (present: %t)", col, want, got, ok)
			}
		}
		switch {
		case !w.HasValue && !w.Deleted && !w.Unwritten && w.Insert == nil && w.Anywhere == "":
			// Only columns are checked.
		case w.Deleted:
			if len(own) == 0 || own[len(own)-1].Operation != replication.MessageOperationDelete {
				fail("the last message must be a delete, got %v", OpsOf(own))
				break
			}
			// Oracle does not log LOBs in a DELETE, and none is merged into it.
			if _, _, present, isNull := MsgValue(own[len(own)-1], sc.LOBColumn); present && !isNull {
				fail("the delete carries a LOB value")
			}
		case w.Unwritten:
			if len(own) == 0 {
				fail("no message delivered for the moved row")
				continue
			}
			last := own[len(own)-1]
			if _, _, present, isNull := MsgValue(last, sc.LOBColumn); last.Operation != replication.MessageOperationUpdate || (present && !isNull) {
				fail("the LOB was not written, the last message must be an update with no LOB value, got %s with %s", last.Operation, got(last))
			}
		case w.Insert != nil:
			var n int
			var found bool
			for _, m := range msgs {
				if MsgID(m) != w.Insert.ID || m.Operation != replication.MessageOperationInsert {
					continue
				}
				if n++; n == w.Insert.Nth {
					found = true
					if !matches(m) {
						fail("want %s in insert %d of id %s, got %s", lobWantString(w), n, w.Insert.ID, got(m))
					}
				}
			}
			if !found {
				fail("id %s has %d inserts, want at least %d", w.Insert.ID, n, w.Insert.Nth)
			}
		case w.Anywhere != "":
			var last *replication.MessageEvent
			for _, m := range msgs {
				if _, owner, present, isNull := MsgValue(m, sc.LOBColumn); present && !isNull && owner == w.Anywhere {
					last = m
				}
			}
			switch {
			case last == nil:
				fail("no message carries a value that starts with %q", w.Anywhere)
			case !matches(last):
				fail("want %s in the last message that carries a value starting with %q, got %s", lobWantString(w), w.Anywhere, got(last))
			}
		default:
			var last *replication.MessageEvent
			for _, m := range own {
				if _, _, present, _ := MsgValue(m, sc.LOBColumn); present {
					last = m
				}
			}
			switch {
			case last == nil:
				fail("no message carries the LOB, want %s", lobWantString(w))
			case !matches(last):
				fail("want %s, got %s", lobWantString(w), got(last))
			}
		}
	}
	return problems
}

// OpsOf returns the operation of each message, as the golden files write it.
func OpsOf(msgs []*replication.MessageEvent) []string {
	ops := make([]string, len(msgs))
	for i, m := range msgs {
		ops[i] = m.Operation.String()
	}
	return ops
}

// CheckOps returns what differs between the operations the messages of each
// row ID have and ops.<logging>.json, if the file has that section. The IDs of
// the section must be all the IDs that have messages.
func CheckOps(t *testing.T, sc *Scenario, combo Combo, msgs []*replication.MessageEvent) []string {
	t.Helper()
	body, ok := sc.OpsJSON[combo.Logging]
	if !ok {
		return nil
	}
	var want map[string][]string
	require.NoError(t, json.Unmarshal([]byte(body), &want), "%s: ops.%s.json", sc.Path, combo.Logging)
	got := map[string][]string{}
	for _, m := range msgs {
		got[MsgID(m)] = append(got[MsgID(m)], m.Operation.String())
	}
	if assert.ObjectsAreEqual(want, got) {
		return nil
	}
	return []string{fmt.Sprintf("operations per row ID: want %v, got %v", want, got)}
}

// Assert makes the checks of a replay of combo: the messages equal
// the golden (when golden is not nil), the operations are the ones of
// ops.<logging>.json, if any, and the LOB values are the ones of want.json, or,
// for a combination marked known-bug, are not. It returns the problems found
// in want.json for a known-bug combination, which the recorder logs.
func Assert(t *testing.T, sc *Scenario, combo Combo, msgs []*replication.MessageEvent, golden *string) []string {
	t.Helper()
	if golden != nil {
		assert.Equal(t, strings.Split(*golden, "\n"), strings.Split(MessagesGolden(msgs), "\n"),
			"messages published for %s (%s) differ from messages.%s.jsonl; if the change is intended, record the scenario again (see testdata/lob_scenarios/README.md)", sc.Name, combo, combo)
	}

	problems := append(CheckWant(t, sc, combo, msgs), CheckOps(t, sc, combo, msgs)...)
	if desc, bug := sc.KnownBug[combo]; bug {
		assert.NotEmpty(t, problems,
			"%s (%s) now delivers what want.json says: the known bug (%s) appears fixed. Remove the known-bug line for %s from %s", sc.Name, combo, desc, combo, sc.Path)
		return problems
	}
	assert.Empty(t, problems, "%s (%s) does not deliver what want.json and ops say", sc.Name, combo)
	return problems
}

// DescribeRedoDiff summarises how two normalised recordings differ, "" when
// they are equal.
func DescribeRedoDiff(stored, fresh []*sqlredo.RedoEvent) string {
	if EncodeRedo(stored) == EncodeRedo(fresh) {
		return ""
	}
	var (
		a, b  = strings.Split(EncodeRedo(stored), "\n"), strings.Split(EncodeRedo(fresh), "\n")
		diff  int
		first = -1
	)
	for i := range max(len(a), len(b)) {
		if i >= len(a) || i >= len(b) || a[i] != b[i] {
			diff++
			if first < 0 {
				first = i + 1
			}
		}
	}
	sameMultiset := func() bool {
		sa, sb := slices.Clone(a), slices.Clone(b)
		slices.Sort(sa)
		slices.Sort(sb)
		return slices.Equal(sa, sb)
	}()
	return fmt.Sprintf("stored %d events, fresh %d events, %d lines differ (first: line %d), same events in a different order: %t",
		len(a)-1, len(b)-1, diff, first, sameMultiset)
}

// CheckNoLOB returns what is wrong with the messages published with
// lob_enabled false for a scenario: the documented behaviour of the field is
// that the LOB column is present but holds no value, so no message may carry a
// LOB column that is neither NULL nor empty.
func CheckNoLOB(sc *Scenario, msgs []*replication.MessageEvent) []string {
	var problems []string
	for i, m := range msgs {
		if c, _, present, isNull := MsgValue(m, sc.LOBColumn); present && !isNull && c != "" {
			problems = append(problems, fmt.Sprintf("message %d (%s of id %s) carries a value of %s: %q", i+1, m.Operation, MsgID(m), sc.LOBColumn, c))
		}
	}
	return problems
}

// AssertNoLOB makes the checks of a replay of combo with lob_enabled false:
// the messages equal the golden (when golden is not nil), and no message
// carries a LOB value, or, for a combination marked lob-disabled-known-bug,
// some message does. It returns the problems found for a known-bug
// combination, which the recorder logs.
func AssertNoLOB(t *testing.T, sc *Scenario, combo Combo, msgs []*replication.MessageEvent, golden *string) []string {
	t.Helper()
	if golden != nil {
		assert.Equal(t, strings.Split(*golden, "\n"), strings.Split(MessagesGolden(msgs), "\n"),
			"messages published for %s (%s) with lob_enabled false differ from nolob.%s.jsonl; if the change is intended, record the scenario again (see testdata/lob_scenarios/README.md)", sc.Name, combo, combo)
	}
	problems := CheckNoLOB(sc, msgs)
	if desc, bug := sc.NoLOBKnownBug[combo]; bug {
		assert.NotEmpty(t, problems,
			"%s (%s) with lob_enabled false now carries no LOB value: the known bug (%s) appears fixed. Remove the lob-disabled-known-bug line for %s from %s", sc.Name, combo, desc, combo, sc.Path)
		return problems
	}
	assert.Empty(t, problems, "%s (%s) with lob_enabled false carries a LOB value", sc.Name, combo)
	return problems
}

// DropNulls returns a golden (the content of a messages.<combo>.jsonl section,
// or MessagesGolden of messages) without the columns that are NULL. The
// connector publishes every column of the table in each message and NULL for one
// that the redo does not carry, as it does for a column that is NULL, while the
// miner publishes only the columns of the redo. The two are comparable once
// the NULL columns are dropped from both.
func DropNulls(t *testing.T, golden string) string {
	t.Helper()
	var sb strings.Builder
	for line := range strings.SplitSeq(golden, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m lobScenarioMessage
		require.NoError(t, json.Unmarshal([]byte(line), &m), "golden line %q", line)
		maps.DeleteFunc(m.Data, func(_ string, v any) bool { return v == nil })
		sb.WriteString(marshalNoEscape(m))
		sb.WriteByte('\n')
	}
	return sb.String()
}

// ShapeLike returns copies of msgs, the messages of the connector, in the shape
// of golden, the messages of the miner replay. The connector publishes every
// column of the table in each message, NULL for one that the redo does not
// carry (see batchPublisher.Publish), so a message of the miner replay and one
// of the connector differ in the NULL columns the replay leaves out. When the
// two sequences have the same operations and the same non-NULL data, ShapeLike
// drops from each message the NULL columns that the corresponding line of golden
// does not have, and the result can be checked as the replay's messages are.
// Otherwise it returns msgs.
func ShapeLike(t *testing.T, msgs []*replication.MessageEvent, golden string) []*replication.MessageEvent {
	t.Helper()
	var lines []lobScenarioMessage
	for line := range strings.SplitSeq(golden, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m lobScenarioMessage
		require.NoError(t, json.Unmarshal([]byte(line), &m), "golden line %q", line)
		lines = append(lines, m)
	}
	if len(lines) != len(msgs) || DropNulls(t, MessagesGolden(msgs)) != DropNulls(t, golden) {
		return msgs
	}
	out := make([]*replication.MessageEvent, len(msgs))
	for i, m := range msgs {
		c := *m
		data, _ := m.Data.(map[string]any)
		shaped := make(map[string]any, len(data))
		for k, v := range data {
			if _, has := lines[i].Data[k]; v != nil || has {
				shaped[k] = v
			}
		}
		c.Data = shaped
		out[i] = &c
	}
	return out
}
