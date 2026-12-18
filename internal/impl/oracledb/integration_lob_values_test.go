// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// lvClob returns a deterministic CLOB of exactly n bytes, prefixed with tag so
// a wrong value is recognisable. A negative n means SQL NULL.
func lvClob(tag string, n int) *string {
	if n < 0 {
		return nil
	}
	var sb strings.Builder
	sb.WriteString(tag + "|")
	for i := 0; sb.Len() < n; i++ {
		sb.WriteByte("abcdefghijklmnopqrstuvwxyz0123456789"[(i*7+len(tag))%36])
	}
	s := sb.String()[:n]
	return &s
}

// lvBlob returns a deterministic BLOB of n bytes that includes zero and high
// bytes. A negative n means SQL NULL.
func lvBlob(seed, n int) []byte {
	if n < 0 {
		return nil
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(seed*31 + i*7 + i/251)
	}
	return b
}

// lvStep is one statement of a scenario transaction: an INSERT or a LOB-only
// UPDATE of row id, writing clob (nil = NULL).
type lvStep struct {
	insert bool
	id     int64
	clob   *string
	// tagOnly updates the non-LOB column TAG of row id instead of the CLOB.
	tagOnly bool
	// sql is a raw statement or PL/SQL block run instead of the INSERT or
	// UPDATE, with $T replaced by the table name and :1 bound to id. clob is
	// then the value the row must hold afterwards (pointer to "" = EMPTY_CLOB()).
	sql string
	// tag is the TAG an INSERT step sets. Empty means "t". tagNull sets TAG to
	// SQL NULL instead.
	tag     string
	tagNull bool
	// set lists nullable columns (n1..n4) an INSERT sets to the literal 'x'.
	// The others stay NULL, so the redo's WHERE clauses read "NK" IS NULL.
	set []string
	// deleted marks a sql step that deletes row id. The row is then not expected
	// in the database, and the last operation delivered for it must be a delete.
	deleted bool
	// moveTo, when non-zero, makes the step "UPDATE $T SET id = moveTo WHERE id
	// = id": the row changes its primary key. The row's expected value then
	// belongs to moveTo, and id is free for a later INSERT.
	moveTo int64
	// noWrite marks a sql step that does not write the CLOB (it changes another
	// column). clob is then the value the row holds.
	noWrite bool
}

// lvLocate opens a locator on the CLOB of the row :1 for a PL/SQL block that
// patches it in place. lvPatch builds such a block.
const lvLocate = `DECLARE l CLOB; BEGIN SELECT clobcol INTO l FROM $T WHERE id = :1 FOR UPDATE; `

func lvPatch(stmt string) string { return lvLocate + stmt + ` END;` }

// lvNullSet returns the columns of n1..n4 that row k (1..15) sets: the binary
// digits of k, so rows 1..10 each have a different pattern of NULLs.
func lvNullSet(k int) []string {
	var set []string
	for bit := range 4 {
		if k&(1<<bit) != 0 {
			set = append(set, fmt.Sprintf("n%d", bit+1))
		}
	}
	return set
}

// lvNullRows returns the steps of one transaction that insert ten rows,
// ids first..first+9, each with a 20000 character CLOB and a different set of
// n1..n4 set. A locator does not capture a column that reads IS NULL, so each
// pattern gives the locator a different set of key columns.
func lvNullRows(first int64) []lvStep {
	steps := make([]lvStep, 10)
	for k := range steps {
		id := first + int64(k)
		steps[k] = lvStep{insert: true, id: id, clob: lvClob(fmt.Sprintf("n%d", id), 20000), set: lvNullSet(k + 1)}
	}
	return steps
}

// lvScenario is a list of transactions. The expected final value of every id
// is the clob of the last step writing it.
type lvScenario struct {
	name string
	txns [][]lvStep
}

// lvScenarios are the scenarios that run through the live pipeline. Most of the
// LOB scenarios are recorded in logminer/testdata/lob_scenarios and replayed
// there without a database; what stays here cannot be recorded in files of
// reasonable size, or needs the connector's batcher:
//   - the scenarios with ten rows that differ in which of n1..n4 are NULL,
//   - five scenarios that rewrite large values four or more times, whose redo
//     is too large for a file, and
//   - the BLOB scenario of lvBlobScenarios.
func lvScenarios() []lvScenario {
	var (
		nullTrims = lvNullRows(110)
		nullDrops = lvNullRows(120)
		trim100   = lvPatch(`DBMS_LOB.TRIM(l, 100);`)
	)
	for _, ins := range slices.Clone(nullTrims) {
		nullTrims = append(nullTrims,
			lvStep{id: ins.id, tagOnly: true},
			lvStep{id: ins.id, sql: trim100, clob: new((*ins.clob)[:100])},
		)
	}
	nullDrops = append(nullDrops,
		lvStep{id: 128, sql: `DELETE FROM $T WHERE id = :1`, deleted: true},
		lvStep{id: 129, sql: `DELETE FROM $T WHERE id = :1`, deleted: true},
	)
	return append([]lvScenario{
		// Interleaved updates of two rows' LOBs in one transaction.
		{"two rows interleaved updates", [][]lvStep{{
			{insert: true, id: 16, clob: lvClob("s16a", 12000)},
			{insert: true, id: 17, clob: lvClob("s17a", 15000)},
			{insert: false, id: 16, clob: lvClob("s16b", 5000)},
			{insert: false, id: 17, clob: lvClob("s17b", 6000)},
		}}},
		// The TAG changes away and back between two rewrites. The tag-only sql
		// steps hold the value the row has at that point.
		{"insert large then tag then rewrite then tag back then rewrite", [][]lvStep{{
			{insert: true, id: 78, clob: lvClob("p78a", 20000)},
			{id: 78, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p78a", 20000)},
			{insert: false, id: 78, clob: lvClob("p78b", 6000)},
			{id: 78, sql: `UPDATE $T SET tag = 'b' WHERE id = :1`, clob: lvClob("p78b", 6000)},
			{insert: false, id: 78, clob: lvClob("p78c", 5000)},
			{id: 78, sql: `UPDATE $T SET tag = 'a' WHERE id = :1`, clob: lvClob("p78c", 5000)},
			{insert: false, id: 78, clob: lvClob("p78d", 9000)},
		}}},

		// One transaction inserts ten rows with a 20000 character CLOB and a
		// different pattern of NULLs over n1..n4. Each pattern gives the locator
		// a different set of key columns.
		{"txn inserts ten rows with different null patterns", [][]lvStep{lvNullRows(100)}},
		// The same, then each row's TAG is updated and its CLOB trimmed through a
		// locator that carries the new TAG.
		{"txn inserts ten rows with different null patterns then tags and trims", [][]lvStep{nullTrims}},
		// The same, then the last two rows are deleted.
		{"txn inserts ten rows with different null patterns then deletes two", [][]lvStep{nullDrops}},

		// The key is reused twice: A moves away, B takes the key and moves away,
		// C takes it.
		{"key reused twice in one transaction", [][]lvStep{{
			{insert: true, id: 158, clob: lvClob("p158a", 20000)},
			{id: 158, moveTo: 159},
			{insert: true, id: 158, clob: lvClob("p158b", 15000)},
			{id: 158, moveTo: 160},
			{insert: true, id: 158, clob: lvClob("p158c", 12000)},
		}}},
	}, lvRekeyScenarios()...)
}

// lvTrim is a step that trims the CLOB of the row now at id to n characters.
// full is the value the row holds before.
func lvTrim(id int64, full *string, n int) lvStep {
	return lvStep{id: id, sql: lvPatch(fmt.Sprintf(`DBMS_LOB.TRIM(l, %d);`, n)), clob: new((*full)[:n])}
}

// lvRekeyScenarios move rows onto keys other rows left, in one transaction,
// then rewrite or trim the rows to different lengths. The other scenarios of
// this kind are recorded in logminer/testdata/lob_scenarios.
func lvRekeyScenarios() []lvScenario {
	// Inserted rows moved and reused, then rewritten shorter or trimmed.
	var (
		a200, b200 = lvClob("rv200a", 20000), lvClob("rv200b", 15000)
		b200n      = lvClob("rv200c", 7000)
		a220, b220 = lvClob("rv220a", 20000), lvClob("rv220b", 15000)
		c220       = lvClob("rv220c", 12000)
	)
	return []lvScenario{
		{"inserted A moved, B updated onto A's old id and rewritten shorter", [][]lvStep{{
			{insert: true, id: 200, clob: a200},
			{insert: true, id: 201, clob: b200},
			{id: 200, moveTo: 202},
			{id: 201, moveTo: 200},
			{insert: false, id: 200, clob: b200n},
		}}},
		{"primary keys of three inserted rows rotated then trimmed", [][]lvStep{{
			{insert: true, id: 220, clob: a220},
			{insert: true, id: 221, clob: b220},
			{insert: true, id: 222, clob: c220},
			{id: 222, moveTo: 223},
			{id: 221, moveTo: 222},
			{id: 220, moveTo: 221},
			{id: 223, moveTo: 220},
			lvTrim(221, a220, 100),
			lvTrim(222, b220, 200),
			lvTrim(220, c220, 300),
		}}},
	}
}

type lvEvent struct {
	seq     int // order of delivery over the variant
	op      string
	clob    *string
	hasClob bool // the message carried a CLOBCOL key (UPDATEs of other columns do not)
}

// lvVariant is a CLOB storage variant of the test table.
type lvVariant struct {
	name string
	// table is the name of the test table, unique per variant on the shared database.
	table string
	// ddl is appended to the CREATE TABLE statement.
	ddl string
	// cols is an optional list of extra columns, with a leading comma, added
	// to the CLOB table after clobcol.
	cols string
	// prefixInsert makes every transaction start with an INSERT of an unrelated
	// row into the same table (ids from lvPrefixFirstID, never checked).
	prefixInsert bool
}

// lvPrefixFirstID is the first id of the unrelated rows of a prefixInsert variant.
const lvPrefixFirstID = 1_000_000

// runLOBValuesScenarios runs the LOB scenarios, with lob_enabled: true, for
// every storage variant. The LOB in the last message delivered for each id must
// equal what the database holds. Redo differs by storage: SecureFile emits
// LOB_WRITE(s) then LOB_TRIM(N) on UPDATE; BASICFILE emits LOB_TRIM(0) then
// LOB_WRITE(s); BASICFILE with DISABLE STORAGE IN ROW emits no
// SELECT_LOB_LOCATOR, so the locator is inferred.
func runLOBValuesScenarios(t *testing.T, connStr string, db *oracledbtest.TestDB) {
	variants := []lvVariant{
		{name: "securefile", table: "LOBVALUES_SECUREFILE"},
		{name: "basicfile out of row", table: "LOBVALUES_BASICFILE", ddl: " LOB(clobcol) STORE AS BASICFILE (DISABLE STORAGE IN ROW)"},
		{name: "basicfile in row", table: "LOBVALUES_BASICFILE_INROW", ddl: " LOB(clobcol) STORE AS BASICFILE"},
		// DATE, NULL and numeric columns appear in the WHERE clause of the
		// redo of an UPDATE (TO_DATE(...), IS NULL), and so in a row's key.
		{name: "securefile with other columns", table: "LOBVALUES_SECUREFILE_COLS", cols: ", created DATE DEFAULT SYSDATE NOT NULL, note VARCHAR2(20), amount NUMBER DEFAULT 1"},
		// Every transaction starts with an INSERT of an unrelated row, so the
		// transaction also holds an INSERT into the table of the rewritten rows.
		{name: "securefile with an insert in every transaction", table: "LOBVALUES_SECUREFILE_PFX", prefixInsert: true},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			runLOBValuesVariant(t, connStr, db, v)
		})
	}
	// The same storage variants for a BLOB column.
	for _, v := range variants {
		if v.cols != "" || v.prefixInsert {
			continue // the BLOB table has no extra columns or prefix inserts
		}
		bv := lvVariant{name: "blob " + v.name, table: strings.Replace(v.table, "LOBVALUES_", "LOBVALUES_BLOB_", 1), ddl: strings.Replace(v.ddl, "LOB(clobcol)", "LOB(blobcol)", 1)}
		if bv.ddl == "" {
			bv.ddl = " LOB(blobcol) STORE AS SECUREFILE"
		}
		t.Run(bv.name, func(t *testing.T) {
			runBLOBValuesVariant(t, connStr, db, bv)
		})
	}
}

// lvID returns the id of a message's ID column, or -1 when it has none.
func lvID(val any) int64 {
	switch n := val.(type) {
	case float64:
		return int64(n)
	case string:
		id, _ := strconv.ParseInt(n, 10, 64)
		return id
	}
	return -1
}

// lvStartPipeline streams the LOB-enabled changes of table full into consume
// with the redo_volume window strategy, and stops the pipeline at cleanup. Each
// variant has its own checkpoint table.
func lvStartPipeline(t *testing.T, connStr string, db *oracledbtest.TestDB, v lvVariant, full string, consume func(context.Context, service.MessageBatch) error) {
	t.Helper()
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.Schema + `.ckpt_` + v.table + `
  snapshot_mode: none
  logminer:
    lob_enabled: true
    window_strategy: redo_volume
    min_scn_window_size: 0
    backoff_interval: 200ms
    mining_interval: 200ms
  include: ["` + full + `"]
  batching:
    count: 10
    period: 200ms`
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, consume)
	t.Cleanup(func() {
		if err := stream.StopWithin(10 * time.Second); err != nil {
			t.Log(err)
		}
	})
}

// lvBlobStep is one statement of a BLOB scenario transaction. A step with sql
// runs that statement or block, with $T replaced by the table name and :1 bound
// to id. The expected value of the BLOB afterwards (nil = NULL) is blob.
type lvBlobStep struct {
	insert bool
	id     int64
	blob   []byte
	sql    string
}

type lvBlobScenario struct {
	name string
	txn  []lvBlobStep
}

// lvBlobScenarios are the BLOB scenarios that run through the live pipeline.
// The others are recorded in logminer/testdata/lob_scenarios.
func lvBlobScenarios() []lvBlobScenario {
	var (
		big4 = lvBlob(4, 20000)
		loc  = `DECLARE l BLOB; BEGIN SELECT blobcol INTO l FROM $T WHERE id = :1 FOR UPDATE; `
	)
	return []lvBlobScenario{
		{"insert large then patch at offset 1", []lvBlobStep{{insert: true, id: 4, blob: big4}, {id: 4, sql: loc + `DBMS_LOB.WRITE(l, 2, 1, HEXTORAW('FFFE')); END;`, blob: append([]byte{0xff, 0xfe}, big4[2:]...)}}},
	}
}

// runBLOBValuesVariant runs the BLOB scenarios, each in its own transaction,
// and checks that the BLOB in the last message delivered for each id equals
// what the database holds.
func runBLOBValuesVariant(t *testing.T, connStr string, db *oracledbtest.TestDB, v lvVariant) {
	ctx := t.Context()
	full := db.Schema + "." + v.table
	t.Logf("Given: BLOB table %s (%s) and a running LOB-enabled CDC pipeline", full, v.name)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, full,
		"CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, tag VARCHAR2(32), blobcol BLOB)"+v.ddl))

	type delivery struct {
		blob []byte // nil = NULL
	}
	var (
		mu     sync.Mutex
		events = map[int64][]delivery{}
	)
	consume := func(_ context.Context, mb service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if !assert.NoError(t, err) {
				continue
			}
			var row map[string]any
			if !assert.NoError(t, json.Unmarshal(b, &row)) {
				continue
			}
			var id int64 = -1
			var d delivery
			for k, val := range row {
				switch strings.ToUpper(k) {
				case "ID":
					id = lvID(val)
				case "BLOBCOL":
					if str, ok := val.(string); ok {
						raw, err := base64.StdEncoding.DecodeString(str)
						assert.NoError(t, err)
						d.blob = append([]byte{}, raw...)
					}
				}
			}
			events[id] = append(events[id], d)
		}
		return nil
	}

	lvStartPipeline(t, connStr, db, v, full, consume)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	t.Logf("When: the BLOB scenario transactions run against %s", full)
	want := map[int64][]byte{}
	for _, sc := range lvBlobScenarios() {
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		for _, st := range sc.txn {
			switch {
			case st.sql != "":
				_, err = tx.ExecContext(ctx, strings.ReplaceAll(st.sql, "$T", full), st.id)
			case st.insert:
				_, err = tx.ExecContext(ctx, "INSERT INTO "+full+" (id, tag, blobcol) VALUES (:1, :2, :3)", st.id, "t", st.blob)
			default:
				_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET blobcol = :1 WHERE id = :2", st.blob, st.id)
			}
			require.NoError(t, err)
			want[st.id] = st.blob
		}
		require.NoError(t, tx.Commit())
	}

	t.Log("Then: the database holds the expected BLOB values")
	// Check the expected values against the database.
	for id, w := range want {
		var held []byte
		require.NoError(t, db.QueryRowContext(ctx, "SELECT blobcol FROM "+full+" WHERE id = :1", id).Scan(&held), "id %d", id)
		if w == nil {
			assert.Nilf(t, held, "id %d: the database holds a BLOB where the test expects NULL", id)
		} else {
			assert.Truef(t, bytes.Equal(w, held), "id %d: the database holds %d bytes, the test expects %d", id, len(held), len(w))
		}
	}

	last := func(id int64) ([]byte, bool) {
		if evs := events[id]; len(evs) > 0 {
			return evs[len(evs)-1].blob, true
		}
		return nil, false
	}
	same := func(w, g []byte) bool { return (w == nil) == (g == nil) && bytes.Equal(w, g) }
	converged := func() bool {
		mu.Lock()
		defer mu.Unlock()
		for id, w := range want {
			if g, seen := last(id); !seen || !same(w, g) {
				return false
			}
		}
		return true
	}
	t.Log("Then: the last delivered BLOB of every id converges to the expected value")
	if assert.Eventually(t, converged, 90*time.Second, 200*time.Millisecond, "not every row reached its expected value") {
		time.Sleep(3 * time.Second)
	}

	mu.Lock()
	defer mu.Unlock()
	t.Log("Then: each BLOB scenario delivered its expected value")
	for _, sc := range lvBlobScenarios() {
		t.Run(sc.name, func(t *testing.T) {
			id := sc.txn[0].id
			require.NotEmpty(t, events[id], "id %d never delivered", id)
			g, _ := last(id)
			w := want[id]
			if !same(w, g) {
				assert.Failf(t, "wrong BLOB value", "id %d (%d events): want nil=%v len=%d, got nil=%v len=%d", id, len(events[id]), w == nil, len(w), g == nil, len(g))
			}
		})
	}
}

func runLOBValuesVariant(t *testing.T, connStr string, db *oracledbtest.TestDB, v lvVariant) {
	ctx := t.Context()
	full := db.Schema + "." + v.table
	t.Logf("Given: CLOB table %s (%s) and a running LOB-enabled CDC pipeline", full, v.name)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, full,
		"CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, tag VARCHAR2(32), clobcol CLOB, n1 VARCHAR2(8), n2 VARCHAR2(8), n3 VARCHAR2(8), n4 VARCHAR2(8)"+v.cols+")"+v.ddl))

	var (
		mu     sync.Mutex
		events = map[int64][]lvEvent{}
		seq    int
	)
	scenarios := lvScenariosFor(v)
	consume := func(_ context.Context, mb service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if !assert.NoError(t, err) {
				continue
			}
			var row map[string]any
			if !assert.NoError(t, json.Unmarshal(b, &row)) {
				continue
			}
			var id int64 = -1
			var clob *string
			var hasClob bool
			var tag string
			for k, val := range row {
				switch strings.ToUpper(k) {
				case "TAG":
					tag, _ = val.(string)
				case "ID":
					id = lvID(val)
				case "CLOBCOL":
					hasClob = true
					if s, ok := val.(string); ok {
						clob = &s
					}
				}
			}
			op, _ := msg.MetaGet("operation")
			// An UPDATE that only changes TAG does not touch the CLOB: its
			// CLOBCOL:null is the batcher's padding of absent columns. Only such
			// UPDATEs set these tags, so no real "SET clobcol = NULL" is mistaken
			// for padding.
			if op == "update" && (tag == "" || slices.Contains([]string{"t2", "a", "b", "m", "i"}, tag)) && clob == nil {
				hasClob = false
			}
			// Generated scenarios never set a CLOB to NULL, so a CLOBCOL:null in an
			// UPDATE of theirs is padding (a key move, a TAG change).
			if op == "update" && clob == nil && lvGenerated(id) {
				hasClob = false
			}
			seq++
			events[id] = append(events[id], lvEvent{seq, op, clob, hasClob})
		}
		return nil
	}

	lvStartPipeline(t, connStr, db, v, full, consume)

	// One connection, strictly sequential transactions.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	t.Logf("When: the CLOB scenario transactions run against %s", full)
	// want is the CLOB every surviving row ends with; deleted holds the ids of
	// deleted rows, which must end with a delete event.
	want := map[int64]*string{}
	deleted := map[int64]bool{}
	// A key-change UPDATE carries no CLOB. A row inserted and moved in one
	// transaction has its CLOB delivered by its INSERT, the nth of the old id
	// (movedFrom); a moved committed row has it delivered by an UPDATE.
	type lvMoved struct{ id, nth int64 }
	var (
		movedFrom = map[int64]lvMoved{}
		inserts   = map[int64]int64{}
	)
	// untouched holds the ids of rows that moved in a transaction that did not
	// write their CLOB: no message carries it, and the UPDATE of the new key
	// must carry none.
	untouched := map[int64]bool{}
	// relocated holds the ids of rows that moved in a transaction that wrote
	// their CLOB. See verdict.
	relocated := map[int64]bool{}
	prefixID := int64(lvPrefixFirstID)
	for _, sc := range scenarios {
		for _, txn := range sc.txns {
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			insertedHere := map[int64]bool{}
			// clean holds the ids of rows whose CLOB this transaction has not written.
			clean := map[int64]bool{}
			for id := range want {
				clean[id] = true
			}
			moved := map[int64]bool{}
			if v.prefixInsert {
				// An unrelated row, not part of want and never asserted.
				_, err = tx.ExecContext(ctx, "INSERT INTO "+full+" (id, tag, clobcol) VALUES (:1, 'p', :2)", prefixID, *lvClob("pfx", 50))
				require.NoError(t, err)
				prefixID++
			}
			for _, st := range txn {
				var arg any
				if st.clob != nil {
					arg = *st.clob
				}
				switch {
				case st.moveTo != 0:
					_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET id = :1 WHERE id = :2", st.moveTo, st.id)
				case st.sql != "":
					_, err = tx.ExecContext(ctx, strings.ReplaceAll(st.sql, "$T", full), st.id)
				case st.tagOnly:
					_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET tag = :1 WHERE id = :2", "t2", st.id)
				case st.insert:
					var tag any = "t"
					switch {
					case st.tagNull:
						tag = nil
					case st.tag != "":
						tag = st.tag
					}
					cols, lits := "id, tag, clobcol", ":1, :2, :3"
					for _, col := range st.set {
						cols += ", " + col
						lits += ", 'x'"
					}
					_, err = tx.ExecContext(ctx, "INSERT INTO "+full+" ("+cols+") VALUES ("+lits+")", st.id, tag, arg)
				default:
					_, err = tx.ExecContext(ctx, "UPDATE "+full+" SET clobcol = :1 WHERE id = :2", arg, st.id)
				}
				require.NoError(t, err)
				switch {
				case st.moveTo != 0:
					want[st.moveTo] = want[st.id]
					delete(want, st.id)
					// A row inserted in this transaction, even if it has moved
					// before, has its CLOB delivered by that INSERT. Moving onto an
					// id occupies it again, also one a DELETE emptied.
					origin, inserted := movedFrom[st.id]
					if !inserted && insertedHere[st.id] {
						origin, inserted = lvMoved{st.id, inserts[st.id]}, true
					}
					delete(movedFrom, st.id)
					clean[st.moveTo], moved[st.moveTo] = clean[st.id], true
					delete(clean, st.id)
					delete(moved, st.id)
					insertedHere[st.id] = false
					if inserted {
						movedFrom[st.moveTo] = origin
					} else {
						delete(movedFrom, st.moveTo)
					}
					delete(deleted, st.moveTo)
				case st.deleted:
					delete(want, st.id)
					delete(clean, st.id)
					delete(moved, st.id)
					deleted[st.id] = true
				case !st.tagOnly:
					want[st.id] = st.clob
					if !st.noWrite {
						clean[st.id] = false
					}
					// A row inserted again after a delete is a normal row: it
					// is expected in the database, and its last CLOB is checked.
					if st.insert {
						delete(deleted, st.id)
						delete(movedFrom, st.id)
						inserts[st.id]++
						insertedHere[st.id] = true
					}
				}
			}
			require.NoError(t, tx.Commit())
			// The ids this transaction wrote or moved onto.
			for id, c := range clean {
				if !c {
					untouched[id], relocated[id] = false, false
				}
			}
			for id := range moved {
				untouched[id], relocated[id] = clean[id], !clean[id]
			}
		}
	}

	t.Log("Then: the database holds the expected CLOB values")
	// Check the expected values against the database, so that a wrong
	// expectation fails here and not as a wrong delivery.
	for id, w := range want {
		var length sql.NullInt64
		var val sql.NullString
		require.NoError(t, db.QueryRowContext(ctx, "SELECT DBMS_LOB.GETLENGTH(clobcol), clobcol FROM "+full+" WHERE id = :1", id).Scan(&length, &val), "id %d", id)
		var held *string
		if length.Valid {
			held = &val.String
		}
		assert.Emptyf(t, lvDiff(w, held), "id %d: the database holds a different CLOB than the test expects", id)
	}
	for id := range deleted {
		var rows int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+full+" WHERE id = :1", id).Scan(&rows), "id %d", id)
		assert.Zerof(t, rows, "id %d: the row is deleted but the database still holds it", id)
	}

	// Wait until the last CLOB event of every id has the expected value. On a
	// timeout the per-scenario assertions below report what differs.
	lastClob := func(id int64) (got *string, seen bool) {
		for _, e := range events[id] {
			if e.hasClob {
				got, seen = e.clob, true
			}
		}
		return got, seen
	}
	// lastOp is the operation of the last event delivered for id.
	lastOp := func(id int64) string {
		if evs := events[id]; len(evs) > 0 {
			return evs[len(evs)-1].op
		}
		return ""
	}
	// delivered is the CLOB the consumer ends with for id: that of the last
	// message carrying one, or for a row inserted and moved in one transaction,
	// that of its INSERT.
	delivered := func(id int64) (*string, bool) {
		mv, ok := movedFrom[id]
		if !ok {
			return lastClob(id)
		}
		var n int64
		for _, e := range events[mv.id] {
			if e.op != "insert" {
				continue
			}
			if n++; n == mv.nth {
				return e.clob, e.hasClob
			}
		}
		return nil, false
	}
	// verdict is "" when the consumer ends with the expected CLOB for id, and
	// otherwise says what differs. Three kinds of row are judged differently:
	//   - A moved row whose CLOB was not written must end with an UPDATE that
	//     carries no CLOB.
	//   - A moved row of a generated scenario whose CLOB was written is judged
	//     on the last message anywhere in its block that carries its data. Where
	//     that message lands is not checked: a key update names no old key, so
	//     its CLOB may arrive on an id the row left.
	//   - Any other row is judged on delivered.
	verdict := func(id int64) string {
		evs := events[id]
		if untouched[id] {
			switch {
			case len(evs) == 0:
				return "no event delivered for the moved row"
			case evs[len(evs)-1].op != "update" || evs[len(evs)-1].clob != nil:
				return fmt.Sprintf("the CLOB of the row was not written, but its last event is %s with %s", evs[len(evs)-1].op, lvLen(evs[len(evs)-1].clob))
			}
			return ""
		}
		if relocated[id] && lvGenerated(id) && want[id] != nil {
			// The data of a row starts with its unique lvOwner prefix.
			w := *want[id]
			var last *lvEvent
			for bid := id - id%10; bid < id-id%10+lvBlockSlots; bid++ {
				for i, e := range events[bid] {
					if e.clob != nil && lvOwner(*e.clob) == lvOwner(w) && (last == nil || e.seq > last.seq) {
						last = &events[bid][i]
					}
				}
			}
			if last == nil {
				return fmt.Sprintf("the row moved and no message carries its CLOB (data of %q)", lvOwner(w))
			}
			return lvDiff(want[id], last.clob)
		}
		got, seen := delivered(id)
		if !seen {
			return "no CLOB delivered"
		}
		return lvDiff(want[id], got)
	}
	converged := func() bool {
		mu.Lock()
		defer mu.Unlock()
		for id := range want {
			if verdict(id) != "" {
				return false
			}
		}
		for id := range deleted {
			if lastOp(id) != "delete" {
				return false
			}
		}
		return true
	}
	t.Log("Then: the last delivered CLOB of every id converges to the expected value")
	if assert.Eventually(t, converged, time.Duration(lvEnvInt("LV_CONVERGE_SECONDS", 90))*time.Second, 200*time.Millisecond, "not every row reached its expected value") {
		// Let a stray later event, which would make the last value wrong, arrive.
		time.Sleep(3 * time.Second)
	}

	mu.Lock()
	defer mu.Unlock()
	t.Log("Then: each CLOB scenario delivered its expected value")
	dump := os.Getenv("LV_DUMP")
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			// On a failure, or when asked for, log the operations and the events of
			// every id of the scenario.
			defer func() {
				if t.Failed() || (dump != "" && strings.Contains(sc.name, dump)) {
					lvLogScenario(t, sc, events, want, deleted)
				}
			}()
			// Check each id once, whatever the number of its steps, and report
			// every failing id: a scenario may hold many rows.
			checked := map[int64]bool{}
			for _, txn := range sc.txns {
				for _, st := range txn {
					// A step that moves a key also checks the id the row moved to.
					for _, id := range []int64{st.id, st.moveTo} {
						if id == 0 || checked[id] {
							continue
						}
						checked[id] = true
						if _, held := want[id]; !held && !deleted[id] {
							continue // the row moved away and no row holds the id
						}
						evs := events[id]
						if !assert.NotEmptyf(t, evs, "id %d never delivered", id) {
							continue
						}
						if deleted[id] {
							// A deleted row ends with its DELETE, and no CLOB event follows.
							assert.Equalf(t, "delete", lastOp(id), "id %d (%d events): the last event must be the delete", id, len(evs))
							continue
						}
						if d := verdict(id); d != "" {
							assert.Failf(t, "wrong LOB value", "id %d (%d events): %s", id, len(evs), d)
						}
					}
				}
			}
		})
	}
}

// lvDiff describes how got differs from want, or returns "" when they are
// equal. It reports lengths and the first differing index, not the values.
func lvDiff(want, got *string) string {
	switch {
	case want == nil && got == nil:
		return ""
	case want == nil:
		return fmt.Sprintf("want NULL, got len=%d head=%.20q", len(*got), *got)
	case got == nil:
		return fmt.Sprintf("want len=%d head=%.20q, got NULL", len(*want), *want)
	case *want == *got:
		return ""
	}
	w, g := *want, *got
	i := 0
	for i < len(w) && i < len(g) && w[i] == g[i] {
		i++
	}
	tail := func(s string) string { return s[max(0, len(s)-20):] }
	head := func(s string, from int) string { return s[min(from, len(s)):min(from+20, len(s))] }
	return fmt.Sprintf("want len=%d (data of %q), got len=%d (data of %q), first difference at index %d: want [%q] got [%q]; want head=%.20q tail=%q; got head=%.20q tail=%q",
		len(w), lvOwner(w), len(g), lvOwner(g), i, head(w, i), head(g, i), w, tail(w), g, tail(g))
}

// lvLogScenario logs the operations of sc and, for each id it touches, the
// events delivered and the CLOB expected.
func lvLogScenario(t *testing.T, sc lvScenario, events map[int64][]lvEvent, want map[int64]*string, deleted map[int64]bool) {
	t.Helper()
	t.Logf("operations: %s", lvDescribe(sc))
	seen := map[int64]bool{}
	var ids []int64
	for _, txn := range sc.txns {
		for _, st := range txn {
			for _, id := range []int64{st.id, st.moveTo} {
				if id != 0 && !seen[id] {
					seen[id] = true
					ids = append(ids, id)
				}
			}
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		var evs []string
		for _, e := range events[id] {
			c := "-"
			if e.hasClob {
				c = lvLen(e.clob)
				if e.clob != nil {
					c += "(" + lvOwner(*e.clob) + ")"
				}
			}
			evs = append(evs, fmt.Sprintf("#%d %s %s", e.seq, e.op, c))
		}
		exp := "none"
		switch w, held := want[id]; {
		case deleted[id]:
			exp = "deleted"
		case held && w == nil:
			exp = "NULL"
		case held:
			exp = lvLen(w) + "(" + lvOwner(*w) + ")"
		}
		t.Logf("id %s: expected %s; events: %s", lvShortID(id), exp, strings.Join(evs, ", "))
	}
}

// lvOwner returns the unique prefix of a CLOB made by lvClob.
func lvOwner(s string) string {
	o, _, _ := strings.Cut(s[:min(len(s), 24)], "|")
	return o
}
