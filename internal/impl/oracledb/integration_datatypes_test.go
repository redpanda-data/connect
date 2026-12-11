// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/sijms/go-ora/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/schema"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// updateGolden rewrites testdata/schema_golden.json from the precise-mode
// snapshot phase's schema instead of comparing against it. Only use it when an
// intentional change to the emitted schema has been made.
var updateGolden = flag.Bool("update", false, "rewrite testdata/schema_golden.json from the precise-mode snapshot schema instead of comparing")

const schemaGoldenPath = "testdata/schema_golden.json"

// capturedMessage holds a single emitted CDC message decoded for type analysis
// alongside the common schema that travelled with it in metadata.
type capturedMessage struct {
	// body is the JSON payload decoded with UseNumber() so that a bare JSON
	// number surfaces as json.Number and a quoted JSON string surfaces as a Go
	// string — exactly the distinction that the schema_registry_encode Avro
	// path is sensitive to.
	body   map[string]any
	schema schema.Common
	// operation is the message's "operation" metadata ("read" for snapshot
	// rows, "insert"/"update"/"delete" for streamed rows) — used to assert a
	// phase actually exercised the code path it claims to.
	operation string
}

// decodeWithNumber mirrors how benthos parses message bytes downstream (via
// json.Decoder.UseNumber), so we observe the same Go types a downstream
// processor such as schema_registry_encode would see.
func decodeWithNumber(t *testing.T, raw string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	require.NoError(t, dec.Decode(&m), "decoding message body %q", raw)
	return m
}

// numberMode is one run of the data type consistency test: a value for the
// unbounded_number_handling input field (omitted entirely when empty, so the
// default is exercised too) and the number of rows seeded for the snapshot.
type numberMode struct {
	name string
	// field is the unbounded_number_handling value; empty omits the field.
	field string
	// seedRows is the number of rows inserted before launch. Zero means one.
	seedRows int
}

// unboundedColumns are the columns that `replication.NumberToCommon` types
// BigDecimal by default and that unbounded_number_handling: float64 retypes as
// Float64. Pinned by name so a silent change in which columns are affected
// fails the test rather than moving both modes together.
var unboundedColumns = []string{"ID", "NUM_NEG", "NUM_PLAIN", "FLT"}

// unboundedValues holds, per unbounded column, the numeric value Oracle stores
// after the INSERT (index 0) and after the UPDATE (index 1). NUM_NEG is
// NUMBER(5,-2) so Oracle rounds 1234 to 1200 and 8765 to 8800. ID is generated
// and asserted separately.
var unboundedValues = map[string][2]float64{
	"NUM_PLAIN": {12345.678, 100},
	"NUM_NEG":   {1200, 8800},
	"FLT":       {3.5, 9},
}

// TestIntegrationOracleDBCDCDataTypeConsistency verifies that the snapshot
// (sql.Scan) and streaming (LogMiner) paths agree on both the yielded schema
// and the Go type of every column value, and that the value is consistent with
// the schema. In particular decimal columns must surface as canonical string
// values (never a bare JSON number / json.Number), since downstream Avro
// encoding rejects json.Number for string-typed fields.
//
// It runs once with the default unbounded_number_handling (precise) and once
// with float64, where every column that is BigDecimal by default must instead
// be Float64 with numeric values in every phase.
func TestIntegrationOracleDBCDCDataTypeConsistency(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	modes := []numberMode{
		{name: "precise"},
		// Too few rows to be split into chunks; this only checks that each
		// is read exactly once.
		{name: "float64", field: "float64", seedRows: 25},
	}

	var (
		mu      sync.Mutex
		schemas = map[string]map[string]schema.Common{}
	)
	// The group subtest returns only once its parallel children have finished,
	// so the cross-mode comparison below sees both schemas.
	t.Run("modes", func(t *testing.T) {
		for _, mode := range modes {
			t.Run(mode.name, func(t *testing.T) {
				t.Parallel()
				ref := runDataTypeConsistency(t, mode)
				mu.Lock()
				defer mu.Unlock()
				schemas[mode.name] = ref
			})
		}
	})
	if t.Failed() {
		return
	}

	// float64 must differ from precise in exactly the unbounded columns, and
	// there only by BigDecimal becoming a plain optional Float64.
	precise, float64Mode := schemas["precise"], schemas["float64"]
	require.NotEmpty(t, precise)
	require.Len(t, float64Mode, len(precise))
	var bigDecimals []string
	for col, want := range precise {
		if want.Type == schema.BigDecimal {
			bigDecimals = append(bigDecimals, col)
			want = schema.Common{Name: col, Type: schema.Float64, Optional: true}
		}
		assert.Equalf(t, want, float64Mode[col], "float64 mode schema for %q", col)
	}
	assert.ElementsMatch(t, unboundedColumns, bigDecimals, "columns typed BigDecimal in precise mode")
}

// runDataTypeConsistency runs the four-phase consistency check against its own
// schema, table and checkpoint table (so modes are independent and can run in
// parallel) and returns the snapshot's column schema for cross-mode comparison.
func runDataTypeConsistency(t *testing.T, mode numberMode) map[string]schema.Common {
	t.Helper()
	isFloat64 := mode.field == "float64"
	seedRows := max(mode.seedRows, 1)

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	fullTable := db.Schema + ".all_types"
	create := `CREATE TABLE ` + db.Schema + `.all_types (
		id          NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		num_plain   NUMBER,
		num_38      NUMBER(38),
		num_38_0    NUMBER(38,0),
		num_38_2    NUMBER(38,2),
		num_10_2    NUMBER(10,2),
		num_5_0     NUMBER(5,0),
		num_star_2  NUMBER(*,2),
		num_neg     NUMBER(5,-2),
		num_int     INTEGER,
		flt         FLOAT,
		bin_float   BINARY_FLOAT,
		bin_double  BINARY_DOUBLE,
		vc          VARCHAR2(100),
		ch          CHAR(5),
		nvc         NVARCHAR2(100),
		dt          DATE,
		ts          TIMESTAMP,
		ts_tz       TIMESTAMP WITH TIME ZONE,
		ts_ltz      TIMESTAMP WITH LOCAL TIME ZONE,
		ts_9        TIMESTAMP(9),
		ts_frac     TIMESTAMP(6),
		nch         NCHAR(5),
		rw          RAW(16)
	)`
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), fullTable, create))

	// A single literal INSERT so we control exactly what Oracle stores and what
	// LogMiner SQL_REDO reports. Used once before launch (snapshot) and once
	// after launch (streaming).
	insertSQL := `INSERT INTO ` + db.Schema + `.all_types
		(num_plain, num_38, num_38_0, num_38_2, num_10_2, num_5_0, num_star_2, num_neg, num_int, flt, bin_float, bin_double, vc, ch, nvc, dt, ts, ts_tz, ts_ltz, ts_9, ts_frac, nch, rw)
		VALUES (
			12345.678,
			123456789012345678901234567890,
			678,
			12.34,
			56.78,
			42,
			78.91,
			1234,
			99,
			3.5,
			1.5,
			2.5,
			'hello', 'abc', 'world',
			TO_DATE('2024-01-15','YYYY-MM-DD'),
			TO_TIMESTAMP('2024-01-15 10:30:00','YYYY-MM-DD HH24:MI:SS'),
			TO_TIMESTAMP_TZ('2024-01-15 10:30:00.000000 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'),
			TO_TIMESTAMP_TZ('2024-01-15 10:30:00.000000 +05:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'),
			TO_TIMESTAMP('2024-01-15 10:30:00.123456789','YYYY-MM-DD HH24:MI:SS.FF9'),
			TO_TIMESTAMP('2024-01-15 10:30:00.123456','YYYY-MM-DD HH24:MI:SS.FF6'),
			N'nch',
			HEXTORAW('48656C6C6F')
		)`

	// An UPDATE whose SET clause assigns bare numeric literals (including
	// integer-valued assignments to fractional decimal columns and negatives).
	// UPDATE SET redo is the path most likely to surface bare numerics that the
	// streaming converter turns into int64/json.Number.
	updateSQL := `UPDATE ` + db.Schema + `.all_types SET
		num_plain  = 100,
		num_38     = 200,
		num_38_0   = 300,
		num_38_2   = 5,
		num_10_2   = -7,
		num_5_0    = -42,
		num_star_2 = 3,
		num_neg    = 8765,
		num_int    = 0,
		flt        = 9,
		vc         = 'updated'`

	// Seed the snapshot rows.
	for range seedRows {
		db.MustExec(insertSQL)
	}

	// The generated IDs the snapshot must return, each exactly once.
	var seededIDs []float64
	{
		rows, err := db.QueryContext(t.Context(), `SELECT id FROM `+fullTable+` ORDER BY id`)
		require.NoError(t, err)
		for rows.Next() {
			var id float64
			require.NoError(t, rows.Scan(&id))
			seededIDs = append(seededIDs, id)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Len(t, seededIDs, seedRows)
	}

	var (
		mu       sync.Mutex
		captured []capturedMessage
		readIDs  []json.Number
		stream   *service.Stream
	)

	collect := func(_ context.Context, mb service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, msg := range mb {
			b, aErr := msg.AsBytes()
			assert.NoError(t, aErr)
			op, _ := msg.MetaGet("operation")
			body := decodeWithNumber(t, string(b))
			if op == "read" {
				// Tracked apart from captured, which phase waits drain. ID is
				// a string in precise mode (BigDecimal), a number in float64.
				switch id := body["ID"].(type) {
				case json.Number:
					readIDs = append(readIDs, id)
				case string:
					readIDs = append(readIDs, json.Number(id))
				default:
					assert.Failf(t, "snapshot ID", "unexpected type %T", id)
				}
			}
			captured = append(captured, capturedMessage{
				body:      body,
				schema:    oracledbtest.ExtractSchema(t, msg),
				operation: op,
			})
		}
		return nil
	}

	// waitForOperation drains captured messages until one with the wanted
	// operation arrives, discarding others (checkpointing is at-least-once, so
	// a restarted stream may redeliver earlier events first). Capturing an
	// operation in forbidden fails immediately: each phase must prove it
	// exercised the code path it claims to — e.g. the post-restart leg forbids
	// "read", because a re-run snapshot would make it silently re-test the
	// snapshot-seeded path instead of the catalog-derived one.
	waitForOperation := func(want string, forbidden ...string) capturedMessage {
		t.Helper()
		var (
			msg   capturedMessage
			badOp string
		)
		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			for len(captured) > 0 {
				m := captured[0]
				captured = captured[1:]
				if slices.Contains(forbidden, m.operation) {
					badOp = m.operation
					return true
				}
				if m.operation == want {
					msg = m
					captured = nil
					return true
				}
			}
			return false
		}, time.Minute*5, time.Second, "waiting for a %q message", want)
		require.Emptyf(t, badOp, "captured forbidden operation %q while waiting for %q", badOp, want)
		return msg
	}

	cfg := `
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_max_batch_size: 10
` + unboundedNumberField(mode) + `  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["` + db.Schema + `.ALL_TYPES"]`

	stream = oracledbtest.StartPipelineWithLogLevel(t, fmt.Sprintf(cfg, connStr), "WARN", collect)

	// Capture one message per phase: snapshot read, streaming INSERT, streaming
	// UPDATE — each pinned to its operation so a duplicate delivery of an
	// earlier event can't silently substitute for the phase under test.
	phases := map[string]capturedMessage{}
	phases["snapshot"] = waitForOperation("read")

	// Every seeded row must be read exactly once, whatever the ID type: in
	// float64 mode the primary key is emitted as a float64.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(readIDs) >= seedRows
	}, time.Minute*5, time.Second, "waiting for %d snapshot rows", seedRows)

	db.MustExec(insertSQL)
	phases["stream-insert"] = waitForOperation("insert")

	db.MustExec(updateSQL)
	phases["stream-update"] = waitForOperation("update")

	require.NoError(t, stream.StopWithin(time.Second*10))

	mu.Lock()
	var gotIDs []float64
	for _, id := range readIDs {
		f, err := id.Float64()
		require.NoErrorf(t, err, "snapshot ID %q is not numeric", id)
		gotIDs = append(gotIDs, f)
	}
	mu.Unlock()
	sort.Float64s(gotIDs)
	require.Equal(t, seededIDs, gotIDs, "snapshot must return each seeded row exactly once")

	// Restart leg: rebuild an identical stream, which resumes from the
	// persisted SCN checkpoint and therefore SKIPS the snapshot. With no
	// snapshot to seed the schema cache from driver column metadata, every
	// message now carries the schema derived from ALL_TAB_COLUMNS — exactly
	// what happens on a real connector restart. A divergence between the two
	// schema sources (e.g. catalog "TIMESTAMP(6)" vs driver "TimeStampDTY")
	// only surfaces on this leg: within a single process lifetime streaming
	// reuses the snapshot-seeded schema and the catalog mapping never appears
	// in any published message.
	mu.Lock()
	captured = nil
	mu.Unlock()

	stream = oracledbtest.StartPipelineWithLogLevel(t, fmt.Sprintf(cfg, connStr), "WARN", collect)

	// The post-restart phase must capture the fresh INSERT and must never see
	// a snapshot read: if the checkpoint wasn't persisted or resumed, the
	// second stream re-runs the snapshot and this leg silently degrades into a
	// duplicate of the snapshot phase — passing every schema assertion below
	// without exercising the catalog-derived schema path it exists to cover.
	// Redelivered streaming events (at-least-once) are drained and discarded.
	db.MustExec(insertSQL)
	phases["stream-post-restart"] = waitForOperation("insert", "read")

	require.NoError(t, stream.StopWithin(time.Second*10))

	phaseNames := []string{"snapshot", "stream-insert", "stream-update", "stream-post-restart"}

	// Use the snapshot schema as the reference for column types; assert all
	// phases that carry a schema agree with it.
	refSchema := childSchemaMap(phases["snapshot"].schema)
	require.NotEmpty(t, refSchema, "snapshot message carried no schema")

	// Gather the union of columns observed across every phase.
	cols := map[string]struct{}{}
	for _, p := range phaseNames {
		for k := range phases[p].body {
			cols[k] = struct{}{}
		}
	}
	sortedCols := make([]string, 0, len(cols))
	for k := range cols {
		sortedCols = append(sortedCols, k)
	}
	sort.Strings(sortedCols)

	// Diagnostic table: value Go type per column per phase.
	{
		var b strings.Builder
		fmt.Fprintf(&b, "%-14s | %-12s", "COLUMN", "schema")
		for _, p := range phaseNames {
			fmt.Fprintf(&b, " | %-18s", p)
		}
		t.Log(b.String())
	}
	for _, col := range sortedCols {
		var b strings.Builder
		fmt.Fprintf(&b, "%-14s | %-14s", col, describeColumnSchema(refSchema[col]))
		for _, p := range phaseNames {
			v, ok := phases[p].body[col]
			if !ok {
				fmt.Fprintf(&b, " | %-18s", "(absent)")
				continue
			}
			fmt.Fprintf(&b, " | %-18s", fmt.Sprintf("%T", v))
		}
		t.Log(b.String())
	}

	// Which columns are unbounded is pinned by name, and the mode decides their
	// type: BigDecimal by default, Float64 under float64. In float64 mode no
	// BigDecimal may remain in ANY phase's schema.
	wantUnboundedType := schema.BigDecimal
	if isFloat64 {
		wantUnboundedType = schema.Float64
	}
	if isFloat64 {
		for _, p := range phaseNames {
			for col, c := range childSchemaMap(phases[p].schema) {
				assert.NotEqualf(t, schema.BigDecimal, c.Type, "BigDecimal column %q in phase %q under float64", col, p)
			}
		}
	} else {
		var bigDecimals []string
		for col, c := range refSchema {
			if c.Type == schema.BigDecimal {
				bigDecimals = append(bigDecimals, col)
			}
		}
		assert.ElementsMatch(t, unboundedColumns, bigDecimals, "columns typed BigDecimal in precise mode")
	}
	for _, col := range unboundedColumns {
		assert.Equalf(t, schema.Common{Name: col, Type: wantUnboundedType, Optional: true}, refSchema[col],
			"unbounded column %q schema (a Float64 child must be optional with no Logical)", col)
	}

	// The golden pins the absolute emitted schema of the default (precise)
	// mode; float64 mode's schema is pinned relative to it by the caller.
	var golden map[string]string
	if !isFloat64 {
		if *updateGolden {
			writeSchemaGolden(t, refSchema)
		}
		golden = loadSchemaGolden(t)
	}

	// The per-column check below only visits published columns, so a golden
	// column that drops out of a phase's schema must be caught here.
	for _, p := range phaseNames {
		published := childSchemaMap(phases[p].schema)
		for col := range golden {
			_, ok := published[col]
			assert.Truef(t, ok, "golden column %q is missing from the schema published in phase %q", col, p)
		}
	}

	for _, col := range sortedCols {
		t.Run(col, func(t *testing.T) {
			if golden != nil {
				for _, p := range phaseNames {
					got, ok := childSchemaMap(phases[p].schema)[col]
					if !ok {
						continue
					}
					want, ok := golden[col]
					if !assert.Truef(t, ok, "column %q (phase %q) has no entry in %s", col, p, schemaGoldenPath) {
						continue
					}
					assert.Equalf(t, want, schemaGoldenJSON(t, got),
						"emitted schema for column %q changed in phase %q. This alters the schema that "+
							"schema_registry_encode registers. If intended, rerun with -update and describe "+
							"the change as an upgrade note in the commit message and PR description", col, p)
				}
			}

			// The FULL column schema — type, optionality, and logical decimal
			// precision/scale — must agree across all phases that carry one.
			// Comparing only the CommonType would let a Decimal(38,2) vs
			// Decimal(22,2) flip between the snapshot-seeded and
			// catalog-derived paths pass unnoticed, even though Avro decimal
			// precision/scale are part of the type and such a flip is exactly
			// the Schema Registry incompatibility this test exists to catch.
			for _, p := range phaseNames {
				ps := childSchemaMap(phases[p].schema)
				if len(ps) == 0 {
					continue
				}
				assert.Equalf(t, refSchema[col], ps[col],
					"schema for %q in phase %q differs from snapshot", col, p)
			}

			// Establish the reference Go type from the snapshot value, then
			// require every other phase to match it (NULLs excepted).
			refVal, refOK := phases["snapshot"].body[col]
			refType := fmt.Sprintf("%T", refVal)
			for _, p := range phaseNames {
				v, ok := phases[p].body[col]
				if !ok || v == nil || !refOK || refVal == nil {
					continue
				}
				assert.Equalf(t, refType, fmt.Sprintf("%T", v),
					"value Go type for %q in phase %q (%v) differs from snapshot (%v)",
					col, p, v, refVal)
			}

			// Decimal / BigDecimal columns must be canonical strings — never a
			// bare JSON number (json.Number) — in EVERY phase. This is the bug
			// under test: a leaked json.Number breaks downstream Avro encoding
			// into string-typed fields.
			if ct := refSchema[col].Type; ct == schema.Decimal || ct == schema.BigDecimal {
				for _, p := range phaseNames {
					v, ok := phases[p].body[col]
					if !ok || v == nil {
						continue
					}
					_, isStr := v.(string)
					assert.Truef(t, isStr, "decimal column %q in phase %q is %T, want string", col, p, v)
				}
			}

			// Under float64 the unbounded columns are numbers, not strings, in
			// EVERY phase, and carry the value Oracle actually stored.
			if isFloat64 && slices.Contains(unboundedColumns, col) {
				for _, p := range phaseNames {
					v, ok := phases[p].body[col]
					if !assert.Truef(t, ok && v != nil, "unbounded column %q missing or NULL in phase %q", col, p) {
						continue
					}
					n, isNum := v.(json.Number)
					if !assert.Truef(t, isNum, "unbounded column %q in phase %q is %T (%v), want json.Number", col, p, v, v) {
						continue
					}
					f, err := n.Float64()
					require.NoErrorf(t, err, "column %q in phase %q: %q", col, p, n)
					if col == "ID" {
						// A generated identity: a positive integer.
						assert.Truef(t, f > 0 && f == math.Trunc(f), "ID in phase %q is %v, want a positive integer", p, n)
						continue
					}
					want, known := unboundedValues[col]
					require.Truef(t, known, "no expected values for unbounded column %q", col)
					idx := 0
					if p == "stream-update" {
						idx = 1
					}
					assert.Equalf(t, want[idx], f, "column %q in phase %q (%v)", col, p, n)
				}
			}

			// Timestamp columns must render as RFC 3339 in EVERY phase.
			// Matching Go types (%T == string) alone would let the streaming
			// coercion leave a raw redo rendering ("2024-01-15 10:30:00") in
			// place, which downstream Avro timestamp encoding rejects.
			if refSchema[col].Type == schema.Timestamp {
				for _, p := range phaseNames {
					v, ok := phases[p].body[col]
					if !ok || v == nil {
						continue
					}
					s, isStr := v.(string)
					if assert.Truef(t, isStr, "timestamp column %q in phase %q is %T, want string", col, p, v) {
						_, perr := time.Parse(time.RFC3339, s)
						assert.NoErrorf(t, perr, "timestamp column %q in phase %q is not RFC 3339: %q", col, p, s)
					}
				}
			}

			// The streamed value comes from an offset-less TO_TIMESTAMP_TZ rendered
			// in the session zone (UTC), not from the insert's +05:00 offset.
			if col == "TS_LTZ" {
				for _, p := range phaseNames {
					assert.Equalf(t, "2024-01-15T05:30:00Z", phases[p].body[col],
						"ts_ltz in phase %q not normalised to UTC", p)
				}
			}

			// The schema declares microseconds, but the published value keeps all
			// nine digits in every phase.
			if col == "TS_9" {
				for _, p := range phaseNames {
					assert.Equalf(t, "2024-01-15T10:30:00.123456789Z", phases[p].body[col],
						"ts_9 in phase %q lost fractional seconds", p)
				}
			}

			// Checks the snapshot/LogMiner parse path, not the Avro micros fix,
			// which the golden unit pins.
			if col == "TS_FRAC" {
				for _, p := range phaseNames {
					assert.Equalf(t, "2024-01-15T10:30:00.123456Z", phases[p].body[col],
						"ts_frac in phase %q lost fractional seconds", p)
				}
			}
		})
	}
	return refSchema
}

// unboundedNumberField renders the unbounded_number_handling config line for a
// mode, or nothing so the field's default is exercised.
func unboundedNumberField(mode numberMode) string {
	if mode.field == "" {
		return ""
	}
	return "  unbounded_number_handling: " + mode.field + "\n"
}

// childSchemaMap indexes a record schema's children by name, keeping the FULL
// schema.Common per column (type, optionality, logical decimal
// precision/scale) so cross-phase comparisons catch flips in any of them —
// not just in the CommonType.
func childSchemaMap(c schema.Common) map[string]schema.Common {
	out := map[string]schema.Common{}
	for i := range c.Children {
		out[c.Children[i].Name] = c.Children[i]
	}
	return out
}

// describeColumnSchema renders a column schema for the diagnostic table,
// including decimal precision/scale when present (e.g. "DECIMAL(38,2)").
func describeColumnSchema(c schema.Common) string {
	if c.Logical != nil && c.Logical.Decimal != nil {
		return fmt.Sprintf("%s(%d,%d)", c.Type.String(), c.Logical.Decimal.Precision, c.Logical.Decimal.Scale)
	}
	return c.Type.String()
}

// schemaGoldenJSON renders a column schema as canonical JSON via ToAny(),
// dropping the derived "fingerprint" key (recursively) to keep diffs quiet.
// Decimal precision/scale and timestamp unit/adjust_to_utc are included.
func schemaGoldenJSON(t *testing.T, c schema.Common) string {
	t.Helper()
	b, err := json.MarshalIndent(stripFingerprint(c.ToAny()), "", "  ")
	require.NoError(t, err)
	return string(b)
}

func stripFingerprint(v any) any {
	switch m := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(m))
		for k, e := range m {
			if k == "fingerprint" {
				continue
			}
			out[k] = stripFingerprint(e)
		}
		return out
	case []any:
		out := make([]any, len(m))
		for i, e := range m {
			out[i] = stripFingerprint(e)
		}
		return out
	}
	return v
}

func writeSchemaGolden(t *testing.T, cols map[string]schema.Common) {
	t.Helper()
	out := make(map[string]json.RawMessage, len(cols))
	for name, c := range cols {
		out[name] = json.RawMessage(schemaGoldenJSON(t, c))
	}
	b, err := json.MarshalIndent(out, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(schemaGoldenPath), 0o755))
	require.NoError(t, os.WriteFile(schemaGoldenPath, append(b, '\n'), 0o644))
	t.Logf("rewrote %s", schemaGoldenPath)
}

// loadSchemaGolden returns the golden per-column schemas, re-indented to the
// same canonical form as schemaGoldenJSON.
func loadSchemaGolden(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(schemaGoldenPath)
	require.NoError(t, err, "reading golden schema; generate it with -update")
	var raw map[string]any
	require.NoError(t, json.Unmarshal(b, &raw))
	out := make(map[string]string, len(raw))
	for name, v := range raw {
		nb, err := json.MarshalIndent(v, "", "  ")
		require.NoError(t, err)
		out[name] = string(nb)
	}
	return out
}
