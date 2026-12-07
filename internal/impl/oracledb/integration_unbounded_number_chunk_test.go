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
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/schema"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// TestIntegrationOracleDBCDCUnboundedNumberChunkedSnapshot snapshots tables
// whose primary key is an unbounded NUMBER in several parallel chunks, in both
// unbounded_number_handling modes, and checks every row is read exactly once.
//
// In float64 mode the emitted ID is lossy by design: above 2^53 adjacent ids
// collapse to the same float64. That is not what is under test. The point is
// that chunk range bounds are never routed through float64, so rows next to a
// boundary are neither dropped nor duplicated. Rows are therefore counted by
// ID_TEXT, a lossless VARCHAR2 copy of the id.
func TestIntegrationOracleDBCDCUnboundedNumberChunkedSnapshot(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	// Interpolated chunking needs at least 2*10,000 rows per table.
	const rowsPerTable = 30001
	// big straddles 2^53 (9007199254740992). With ids first..first+30000 and 3
	// chunks the interpolated bounds land on first+10000 and first+20000
	// (9007199254740000 and ...750000, hence odd-adjacent to unrepresentable ids).
	tables := []struct {
		name  string
		first int64
	}{
		{"chunk_small", 1},
		{"chunk_big", 9007199254730001},
	}

	for _, mode := range []string{"precise", "float64"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			isFloat := mode == "float64"

			connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
			var include []string
			for _, tbl := range tables {
				full := db.Schema + "." + tbl.name
				require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), full,
					"CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, amount NUMBER, id_text VARCHAR2(40), note VARCHAR2(20))"))
				db.MustExec(fmt.Sprintf(`INSERT INTO %s (id, amount, id_text, note)
					SELECT %d + LEVEL - 1, MOD(%d + LEVEL - 1, 1000) + 0.5, TO_CHAR(%d + LEVEL - 1), 'n'
					FROM dual CONNECT BY LEVEL <= %d`, full, tbl.first, tbl.first, tbl.first, rowsPerTable))
				// Planning reads NUM_ROWS, so gather statistics.
				db.MustExec(fmt.Sprintf("BEGIN DBMS_STATS.GATHER_TABLE_STATS('%s', '%s'); END;", db.Schema, strings.ToUpper(tbl.name)))
				include = append(include, `"`+strings.ToUpper(full)+`"`)

				// A flashback read too close to CREATE TABLE fails with ORA-01466.
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					var scn uint64
					require.NoError(c, db.QueryRowContext(t.Context(), `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&scn))
					var n int
					require.NoError(c, db.QueryRowContext(t.Context(), fmt.Sprintf("SELECT COUNT(*) FROM %s AS OF SCN %d WHERE ROWNUM = 1", full, scn)).Scan(&n))
				}, 30*time.Second, 500*time.Millisecond)
			}

			var (
				mu      sync.Mutex
				bodies  = map[string][]map[string]any{}
				schemas = map[string]schema.Common{}
				total   int
			)
			consume := func(_ *testing.T, msg *service.Message) {
				b, err := msg.AsBytes()
				assert.NoError(t, err)
				tbl, _ := msg.MetaGet("table_name")
				tbl = strings.ToUpper(tbl)
				mu.Lock()
				defer mu.Unlock()
				bodies[tbl] = append(bodies[tbl], decodeWithNumber(t, string(b)))
				schemas[tbl] = oracledbtest.ExtractSchema(t, msg)
				total++
			}

			cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: snapshot_only
  snapshot_max_batch_size: 100
  max_parallel_snapshot_tables: 3
  unbounded_number_handling: ` + mode + `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: [` + strings.Join(include, ", ") + `]`

			var logBuf oracledbtest.SyncBuffer
			stream := oracledbtest.StartPipelineWithLogger(t, cfg,
				slog.New(slog.NewTextHandler(io.MultiWriter(t.Output(), &logBuf), nil)),
				func(_ context.Context, mb service.MessageBatch) error {
					for _, m := range mb {
						consume(t, m)
					}
					return nil
				})

			want := rowsPerTable * len(tables)
			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return total >= want
			}, 5*time.Minute, time.Second, "waiting for %d snapshot rows", want)
			require.NoError(t, stream.StopWithin(10*time.Second))

			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, want, total, "no row may be delivered more than once")

			chunkLog := regexp.MustCompile(`Launching snapshot of table '([^']+)' split into (\d+) parallel chunks`)
			chunked := map[string]int{}
			for _, m := range chunkLog.FindAllStringSubmatch(logBuf.String(), -1) {
				n, _ := strconv.Atoi(m[2])
				chunked[m[1]] = n
			}

			for _, tbl := range tables {
				t.Run(tbl.name, func(t *testing.T) {
					full := strings.ToUpper(db.Schema + "." + tbl.name)
					// Fails, rather than passes silently, if the table was full-scanned.
					require.Greater(t, chunked[full], 1, "table %s was not split into parallel chunks; log:\n%s", full, logBuf.String())
					t.Logf("%s mode: table %s split into %d parallel chunks", mode, full, chunked[full])

					rows := bodies[strings.ToUpper(tbl.name)]
					require.Len(t, rows, rowsPerTable)

					// Lossless exactly-once check on the VARCHAR2 copy.
					got := make([]int64, 0, len(rows))
					for _, r := range rows {
						s, ok := r["ID_TEXT"].(string)
						require.True(t, ok, "ID_TEXT is %T", r["ID_TEXT"])
						id, err := strconv.ParseInt(s, 10, 64)
						require.NoError(t, err)
						got = append(got, id)

						amount := float64(id%1000) + 0.5
						if isFloat {
							assert.Equal(t, fmt.Sprint(float64(id)), fmt.Sprint(jsonFloat(t, r["ID"])), "ID of %d", id)
							assert.Equal(t, amount, jsonFloat(t, r["AMOUNT"]), "AMOUNT of %d", id)
						} else {
							assert.Equal(t, s, r["ID"], "ID of %d", id)
							assert.Equal(t, strconv.FormatFloat(amount, 'f', 1, 64), r["AMOUNT"], "AMOUNT of %d", id)
						}
					}
					slices.Sort(got)
					wantIDs := make([]int64, rowsPerTable)
					for i := range wantIDs {
						wantIDs[i] = tbl.first + int64(i)
					}
					require.Equal(t, wantIDs, got, "every seeded id must be read exactly once")

					cols := childSchemaMap(schemas[strings.ToUpper(tbl.name)])
					wantType := schema.BigDecimal
					if isFloat {
						wantType = schema.Float64
					}
					for _, c := range []string{"ID", "AMOUNT"} {
						assert.Equal(t, schema.Common{Name: c, Type: wantType, Optional: true}, cols[c], "schema of %s", c)
					}
					assert.Equal(t, schema.String, cols["ID_TEXT"].Type)
				})
			}
		})
	}
}

// jsonFloat parses a decoded JSON number, failing if it is not one.
func jsonFloat(t *testing.T, v any) float64 {
	t.Helper()
	n, ok := v.(json.Number)
	require.Truef(t, ok, "expected a JSON number, got %T (%v)", v, v)
	f, err := n.Float64()
	require.NoError(t, err)
	return f
}
