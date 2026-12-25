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
	"database/sql"
	"fmt"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service/integration"
)

// lockCheckClearedRe matches the log line of a lock check that cleared at least
// one transaction.
var lockCheckClearedRe = regexp.MustCompile(`lock check: cleared=[1-9]`)

// TestIntegrationOracleDBCDCLockCheckRandomised runs random transactions on
// captured and other tables, with savepoints, failed statements, wide rows and
// LOBs, while the connector mines short windows. It applies what is delivered
// to an empty copy of the tables, and compares the copy with the database.
//
// It finds a lost, incomplete or repeated row, and a wrong order of changes to
// one row. It does not find a change that is lost and replaced by a later
// change of the same column, and it says nothing about timings it did not hit.
//
// About half of the transactions change only the other table at first, and stay
// open for longer than a window. The locks clear them, and then they change a
// captured table and end. A reader that ignores this change loses the rows.
//
// The connector delivers a row that ROLLBACK TO SAVEPOINT undid as an INSERT
// and a DELETE that has only NULL columns. So the test knows which rows were
// undone, and expects one such DELETE for each of them that was delivered. The
// undo of an UPDATE has no key either, and the undo of a DELETE of a wide row
// can lack columns, so the test never undoes one of these.
func TestIntegrationOracleDBCDCLockCheckRandomised(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: the long open transactions would hold back the checkpoint of
	// every pipeline in a parallel test.
	const (
		workers  = 6
		duration = 40 * time.Second
	)
	e := newOpenTxnPDBEnv(t)
	e.createWide(t, "")
	e.db.MustExec("CREATE UNIQUE INDEX " + e.db.Schema + ".WIDE_ID ON " + e.db.Schema + ".WIDE (ID)")
	e.db.MustExec("CREATE TABLE " + e.db.Schema + ".OTHER (ID NUMBER PRIMARY KEY)")
	r := e.startWith(t, "CKPT", "HELD", "WIDE", "TICK")

	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	held, wide, other := e.db.Schema+".HELD", e.db.Schema+".WIDE", e.db.Schema+".OTHER"
	stopAt := time.Now().Add(duration)
	var (
		wg       sync.WaitGroup
		undoneMu sync.Mutex
		undone   = map[int64]bool{}
	)
	for w := range workers {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(seed + int64(w)))
			// Each worker has its own rows, so they do not wait for each other.
			ids := (w + 1) * 1_000_000
			next := func() int { ids++; return ids }
			some := func() int { return (w+1)*1_000_000 + 1 + rng.Intn(max(ids-(w+1)*1_000_000, 1)) }
			for time.Now().Before(stopAt) {
				tx, err := e.db.BeginTx(context.Background(), nil)
				if err != nil {
					t.Errorf("begin: %v", err)
					return
				}
				exec := func(q string, args ...any) {
					if _, err := tx.ExecContext(context.Background(), q, args...); err != nil {
						t.Errorf("%s: %v", q, err)
					}
				}
				pause := func() {
					if rng.Intn(3) == 0 {
						time.Sleep(time.Duration(rng.Intn(900)) * time.Millisecond)
					}
				}
				inSavepoint := false
				change := func(captured bool) {
					if !captured {
						exec("INSERT INTO "+other+" VALUES (:1)", next())
						return
					}
					switch rng.Intn(7) {
					case 0:
						exec("INSERT INTO "+held+" VALUES (:1, RPAD(TO_CLOB('c'), :2, 'd'))", next(), 1+rng.Intn(9000))
					case 1:
						exec("INSERT INTO "+held+" VALUES (:1, NULL)", next())
					case 2, 3:
						exec("INSERT INTO "+wide+" VALUES (:1, RPAD('a',3900,'a'), RPAD('b',3900,'b'), RPAD('c',3900,'c'), RPAD('d',3900,'d'), 'e')", next())
					case 4:
						if inSavepoint {
							return
						}
						exec("UPDATE "+wide+" SET E = 'e' || :1 WHERE ID = :2", next(), some())
					case 5:
						if inSavepoint {
							return
						}
						exec("DELETE FROM "+wide+" WHERE ID = :1", some())
					default:
						id := next()
						ids += 5
						exec("INSERT INTO "+wide+" (ID, E) SELECT :1 + LEVEL, 'bulk' FROM DUAL CONNECT BY LEVEL <= 5", id)
					}
				}
				var (
					late     = rng.Intn(2) == 0
					captures = rng.Intn(3) != 0
					steps    = rng.Intn(6)
				)
				change(!late && rng.Intn(4) == 0)
				if late {
					time.Sleep(time.Duration(1000+rng.Intn(3000)) * time.Millisecond)
					change(true)
					captures, steps = true, rng.Intn(3)
				}
				for range steps {
					pause()
					switch rng.Intn(4) {
					case 0:
						exec("SAVEPOINT a")
						first := ids + 1
						inSavepoint = true
						change(rng.Intn(2) == 0)
						inSavepoint = false
						undoneMu.Lock()
						for id := first; id <= ids; id++ {
							undone[int64(id)] = true
						}
						undoneMu.Unlock()
						pause()
						exec("ROLLBACK TO SAVEPOINT a")
					case 1:
						if _, err := tx.ExecContext(context.Background(), "INSERT INTO "+other+" SELECT 1 / (3 - LEVEL) FROM DUAL CONNECT BY LEVEL <= 3"); err == nil {
							t.Error("the statement must fail")
						}
					default:
						change(captures && rng.Intn(2) == 0)
					}
				}
				pause()
				if rng.Intn(6) == 0 {
					err = tx.Rollback()
				} else {
					err = tx.Commit()
				}
				if err != nil {
					t.Errorf("ending a transaction: %v", err)
				}
			}
		})
	}
	wg.Wait()
	e.db.MustExec("INSERT INTO " + e.db.Schema + ".TICK VALUES (1, 'end')")
	require.Eventually(t, func() bool { return len(r.ids("TICK")) == 1 }, time.Minute, 100*time.Millisecond)
	r.stop(t)
	assert.True(t, lockCheckClearedRe.MatchString(r.logs.String()), "the locks cleared a transaction")

	key := func(table string, id int64) string { return fmt.Sprintf("%s/%d", table, id) }
	got := map[string]map[string]string{}
	undos := map[string]int{}
	for i, row := range r.all() {
		k := key(row.table, row.id)
		switch row.op {
		case "insert":
			if !assert.NotContains(t, got, k, "event %d inserts a row again", i) {
				continue
			}
			got[k] = map[string]string{}
		case "delete":
			if row.id == -1 {
				undos[row.table]++
				continue
			}
			assert.Contains(t, got, k, "event %d deletes a row that was not delivered", i)
			delete(got, k)
			continue
		default:
			if !assert.Contains(t, got, k, "event %d is a %s of a row that was not delivered", i, row.op) {
				continue
			}
		}
		for col, v := range row.data {
			if s, ok := v.(string); ok && col != "ID" {
				got[k][col] = s
			}
		}
	}
	want := map[string]map[string]string{}
	for table, cols := range map[string][]string{"HELD": {"DOC"}, "WIDE": {"A", "B", "C", "D", "E"}} {
		func() {
			rows, err := e.db.QueryContext(t.Context(), "SELECT ID, "+strings.Join(cols, ", ")+" FROM "+e.db.Schema+"."+table)
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var id int64
				vals := make([]sql.NullString, len(cols))
				dest := []any{&id}
				for i := range vals {
					dest = append(dest, &vals[i])
				}
				require.NoError(t, rows.Scan(dest...))
				m := map[string]string{}
				for i, v := range vals {
					if v.Valid {
						m[cols[i]] = v.String
					}
				}
				want[key(table, id)] = m
			}
			require.NoError(t, rows.Err())
		}()
	}
	delete(got, key("TICK", 1))
	t.Logf("%d events, %d rows in the database", len(r.all()), len(want))
	assert.Greater(t, len(want), 50)
	var diffs int
	for k := range want {
		if !assert.ObjectsAreEqual(want[k], got[k]) {
			diffs++
			if diffs <= 5 {
				t.Errorf("%s: want %.200v, got %.200v", k, want[k], got[k])
			}
		}
	}
	for k := range got {
		if _, ok := want[k]; ok {
			continue
		}
		table, id, _ := strings.Cut(k, "/")
		n, err := strconv.ParseInt(id, 10, 64)
		require.NoError(t, err)
		undos[table]--
		assert.True(t, undone[n], "%s was delivered and is not in the database", k)
	}
	assert.Equal(t, map[string]int{"HELD": 0, "WIDE": 0}, undos, "one DELETE for each undone row")
	assert.Zero(t, diffs, "rows that differ")
}
