// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// lockRows serves fixed rows.
type lockRows struct {
	cols int
	rows [][]driver.Value
}

func (r *lockRows) Columns() []string { return make([]string, r.cols) }
func (*lockRows) Close() error        { return nil }
func (r *lockRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

// lockDB is what the database answers to the queries of a lock check. S.T is
// the captured table.
type lockDB struct {
	// scns has INST_ID and CURRENT_SCN for each row of GV$DATABASE.
	scns [][]driver.Value
	// serial has the ID and INST_ID of the transactions of GV$TRANSACTION with
	// PTX = 'NO'.
	serial    [][]driver.Value
	locks     [][]driver.Value
	multinode int64 // the global transactions that can span instances
	role      string
	conID     string
	disabled  [][]driver.Value
	// failOn makes the query that contains it fail with err.
	failOn string
	err    error
}

// The object IDs of the locks. objUnknown has no row in DBA_OBJECTS.
const (
	objCaptured = int64(iota + 1)
	objOther
	objSameName
	objUnknown
)

// newLockDB returns a database where xidT and xidU are open and hold the given
// locks, and where the locks can be trusted.
func newLockDB(locks ...[]driver.Value) lockDB {
	return lockDB{
		scns:   [][]driver.Value{{int64(1), int64(100)}},
		serial: [][]driver.Value{{xidT, int64(1)}, {xidU, int64(1)}},
		locks:  locks, role: "PRIMARY", conID: "0",
	}
}

func (d lockDB) query(query string) (driver.Rows, error) {
	if d.err != nil && strings.Contains(query, d.failOn) {
		return nil, d.err
	}
	switch {
	case strings.Contains(query, "FROM GV$DATABASE"):
		return &lockRows{cols: 2, rows: d.scns}, nil
	case strings.Contains(query, "GV$TRANSACTION"):
		return &lockRows{cols: 2, rows: d.serial}, nil
	case strings.Contains(query, "GV$LOCKED_OBJECT"):
		return &lockRows{cols: 2, rows: d.locks}, nil
	case strings.Contains(query, "DBA_OBJECTS"):
		return &lockRows{cols: 3, rows: [][]driver.Value{{objCaptured, "S", "T"}, {objOther, "S", "OTHER"}, {objSameName, "S2", "T"}}}, nil
	case strings.Contains(query, "(OWNER = 'S' AND TABLE_NAME = 'T')"):
		return &lockRows{cols: 2, rows: d.disabled}, nil
	case strings.Contains(query, "DATABASE_ROLE"):
		return &lockRows{cols: 3, rows: [][]driver.Value{{d.multinode, d.role, d.conID}}}, nil
	}
	return nil, errors.New("unexpected query: " + query)
}

func newTestLockFilter(t *testing.T, pdbName string, d lockDB) (*lockFilter, *fakeConn, *logRecorder) {
	t.Helper()
	db, fc := newFakeSQLDB(t, nil)
	fc.lockRows = d.query
	logs := &logRecorder{}
	f := newLockFilter(db, pdbName, []replication.UserTable{{Schema: "S", Name: "T"}}, logs.logger())
	t.Cleanup(f.close)
	return f, fc, logs
}

func TestLockCheckClears(t *testing.T) {
	tests := []struct {
		name  string
		locks [][]driver.Value
		want  []sqlredo.TransactionID
	}{
		{
			name:  "lock on another table",
			locks: [][]driver.Value{{xidT, objOther}},
			want:  []sqlredo.TransactionID{xidT},
		},
		{
			name:  "table of the same name in another schema",
			locks: [][]driver.Value{{xidT, objSameName}},
			want:  []sqlredo.TransactionID{xidT},
		},
		{
			name:  "lock on a captured table, before or after another lock",
			locks: [][]driver.Value{{xidT, objOther}, {xidT, objCaptured}, {xidU, objCaptured}, {xidU, objOther}},
		},
		{
			name:  "one lock on an object without a name",
			locks: [][]driver.Value{{xidT, objOther}, {xidT, objUnknown}, {xidU, objOther}},
			want:  []sqlredo.TransactionID{xidU},
		},
		{
			name:  "transaction that is parallel, or started after the transactions were read",
			locks: [][]driver.Value{{"9.9.9", objOther}},
		},
		{
			name: "transactions without a lock",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, _, _ := newTestLockFilter(t, "", newLockDB(test.locks...))
			c, err := f.check(t.Context())
			require.NoError(t, err)
			assert.Equal(t, uint64(100), c.scn)
			assert.Equal(t, test.want, c.clear)
		})
	}
}

// TestLockCheckOnRAC covers two instances. xidT runs on instance 1 and xidU on
// instance 2, and each one only locks another table. A transaction can only be
// cleared if its own instance returned an SCN. The SCN of the check is the
// lowest one, because the position is compared with changes of all instances.
func TestLockCheckOnRAC(t *testing.T) {
	tests := []struct {
		name    string
		scns    [][]driver.Value
		wantSCN uint64
		want    []sqlredo.TransactionID
	}{
		{
			name:    "instance 1 is behind",
			scns:    [][]driver.Value{{int64(1), int64(90)}, {int64(2), int64(100)}},
			wantSCN: 90, want: []sqlredo.TransactionID{xidT, xidU},
		},
		{
			name:    "instance 2 is behind",
			scns:    [][]driver.Value{{int64(1), int64(100)}, {int64(2), int64(90)}},
			wantSCN: 90, want: []sqlredo.TransactionID{xidT, xidU},
		},
		{
			name:    "instance 2 is starting",
			scns:    [][]driver.Value{{int64(1), int64(100)}, {int64(2), nil}},
			wantSCN: 100, want: []sqlredo.TransactionID{xidT},
		},
		{
			name:    "the PDB is not open on instance 2",
			scns:    [][]driver.Value{{int64(1), int64(100)}, {int64(2), int64(0)}},
			wantSCN: 100, want: []sqlredo.TransactionID{xidT},
		},
		{
			name:    "instance 2 has no row, as while it goes down",
			scns:    [][]driver.Value{{int64(1), int64(100)}},
			wantSCN: 100, want: []sqlredo.TransactionID{xidT},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			d := newLockDB([]driver.Value{xidT, objOther}, []driver.Value{xidU, objOther})
			d.scns = test.scns
			d.serial = [][]driver.Value{{xidT, int64(1)}, {xidU, int64(2)}}
			f, _, _ := newTestLockFilter(t, "", d)
			c, err := f.check(t.Context())
			require.NoError(t, err)
			assert.Equal(t, test.wantSCN, c.scn)
			assert.ElementsMatch(t, test.want, c.clear)
		})
	}
}

// TestLockCheckClearsNothing covers each case where the locks do not show what
// a transaction changed, or cannot be read. xidT holds a lock on another table
// only, so a check that ignores the case would clear it.
func TestLockCheckClearsNothing(t *testing.T) {
	with := func(change func(*lockDB)) lockDB {
		d := newLockDB([]driver.Value{xidT, objOther})
		change(&d)
		return d
	}
	tests := []struct {
		name    string
		db      lockDB
		wantErr string
	}{
		{
			name:    "table locks disabled for a captured table",
			db:      with(func(d *lockDB) { d.disabled = [][]driver.Value{{"S", "T"}} }),
			wantErr: "table locks are disabled for S.T",
		},
		{
			name:    "global transaction that can span instances",
			db:      with(func(d *lockDB) { d.multinode = 1 }),
			wantErr: "more than one branch",
		},
		{
			name:    "no instance has an SCN",
			db:      with(func(d *lockDB) { d.scns = [][]driver.Value{{int64(1), nil}, {int64(2), int64(0)}} }),
			wantErr: "no instance returned a CURRENT_SCN",
		},
		{
			name:    "standby",
			db:      with(func(d *lockDB) { d.role = "PHYSICAL STANDBY" }),
			wantErr: "PHYSICAL STANDBY",
		},
		{
			name:    "root container",
			db:      with(func(d *lockDB) { d.conID = "1" }),
			wantErr: "pdb_name is not set",
		},
		{
			name: "missing grant",
			db: with(func(d *lockDB) {
				d.failOn, d.err = "DBA_TABLES", &goora.OracleError{ErrCode: errCodeTableOrViewMissing, ErrMsg: "ORA-00942"}
			}),
			wantErr: "Grant SELECT_CATALOG_ROLE",
		},
		{
			name:    "the last query fails",
			db:      with(func(d *lockDB) { d.failOn, d.err = "DBA_TABLES", errors.New("boom") }),
			wantErr: "boom",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, _, _ := newTestLockFilter(t, "", test.db)
			c, err := f.check(t.Context())
			require.ErrorContains(t, err, test.wantErr)
			assert.Empty(t, c)
		})
	}
}

func TestLockFilterRun(t *testing.T) {
	const warning = "Table locks are not used"
	good := newLockDB([]driver.Value{xidT, objOther})
	standby := good
	standby.role = "PHYSICAL STANDBY"
	denied := good
	denied.err = &goora.OracleError{ErrCode: errCodeInsufficientPrivileges, ErrMsg: "ORA-01031"}

	// run checks for the given time. dbs answer one check after another.
	run := func(t *testing.T, d time.Duration, dbs ...lockDB) (f *lockFilter, fc *fakeConn, logs *logRecorder) {
		f, fc, logs = newTestLockFilter(t, "PDB1", lockDB{})
		checks := -1
		fc.lockRows = func(query string) (driver.Rows, error) {
			if query == instanceSCNsQuery {
				checks++
			}
			return dbs[checks%len(dbs)].query(query)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); f.run(ctx) }()
		time.Sleep(d)
		cancel()
		<-done
		return f, fc, logs
	}

	tests := []struct {
		name string
		test func(t *testing.T)
	}{
		{
			name: "checks until it is stopped",
			test: func(t *testing.T) {
				f, fc, logs := run(t, 10*lockCheckInterval-1, good)
				assert.Len(t, f.take(), 10, "each check is kept until it is taken")
				assert.Empty(t, f.take(), "each check is taken once")
				assert.Equal(t, 1, fc.count("ALTER SESSION SET CONTAINER = PDB1"), "one session for all checks")
				assert.Empty(t, logs.lines(slog.LevelWarn, ""), "a normal stop is not worth a warning")
			},
		},
		{
			name: "keeps a limited number of checks if the reader does not take them",
			test: func(t *testing.T) {
				f, _, _ := run(t, 2*maxLockChecks*lockCheckInterval, good)
				assert.Len(t, f.take(), maxLockChecks)
			},
		},
		{
			name: "waits longer after an error",
			test: func(t *testing.T) {
				f, fc, logs := run(t, 10*lockCheckRetryInterval-1, standby)
				assert.Empty(t, f.take())
				assert.Equal(t, 10, fc.queryCount(instanceSCNsQuery))
				assert.Len(t, logs.lines(slog.LevelWarn, warning), 1)
			},
		},
		{
			name: "logs a reason that comes and goes once",
			test: func(t *testing.T) {
				_, _, logs := run(t, 10*lockCheckRetryInterval, standby, good)
				assert.Len(t, logs.lines(slog.LevelWarn, warning), 1)
			},
		},
		{
			name: "ends if a view is denied",
			test: func(t *testing.T) {
				_, fc, logs := run(t, 10*lockCheckRetryInterval, denied)
				assert.Equal(t, 1, fc.queryCount(instanceSCNsQuery))
				assert.Len(t, logs.lines(slog.LevelWarn, warning), 1)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { synctest.Test(t, test.test) })
	}
}
