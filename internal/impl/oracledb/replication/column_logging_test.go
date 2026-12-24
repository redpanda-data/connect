// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication

import (
	"bytes"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	dbaSuppLogQuery   = `SELECT ALL_COLUMN FROM DBA_SUPPLEMENTAL_LOGGING`
	vDatabaseQuery    = `SELECT SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE`
	allLogGroupsQuery = `SELECT COUNT(*) FROM ALL_LOG_GROUPS`
)

func TestDetectColumnLogging(t *testing.T) {
	// Names as LogMiner reports them, which is how the resolver looks them up.
	t1 := UserTable{Schema: "S", Name: "T1"}
	t2 := UserTable{Schema: "S", Name: "T2"}
	tables := []UserTable{t1, t2}

	yes := func(v string) *sqlmock.Rows { return sqlmock.NewRows([]string{"c"}).AddRow(v) }
	count := func(n int) *sqlmock.Rows { return sqlmock.NewRows([]string{"c"}).AddRow(n) }

	tests := []struct {
		name     string
		expect   func(m sqlmock.Sqlmock)
		want     map[string]bool // keyed "SCHEMA.TABLE" as looked up
		wantWarn []string        // tables named in warnings
	}{
		{
			name: "per table groups",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(dbaSuppLogQuery)).WillReturnRows(yes("NO"))
				m.ExpectQuery(regexp.QuoteMeta(allLogGroupsQuery)).WithArgs("S", "T1").WillReturnRows(count(1))
				m.ExpectQuery(regexp.QuoteMeta(allLogGroupsQuery)).WithArgs("S", "T2").WillReturnRows(count(0))
			},
			want:     map[string]bool{"S.T1": true, "S.T2": false, "s.t1": true, "S.t1": true, "s.t2": false, "S.T3": false},
			wantWarn: []string{"S.T2"},
		},
		{
			name: "database level via DBA_SUPPLEMENTAL_LOGGING",
			expect: func(m sqlmock.Sqlmock) {
				// No per-table expectations: an unexpected query errors and the
				// tables would then count as key-only.
				m.ExpectQuery(regexp.QuoteMeta(dbaSuppLogQuery)).WillReturnRows(yes("YES"))
			},
			want: map[string]bool{"S.T1": true, "S.T2": true, "s.t2": true},
		},
		{
			name: "database level via V$DATABASE fallback",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(dbaSuppLogQuery)).WillReturnError(errors.New("ORA-00942: table or view does not exist"))
				m.ExpectQuery(regexp.QuoteMeta(vDatabaseQuery)).WillReturnRows(yes("YES"))
			},
			want: map[string]bool{"S.T1": true, "S.T2": true},
		},
		{
			name: "per table query error is key-only and not warned",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(regexp.QuoteMeta(dbaSuppLogQuery)).WillReturnRows(yes("NO"))
				m.ExpectQuery(regexp.QuoteMeta(allLogGroupsQuery)).WithArgs("S", "T1").WillReturnError(errors.New("ORA-01031: insufficient privileges"))
				m.ExpectQuery(regexp.QuoteMeta(allLogGroupsQuery)).WithArgs("S", "T2").WillReturnRows(count(1))
			},
			want: map[string]bool{"S.T1": false, "S.T2": true},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			test.expect(mock)

			var buf bytes.Buffer
			log := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))

			logging := DetectColumnLogging(t.Context(), db, tables, log)
			logging.Warn(log)

			require.NoError(t, mock.ExpectationsWereMet())
			for key, want := range test.want {
				schema, table, _ := strings.Cut(key, ".")
				assert.Equalf(t, want, logging.AllColumns(schema, table), "AllColumns(%q, %q)", schema, table)
			}

			out := buf.String()
			assert.Equal(t, len(test.wantWarn), strings.Count(out, "level=WARN"), "warnings: %s", out)
			for _, name := range test.wantWarn {
				assert.Contains(t, out, "Table '"+name+"' does not have ALL COLUMNS")
			}
			if len(test.wantWarn) == 0 {
				assert.Empty(t, out)
			}
		})
	}
}
