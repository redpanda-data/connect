// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/DATA-DOG/go-sqlmock"
	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildKeysetPageQuery(t *testing.T) {
	const baseTableRef = `"S"."T" AS OF SCN 42`
	tests := []struct {
		name         string
		pk           []string
		lastSeen     map[string]any
		maxInclusive map[string]any
		wantQuery    string
		wantArgs     []any
	}{
		{
			name:      "first page",
			pk:        []string{"ID"},
			wantQuery: `SELECT * FROM "S"."T" AS OF SCN 42 ORDER BY "ID" FETCH FIRST 10 ROWS ONLY`,
		},
		{
			name:      "lower bound only",
			pk:        []string{"ID"},
			lastSeen:  map[string]any{"ID": 5},
			wantQuery: `SELECT * FROM "S"."T" AS OF SCN 42 WHERE (("ID" > :1)) ORDER BY "ID" FETCH FIRST 10 ROWS ONLY`,
			wantArgs:  []any{5},
		},
		{
			name:         "upper bound only",
			pk:           []string{"ID"},
			maxInclusive: map[string]any{"ID": 9},
			wantQuery:    `SELECT * FROM "S"."T" AS OF SCN 42 WHERE (("ID" <= :1)) ORDER BY "ID" FETCH FIRST 10 ROWS ONLY`,
			wantArgs:     []any{9},
		},
		{
			name:         "both bounds",
			pk:           []string{"ID"},
			lastSeen:     map[string]any{"ID": 5},
			maxInclusive: map[string]any{"ID": 9},
			wantQuery:    `SELECT * FROM "S"."T" AS OF SCN 42 WHERE (("ID" > :1)) AND (("ID" <= :2)) ORDER BY "ID" FETCH FIRST 10 ROWS ONLY`,
			wantArgs:     []any{5, 9},
		},
		{
			name:      "composite key lower bound",
			pk:        []string{"A", "B"},
			lastSeen:  map[string]any{"A": 1, "B": 2},
			wantQuery: `SELECT * FROM "S"."T" AS OF SCN 42 WHERE (("A" > :1) OR ("A" = :2 AND "B" > :3)) ORDER BY "A", "B" FETCH FIRST 10 ROWS ONLY`,
			wantArgs:  []any{1, 1, 2},
		},
		{
			name:      "three column composite key lower bound",
			pk:        []string{"A", "B", "C"},
			lastSeen:  map[string]any{"A": 1, "B": 2, "C": 3},
			wantQuery: `SELECT * FROM "S"."T" AS OF SCN 42 WHERE (("A" > :1) OR ("A" = :2 AND "B" > :3) OR ("A" = :4 AND "B" = :5 AND "C" > :6)) ORDER BY "A", "B", "C" FETCH FIRST 10 ROWS ONLY`,
			wantArgs:  []any{1, 1, 2, 1, 2, 3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, args := buildKeysetPageQuery(baseTableRef, tt.pk, tt.lastSeen, tt.maxInclusive, 10)

			assert.Equal(t, tt.wantQuery, query)
			assert.Equal(t, tt.wantArgs, args)
		})
	}
}

func TestIsMissingFlashbackPrivilege(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "insufficient privileges", err: goora.NewOracleError(1031), want: true},
		{name: "missing flashback privilege on 23ai", err: goora.NewOracleError(41900), want: true},
		{name: "wrapped", err: fmt.Errorf("planning chunk ranges: %w", goora.NewOracleError(41900)), want: true},
		{name: "other Oracle error", err: goora.NewOracleError(942), want: false},
		{name: "not an Oracle error", err: errors.New("connection reset by peer"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, got := isMissingFlashbackPrivilege(tt.err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// recordingPublisher is a ChangePublisher that keeps the events it receives.
type recordingPublisher struct{ events []*MessageEvent }

func (p *recordingPublisher) Publish(_ context.Context, msg *MessageEvent) error {
	p.events = append(p.events, msg)
	return nil
}

func (*recordingPublisher) Close() {}

// newMockFilteredSnapshot returns a Snapshot of one table with filter as its snapshot
// filter. The mock expects the session setup and the start of the READ ONLY transaction,
// so the caller adds what happens inside it.
func newMockFilteredSnapshot(t *testing.T, filter string) (*Snapshot, sqlmock.Sqlmock, *recordingPublisher) {
	t.Helper()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Session setup of the snapshot connection: NLS settings and binary collation.
	for range 7 {
		mock.ExpectExec(`^ALTER SESSION SET `).WillReturnResult(sqlmock.NewResult(0, 0))
	}
	mock.ExpectBegin()
	mock.ExpectExec(`^SET TRANSACTION READ ONLY$`).WillReturnResult(sqlmock.NewResult(0, 0))

	resources := service.MockResources()
	publisher := &recordingPublisher{}
	table := UserTable{Schema: "S", Name: "T"}
	return &Snapshot{
		db:                      &snapshotDB{pool: db, backoff: *DefaultSnapshotConnBackoff(), log: resources.Logger()},
		tables:                  []UserTable{table},
		filters:                 map[string]string{table.FullName(): filter},
		publisher:               publisher,
		log:                     resources.Logger(),
		snapshotStatusMetric:    resources.Metrics().NewGauge("status", "table"),
		snapshotRowsTotalMetric: resources.Metrics().NewCounter("rows", "table"),
	}, mock, publisher
}

func TestSnapshotReadFilteredTableRunsFilterOnce(t *testing.T) {
	const sent = `SELECT ID FROM S.T WHERE ID > 1`
	tests := []struct {
		name   string
		filter string
	}{
		{name: "as written", filter: sent},
		// Oracle before 23ai rejects a trailing semicolon.
		{name: "trailing semicolon", filter: sent + ";"},
		{name: "surrounding whitespace and semicolon", filter: "  " + sent + " ;  \n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, mock, publisher := newMockFilteredSnapshot(t, tt.filter)

			// Anchored, so an appended ORDER BY or FETCH FIRST fails, as does a semicolon or
			// whitespace left on the filter. sqlmock also fails any query it doesn't expect,
			// such as a primary key lookup or a second run of the filter.
			mock.ExpectQuery(`^` + regexp.QuoteMeta(sent) + `$`).
				WillReturnRows(sqlmock.NewRows([]string{"ID"}).AddRow("2").AddRow("3"))
			mock.ExpectRollback()

			// Several workers must not make a filtered table look up its key to chunk it.
			require.NoError(t, s.Read(t.Context(), 4, 10))

			require.NoError(t, mock.ExpectationsWereMet())
			assert.Len(t, publisher.events, 2)
		})
	}
}

func TestTrimFilterQuery(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "nothing to trim", query: "SELECT * FROM S.T", want: "SELECT * FROM S.T"},
		{name: "trailing semicolon", query: "SELECT * FROM S.T;", want: "SELECT * FROM S.T"},
		{name: "repeated semicolons", query: "SELECT * FROM S.T;;", want: "SELECT * FROM S.T"},
		{name: "semicolons separated by whitespace", query: "SELECT * FROM S.T ; \n ;", want: "SELECT * FROM S.T"},
		{name: "surrounding whitespace", query: " \t\r\n SELECT * FROM S.T \t\r\n ", want: "SELECT * FROM S.T"},
		{name: "semicolon in a string literal", query: "SELECT * FROM S.T WHERE C = ';' AND ID > 1;", want: "SELECT * FROM S.T WHERE C = ';' AND ID > 1"},
		{name: "string literal holding a semicolon at the end", query: "SELECT * FROM S.T WHERE C = ';'", want: "SELECT * FROM S.T WHERE C = ';'"},
		{name: "empty", query: "", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, trimFilterQuery(tt.query))
		})
	}
}

func TestSnapshotReadFilterQueryErrorNamesTable(t *testing.T) {
	const filter = `SELECT NOPE FROM S.T`
	s, mock, publisher := newMockFilteredSnapshot(t, filter)

	queryErr := goora.NewOracleError(904)
	mock.ExpectQuery(`^` + regexp.QuoteMeta(filter) + `$`).WillReturnError(queryErr)
	mock.ExpectRollback()

	err := s.Read(t.Context(), 1, 10)

	// The filter is user-written SQL, so the error must say which table's filter failed.
	require.ErrorContains(t, err, "'S.T'")
	require.ErrorIs(t, err, queryErr)
	require.NoError(t, mock.ExpectationsWereMet())
	assert.Empty(t, publisher.events)
}
