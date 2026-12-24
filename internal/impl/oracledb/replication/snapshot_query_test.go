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
	"regexp"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/DATA-DOG/go-sqlmock"
	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingPublisher is a ChangePublisher that keeps the events it receives.
type recordingPublisher struct{ events []*MessageEvent }

func (p *recordingPublisher) Publish(_ context.Context, msg *MessageEvent) error {
	p.events = append(p.events, msg)
	return nil
}

func (*recordingPublisher) Close() {}

// newMockFilteredSnapshot returns a Snapshot of one table with filter as its snapshot
// filter. The mock expects the start of the READ ONLY transaction, so the caller adds what
// happens inside it.
func newMockFilteredSnapshot(t *testing.T, filter string) (*Snapshot, sqlmock.Sqlmock, *recordingPublisher) {
	t.Helper()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectBegin()
	mock.ExpectExec(`^SET TRANSACTION READ ONLY$`).WillReturnResult(sqlmock.NewResult(0, 0))

	resources := service.MockResources()
	publisher := &recordingPublisher{}
	table := UserTable{Schema: "S", Name: "T"}
	return &Snapshot{
		dbPool:                  db,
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

			// Several workers must not change how a filtered table is read.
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
