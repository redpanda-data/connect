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

func TestSnapshotReadFilteredTableRunsFilterOnce(t *testing.T) {
	const filter = `SELECT ID FROM S.T WHERE ID > 1`

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Session setup of the snapshot connection: NLS settings and binary collation.
	for range 7 {
		mock.ExpectExec(`^ALTER SESSION SET `).WillReturnResult(sqlmock.NewResult(0, 0))
	}
	mock.ExpectBegin()
	mock.ExpectExec(`^SET TRANSACTION READ ONLY$`).WillReturnResult(sqlmock.NewResult(0, 0))
	// Anchored, so an appended ORDER BY or FETCH FIRST fails. sqlmock also fails any query
	// it doesn't expect, such as a primary key lookup or a second run of the filter.
	mock.ExpectQuery(`^` + regexp.QuoteMeta(filter) + `$`).
		WillReturnRows(sqlmock.NewRows([]string{"ID"}).AddRow("2").AddRow("3"))
	mock.ExpectRollback()

	resources := service.MockResources()
	publisher := &recordingPublisher{}
	table := UserTable{Schema: "S", Name: "T"}
	s := &Snapshot{
		db:                      &snapshotDB{pool: db, backoff: *DefaultSnapshotConnBackoff(), log: resources.Logger()},
		tables:                  []UserTable{table},
		filters:                 map[string]string{table.FullName(): filter},
		publisher:               publisher,
		log:                     resources.Logger(),
		snapshotStatusMetric:    resources.Metrics().NewGauge("status", "table"),
		snapshotRowsTotalMetric: resources.Metrics().NewCounter("rows", "table"),
	}

	// Several workers must not make a filtered table look up its key to chunk it.
	require.NoError(t, s.Read(t.Context(), 4, 10))

	require.NoError(t, mock.ExpectationsWereMet())
	assert.Len(t, publisher.events, 2)
}
