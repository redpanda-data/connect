// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package replication_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegrationSnapshot(t *testing.T) {
	integration.CheckSkip(t)

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Create all tables upfront before running subtests. Oracle requires SCNs to advance
	// after DDL before SET TRANSACTION READ ONLY can provide a consistent read (ORA-01466).
	// Creating tables here and sleeping gives the DDL time to settle before any snapshot runs.
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".single_key_test", `
		CREATE TABLE `+db.Schema+`.single_key_test (
			id   NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			data NVARCHAR2(100)
		)`))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".composite_key_test", `
		CREATE TABLE `+db.Schema+`.composite_key_test (
			col1 NUMBER NOT NULL,
			col2 NUMBER NOT NULL,
			data NVARCHAR2(100),
			CONSTRAINT composite_key_test_pk PRIMARY KEY (col1, col2)
		)`))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".three_col_key_test", `
		CREATE TABLE `+db.Schema+`.three_col_key_test (
			col1 NUMBER NOT NULL,
			col2 NUMBER NOT NULL,
			col3 NUMBER NOT NULL,
			data NVARCHAR2(100),
			CONSTRAINT three_col_key_test_pk PRIMARY KEY (col1, col2, col3)
		)`))

	// Wait for DDL changes to settle in Oracle's redo logs before taking snapshots.
	time.Sleep(2 * time.Second)

	t.Run("SinglePrimaryKey", func(t *testing.T) {
		var totalRows int
		for range 50 {
			totalRows++
			db.MustExec("INSERT INTO "+db.Schema+".single_key_test (data) VALUES (:1)", "test-data")
		}

		publisher := &publisherStub{}
		tables := []replication.UserTable{
			{Schema: db.Schema, Name: "SINGLE_KEY_TEST"},
		}

		snapshot, err := replication.NewSnapshot(t.Context(), connStr, tables, nil, publisher, false, replication.UnboundedNumberPrecise, "", nil, service.NewLoggerFromSlog(log), service.MockResources().Metrics())
		require.NoError(t, err)
		defer snapshot.Close()

		scn, err := snapshot.Prepare(t.Context())
		require.NoError(t, err)
		require.NotZero(t, scn)

		// No filter configured, so this exercises the unordered full table scan path,
		// batched by small maxBatchSize.
		err = snapshot.Read(t.Context(), 1, 12)
		require.NoError(t, err)

		assert.Equalf(t, totalRows, publisher.count(), "Expected all %d rows to be captured during snapshot", totalRows)
		for i, msg := range publisher.messagesCopy() {
			assert.Equalf(t, scn, msg.SCN, "Expected snapshot message[%d] to carry the captured SCN", i)
		}
	})

	t.Run("TwoColumnCompositeKey_FullScan", func(t *testing.T) {
		var totalRows int
		for i := range 10 {
			for j := range 5 {
				totalRows++
				db.MustExec("INSERT INTO "+db.Schema+".composite_key_test (col1, col2, data) VALUES (:1, :2, :3)", i, j, "test-data")
			}
		}

		publisher := &publisherStub{}
		tables := []replication.UserTable{
			{Schema: db.Schema, Name: "COMPOSITE_KEY_TEST"},
		}

		snapshot, err := replication.NewSnapshot(t.Context(), connStr, tables, nil, publisher, false, replication.UnboundedNumberPrecise, "", nil, service.NewLoggerFromSlog(log), service.MockResources().Metrics())
		require.NoError(t, err)
		defer snapshot.Close()

		scn, err := snapshot.Prepare(t.Context())
		require.NoError(t, err)
		require.NotZero(t, scn)

		// No filter configured, so this exercises the unordered full table scan path,
		// batched by small maxBatchSize.
		err = snapshot.Read(t.Context(), 1, 10)
		require.NoError(t, err)

		assert.Equalf(t, totalRows, publisher.count(), "Expected all %d rows to be captured during snapshot", totalRows)
		for i, msg := range publisher.messagesCopy() {
			assert.Equalf(t, scn, msg.SCN, "Expected snapshot message[%d] to carry the captured SCN", i)
		}
	})

	t.Run("ThreeColumnCompositeKey_FullScan", func(t *testing.T) {
		var totalRows int
		for i := range 5 {
			for j := range 3 {
				for k := range 4 {
					totalRows++
					db.MustExec("INSERT INTO "+db.Schema+".three_col_key_test (col1, col2, col3, data) VALUES (:1, :2, :3, :4)", i, j, k, "test-data")
				}
			}
		}

		publisher := &publisherStub{}
		tables := []replication.UserTable{
			{Schema: db.Schema, Name: "THREE_COL_KEY_TEST"},
		}

		snapshot, err := replication.NewSnapshot(t.Context(), connStr, tables, nil, publisher, false, replication.UnboundedNumberPrecise, "", nil, service.NewLoggerFromSlog(log), service.MockResources().Metrics())
		require.NoError(t, err)
		defer snapshot.Close()

		scn, err := snapshot.Prepare(t.Context())
		require.NoError(t, err)
		require.NotZero(t, scn)

		// No filter configured, so this exercises the unordered full table scan path,
		// batched by small maxBatchSize.
		err = snapshot.Read(t.Context(), 1, 8)
		require.NoError(t, err)

		assert.Equalf(t, totalRows, publisher.count(), "Expected all %d rows to be captured during snapshot", totalRows)
		for i, msg := range publisher.messagesCopy() {
			assert.Equalf(t, scn, msg.SCN, "Expected snapshot message[%d] to carry the captured SCN", i)
		}
	})
}

func TestIntegrationSnapshotFilters(t *testing.T) {
	integration.CheckSkip(t)

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".filtered_test", `
		CREATE TABLE `+db.Schema+`.filtered_test (
			col1 NUMBER(10) NOT NULL,
			col2 NUMBER(10) NOT NULL,
			data NVARCHAR2(100),
			CONSTRAINT filtered_test_pk PRIMARY KEY (col1, col2)
		)`))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".filtered_no_pk_test", `
		CREATE TABLE `+db.Schema+`.filtered_no_pk_test (
			id   NUMBER(10) NOT NULL,
			data NVARCHAR2(100)
		)`))

	const (
		totalRows = 250
		minCol1   = 10
		batchSize = 7
	)
	// 101 is coprime with totalRows, so n visits every value in [0, totalRows) once.
	for i := range totalRows {
		n := (i * 101) % totalRows
		db.MustExec("INSERT INTO "+db.Schema+".filtered_test (col1, col2, data) VALUES (:1, :2, :3)", n/5, n%5, fmt.Sprintf("row-%03d", n))
		db.MustExec("INSERT INTO "+db.Schema+".filtered_no_pk_test (id, data) VALUES (:1, :2)", n, fmt.Sprintf("row-%03d", n))
	}
	// The filters keep the rows from minN up, which is many times batchSize.
	const minN = minCol1 * 5

	// Wait for DDL changes to settle before taking snapshots (ORA-01466).
	time.Sleep(2 * time.Second)

	// read snapshots one filtered table, returning the published rows in publish order.
	read := func(t *testing.T, table, query string) ([]any, error) {
		t.Helper()
		publisher := &publisherStub{}
		userTable := replication.UserTable{Schema: db.Schema, Name: table}

		snapshot, err := replication.NewSnapshot(t.Context(), connStr, []replication.UserTable{userTable},
			map[string]string{userTable.FullName(): query}, publisher, false,
			replication.UnboundedNumberPrecise, "", nil, service.MockResources().Logger(), service.MockResources().Metrics())
		require.NoError(t, err)
		defer snapshot.Close()

		scn, err := snapshot.Prepare(t.Context())
		require.NoError(t, err)

		// Several workers, which a filtered table must not be split between.
		if err := snapshot.Read(t.Context(), 4, batchSize); err != nil {
			return nil, err
		}

		var rows []any
		for i, msg := range publisher.messagesCopy() {
			assert.Equalf(t, scn, msg.SCN, "Expected snapshot message[%d] to carry the captured SCN", i)
			assert.Equalf(t, replication.MessageOperationRead, msg.Operation, "Expected snapshot message[%d] to be a read", i)
			rows = append(rows, msg.Data)
		}
		return rows, nil
	}

	filterQuery := func(columns, table, column string, lowest int) string {
		return fmt.Sprintf("SELECT %s FROM %s.%s WHERE %s >= %d", columns, db.Schema, table, column, lowest)
	}
	dataValues := func(rows []any) []string {
		values := make([]string, 0, len(rows))
		for _, row := range rows {
			m, ok := row.(map[string]any)
			require.Truef(t, ok, "Expected message data to be a map[string]any, got %T", row)
			values = append(values, fmt.Sprint(m["DATA"]))
		}
		return values
	}
	// wantData is the data column of the rows n in [from, totalRows).
	wantData := func(from int) []string {
		var values []string
		for n := from; n < totalRows; n++ {
			values = append(values, fmt.Sprintf("row-%03d", n))
		}
		return values
	}

	t.Run("CompositePrimaryKeyTable", func(t *testing.T) {
		rows, err := read(t, "FILTERED_TEST", filterQuery("col1, col2, data", "filtered_test", "col1", minCol1))
		require.NoError(t, err)
		assert.ElementsMatch(t, wantData(minN), dataValues(rows))
	})

	t.Run("FilterWithoutPrimaryKeyColumns", func(t *testing.T) {
		rows, err := read(t, "FILTERED_TEST", filterQuery("data", "filtered_test", "col1", minCol1))
		require.NoError(t, err)
		assert.ElementsMatch(t, wantData(minN), dataValues(rows))
	})

	t.Run("TableWithoutPrimaryKey", func(t *testing.T) {
		rows, err := read(t, "FILTERED_NO_PK_TEST", filterQuery("id, data", "filtered_no_pk_test", "id", minN))
		require.NoError(t, err)
		assert.ElementsMatch(t, wantData(minN), dataValues(rows))
	})

	t.Run("FilterWithTrailingSemicolon", func(t *testing.T) {
		// Config validation accepts a trailing semicolon, so the snapshot must run too. The
		// semicolon is stripped before the query is sent, as Oracle before 23ai rejects it.
		rows, err := read(t, "FILTERED_TEST", filterQuery("data", "filtered_test", "col1", minCol1)+";")
		require.NoError(t, err)
		assert.ElementsMatch(t, wantData(minN), dataValues(rows))
	})

	t.Run("FilterWithOrderBy", func(t *testing.T) {
		// Descending, so the order can't come from the primary key or from how rows were inserted.
		rows, err := read(t, "FILTERED_TEST", filterQuery("data", "filtered_test", "col1", minCol1)+" ORDER BY data DESC")
		require.NoError(t, err)

		want := wantData(minN)
		slices.Reverse(want)
		assert.Equal(t, want, dataValues(rows))
	})
}

// publisherStub implements the replication.ChangePublisher interface for testing.
type publisherStub struct {
	messages []*replication.MessageEvent
	mu       sync.Mutex
}

func (p *publisherStub) Publish(_ context.Context, msg *replication.MessageEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, msg)
	return nil
}

func (*publisherStub) Close() {}

func (p *publisherStub) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.messages)
}

// messagesCopy returns a copy of the messages published so far, safe to range over while
// the snapshot is still publishing.
func (p *publisherStub) messagesCopy() []*replication.MessageEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.messages)
}
