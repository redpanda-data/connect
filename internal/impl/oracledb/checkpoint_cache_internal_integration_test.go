// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

// legacyProcGauge is the gauge that is 1 while a cache writes with the
// deprecated stored procedure.
const legacyProcGauge = "oracledb_cdc_checkpoint_legacy_procedure"

// TestIntegrationCheckpointCacheNameIsAView makes sure that the cache fails at start up when the configured table name
// belongs to an object that is not a table. CREATE TABLE fails with ORA-00955, the same error as when another pipeline
// created the table first, so the cache must not mistake the view for that table.
func TestIntegrationCheckpointCacheNameIsAView(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	viewName := db.Schema + ".CDC_CHECKPOINT_VIEW"
	db.MustExecContext(t.Context(),
		"CREATE VIEW "+viewName+" AS SELECT 'k' AS cache_key, HEXTORAW('00') AS cache_val FROM dual")

	c, err := newCheckpointCache(t.Context(), connStr, viewName, "k", service.MockResources().Metrics(), service.MockResources().Logger())
	require.ErrorContains(t, err, "ORA-00955")
	require.ErrorContains(t, err, "not a table visible to this user")
	require.Nil(t, c)
}

// TestIntegrationCheckpointCacheConcurrentCreate makes sure that pipelines which create the same table at the same
// time all start. Only one CREATE TABLE succeeds. The others get ORA-00955 and must continue.
func TestIntegrationCheckpointCacheConcurrentCreate(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	tbl, err := validateCacheTableName(db.Schema + ".CDC_CHECKPOINT_RACE")
	require.NoError(t, err)

	cacheDB, err := sql.Open("oracle", connStr)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cacheDB.Close()) })

	const pipelines = 5
	var (
		wg      sync.WaitGroup
		created atomic.Int32
		errs    [pipelines]error
		start   = make(chan struct{})
	)
	for i := range pipelines {
		wg.Go(func() {
			<-start
			ok, err := createCacheTable(t.Context(), cacheDB, tbl, "k", service.MockResources().Logger())
			errs[i] = err
			if ok {
				created.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		assert.NoError(t, err, "call %d", i)
	}
	assert.Equal(t, int32(1), created.Load(), "expected exactly one call to create the table")
}

// TestIntegrationCheckpointCacheTablesInSameSchema makes sure that two caches
// with two tables in one schema each write to their own table. Older versions
// wrote through one procedure per schema, whose body named the table of the
// first cache. The second cache wrote to that table and read from its own, so
// after a restart it found no checkpoint. Multitenant mode always has this
// layout: one table per PDB under C##RPCN.
func TestIntegrationCheckpointCacheTablesInSameSchema(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	tableA := db.Schema + ".CDC_CHECKPOINT_A"
	tableB := db.Schema + ".CDC_CHECKPOINT_B"

	t.Log("Given two checkpoint caches with two tables in one schema")
	cacheA, recA := newTestCheckpointCache(t, connStr, tableA, "pipeline_a")
	cacheB, recB := newTestCheckpointCache(t, connStr, tableB, "pipeline_b")

	t.Log("When each cache writes its checkpoint")
	require.NoError(t, cacheA.Set(t.Context(), "pipeline_a", scnBytes(1), nil))
	require.NoError(t, cacheB.Set(t.Context(), "pipeline_b", scnBytes(2), nil))

	t.Log("Then each checkpoint is in the table of its own cache only")
	assert.Equal(t, map[string][]byte{"pipeline_a": scnBytes(1)}, cacheRows(t, db, tableA))
	assert.Equal(t, map[string][]byte{"pipeline_b": scnBytes(2)}, cacheRows(t, db, tableB))

	t.Log("And neither cache reports the deprecated procedure")
	assertGauge(t, recA, legacyProcGauge, 0)
	assertGauge(t, recB, legacyProcGauge, 0)
}

// TestIntegrationCheckpointCacheProcedureFallback makes sure that a user without
// INSERT on the checkpoint table can still write checkpoints. Older versions
// wrote them with a stored procedure that runs with the rights of its owner. So
// a DBA could grant only SELECT and UPDATE on the table and EXECUTE on the
// procedure. Such a user must keep working after an upgrade.
func TestIntegrationCheckpointCacheProcedureFallback(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	table := db.Schema + ".CDC_CHECKPOINT_FALLBACK"
	user := db.Schema + "_F"

	t.Log("Given a checkpoint table and the procedure that older versions created")
	db.MustExecContext(t.Context(), `CREATE TABLE `+table+` (cache_key VARCHAR2(128) NOT NULL PRIMARY KEY, cache_val RAW(8))`)
	createLegacyProcedure(t, db, table)

	t.Log("And a user with the grants that older versions needed, so no INSERT on the table")
	userConnStr := db.CreateUserWithGrants(t, connStr, user,
		"GRANT SELECT, UPDATE ON "+table+" TO "+user,
		"GRANT EXECUTE ON "+db.Schema+".CDC_CHECKPOINT_CACHE_UPDATE TO "+user)

	t.Log("When the user writes a checkpoint")
	cache, rec := newTestCheckpointCache(t, userConnStr, table, "fallback")
	require.NoError(t, cache.Set(t.Context(), "fallback", scnBytes(12345), nil))

	t.Log("Then the procedure writes it to the table")
	assert.Equal(t, map[string][]byte{"fallback": scnBytes(12345)}, cacheRows(t, db, table))

	t.Log("And the cache reports the deprecated procedure")
	assertGauge(t, rec, legacyProcGauge, 1)
}

// TestIntegrationCheckpointCacheProcedureOfOtherTable makes sure that a user
// without INSERT does not write checkpoints to the table of another pipeline.
// Older versions created one procedure per schema, whose body names the table
// of the first pipeline. With two tables in one schema, as in multitenant
// mode, the procedure of the second pipeline writes to the first table. The
// cache must fail to start, and leave the first table as it is.
func TestIntegrationCheckpointCacheProcedureOfOtherTable(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	tableA := db.Schema + ".CDC_CHECKPOINT_A"
	tableB := db.Schema + ".CDC_CHECKPOINT_B"
	user := db.Schema + "_B"

	t.Log("Given two checkpoint tables and the procedure that older versions created for the first")
	db.MustExecContext(t.Context(), `CREATE TABLE `+tableA+` (cache_key VARCHAR2(128) NOT NULL PRIMARY KEY, cache_val RAW(8))`)
	db.MustExecContext(t.Context(), `CREATE TABLE `+tableB+` (cache_key VARCHAR2(128) NOT NULL PRIMARY KEY, cache_val RAW(8))`)
	createLegacyProcedure(t, db, tableA)

	t.Log("And a user with the grants that older versions needed on the second table")
	userConnStr := db.CreateUserWithGrants(t, connStr, user,
		"GRANT SELECT, UPDATE ON "+tableB+" TO "+user,
		"GRANT EXECUTE ON "+db.Schema+".CDC_CHECKPOINT_CACHE_UPDATE TO "+user)

	t.Log("When the user starts a cache on the second table")
	cache, err := newCheckpointCache(t.Context(), userConnStr, tableB, "oracledb_cdc", service.MockResources().Metrics(), service.MockResources().Logger())
	if cache != nil {
		require.NoError(t, cache.Set(t.Context(), "oracledb_cdc", scnBytes(42), nil))
		require.NoError(t, cache.Close(context.Background()))
	}

	t.Log("Then the cache fails to start, because the procedure writes to the first table")
	require.ErrorContains(t, err, "the procedure writes to "+tableA)
	require.ErrorContains(t, err, "GRANT SELECT, INSERT, UPDATE ON "+tableB)
	assert.Empty(t, cacheRows(t, db, tableA))
}

// TestIntegrationCheckpointCacheNoProcedure makes sure that a user without
// INSERT on the checkpoint table, and without the procedure, fails to start
// with the grant to run. Older versions created the procedure in this case.
func TestIntegrationCheckpointCacheNoProcedure(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	table := db.Schema + ".CDC_CHECKPOINT_NOPROC"
	user := db.Schema + "_N"

	t.Log("Given a checkpoint table and no procedure")
	db.MustExecContext(t.Context(), `CREATE TABLE `+table+` (cache_key VARCHAR2(128) NOT NULL PRIMARY KEY, cache_val RAW(8))`)

	t.Log("And a user with SELECT and UPDATE on the table, so no INSERT")
	userConnStr := db.CreateUserWithGrants(t, connStr, user, "GRANT SELECT, UPDATE ON "+table+" TO "+user)

	t.Log("When the user starts a cache on the table")
	cache, err := newCheckpointCache(t.Context(), userConnStr, table, "oracledb_cdc", service.MockResources().Metrics(), service.MockResources().Logger())
	if cache != nil {
		require.NoError(t, cache.Close(context.Background()))
	}

	t.Log("Then the cache fails to start, with the grant that the user needs")
	require.ErrorContains(t, err, "the procedure does not exist")
	require.ErrorContains(t, err, "GRANT SELECT, INSERT, UPDATE ON "+table)
}

// newTestCheckpointCache returns a checkpoint cache for table, and the recorder
// of its metrics. The cache closes when the test ends. Call it after
// CreateUserWithGrants, so that the cache closes its connections before the
// user is dropped.
func newTestCheckpointCache(t *testing.T, connStr, table, key string) (*checkpointCache, *servicetest.MetricsRecorder) {
	t.Helper()
	res, rec := servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), nil)
	cache, err := newCheckpointCache(t.Context(), connStr, table, key, res.Metrics(), res.Logger())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cache.Close(context.Background())) })
	return cache, rec
}

// assertGauge asserts that the gauge with this name was set, and that its last
// value is want.
func assertGauge(t *testing.T, rec *servicetest.MetricsRecorder, name string, want int64) {
	t.Helper()
	got, ok := rec.Gauge(name)
	require.True(t, ok, "gauge %s was never set", name)
	assert.Equal(t, want, got, "gauge %s", name)
}

// cacheRows returns the rows of the checkpoint table, by cache key.
func cacheRows(t *testing.T, db *oracledbtest.TestDB, table string) map[string][]byte {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SELECT cache_key, cache_val FROM "+table)
	require.NoError(t, err)
	defer rows.Close()
	got := map[string][]byte{}
	for rows.Next() {
		var (
			key string
			val []byte
		)
		require.NoError(t, rows.Scan(&key, &val))
		got[key] = val
	}
	require.NoError(t, rows.Err())
	return got
}

// scnBytes returns scn encoded as the checkpoint cache stores it.
func scnBytes(scn uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, scn)
	return b
}

// createLegacyProcedure creates the checkpoint write procedure that older
// versions created in the schema of table, with the body for table.
func createLegacyProcedure(t *testing.T, db *oracledbtest.TestDB, table string) {
	t.Helper()
	tbl, err := validateCacheTableName(table)
	require.NoError(t, err)
	db.MustExecContext(t.Context(), fmt.Sprintf(`
		CREATE PROCEDURE %s.%s (
			p_key IN VARCHAR2,
			p_value IN RAW
		)
		AS
			v_count NUMBER;
		BEGIN
			SELECT COUNT(*) INTO v_count FROM %[3]s WHERE cache_key = p_key;

			IF v_count > 0 THEN
				UPDATE %[3]s SET cache_val = p_value WHERE cache_key = p_key;
			ELSE
				INSERT INTO %[3]s (cache_key, cache_val) VALUES (p_key, p_value);
			END IF;

			COMMIT;
		END;`, tbl.schema, defaultStoredProcName, tbl.String()))
}
