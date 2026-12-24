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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/redpanda-data/benthos/v4/public/schema"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/sqlutil"
)

// Snapshot is responsible for creating snapshots of existing tables based on the Tables
// configuration value.
type Snapshot struct {
	dbPool                  *sql.DB
	tables                  []UserTable
	filters                 map[string]string
	publisher               ChangePublisher
	log                     *service.Logger
	snapshotStatusMetric    *service.MetricGauge
	snapshotRowsTotalMetric *service.MetricCounter
	lobEnabled              bool
	pdbName                 string
	unboundedNumbers        UnboundedNumberMode
	scn                     SCN       // published as part of snapshot read metadata
	commitTimestamp         time.Time // Oracle server time at snapshot prepare
}

// NewSnapshot creates a new instance of Snapshot capable of snapshotting provided tables.
// It does this by creating a transaction with snapshot level isolation before paging
// through rows, sending them to be batched.
func NewSnapshot(ctx context.Context,
	connectionString string,
	tables []UserTable,
	filters map[string]string,
	publisher ChangePublisher,
	lobEnabled bool,
	unboundedNumbers UnboundedNumberMode,
	pdbName string,
	logger *service.Logger,
	metrics *service.Metrics,
) (*Snapshot, error) {
	db, err := sql.Open("oracle", connectionString)
	if err != nil {
		return nil, fmt.Errorf("connecting to oracle database for snapshotting: %w", err)
	}

	if err := ApplyNLSSettings(ctx, db); err != nil {
		db.Close()
		return nil, fmt.Errorf("configuring nls for snapshot session: %w", err)
	}

	s := &Snapshot{
		dbPool:                  db,
		tables:                  tables,
		filters:                 filters,
		publisher:               publisher,
		lobEnabled:              lobEnabled,
		pdbName:                 pdbName,
		unboundedNumbers:        unboundedNumbers,
		snapshotStatusMetric:    metrics.NewGauge("oracledb_cdc_snapshot_status", "table"),
		snapshotRowsTotalMetric: metrics.NewCounter("oracledb_cdc_snapshot_rows_total", "table"),
		log:                     logger,
		scn:                     InvalidSCN,
	}
	return s, nil
}

// Prepare prepares the snapshot by starting a transaction with appropriate isolation level.
// Returns the current SCN for the snapshot.
func (s *Snapshot) Prepare(ctx context.Context) (SCN, error) {
	if len(s.tables) == 0 {
		return InvalidSCN, errors.New("no tables provided")
	}

	var currentSCN SCN
	if err := s.dbPool.QueryRowContext(ctx, `SELECT CURRENT_SCN, SYSTIMESTAMP FROM V$DATABASE`).Scan(&currentSCN, &s.commitTimestamp); err != nil {
		return InvalidSCN, fmt.Errorf("getting current SCN for snapshot: %w", err)
	}

	// capture to include on snapshot metadata
	s.scn = currentSCN

	s.log.Infof("Captured SCN before snapshot at SCN: %s", s.scn)
	return s.scn, nil
}

// Read launches N go routines (based on maxWorkers) and starts the process of
// iterating through each table, reading rows based on maxBatchSize, sending the row as a
// replication.MessageEvent to the configured publisher.
func (s *Snapshot) Read(ctx context.Context, maxWorkers, maxBatchSize int) error {
	s.log.Infof("Starting snapshot of %d table(s) using %d configured readers", len(s.tables), maxWorkers)

	for _, table := range s.tables {
		s.snapshotStatusMetric.Set(0, table.FullName())
	}

	wg, ctx := errgroup.WithContext(ctx)
	wg.SetLimit(maxWorkers)

	for _, table := range s.tables {
		wg.Go(s.snapshotTable(ctx, table, maxBatchSize))
	}

	if err := wg.Wait(); err != nil {
		return fmt.Errorf("processing snapshots: %w", err)
	}

	return nil
}

// snapshotTable is responsible for managing the entire process of replicating
// data from the table specified.
func (s *Snapshot) snapshotTable(ctx context.Context, table UserTable, maxBatchSize int) func() error {
	return func() error {
		var (
			err       error
			tx        *sql.Tx
			tableName = table.FullName()
		)
		l := s.log.With("src_table", tableName)
		// A filter query runs once, as written, and a table without one is read in full. Either
		// way the rows come from a single cursor with no order added, so Oracle never has to
		// sort them and is free to read an unfiltered table with sequential multiblock I/O.
		query := fmt.Sprintf(`SELECT * FROM "%s"."%s"`, table.Schema, table.Name)
		if customQuery, hasFilter := s.filters[tableName]; hasFilter {
			l.Infof("Launching snapshot of table '%s' with snapshot filter through a single unordered cursor", tableName)
			query = trimFilterQuery(customQuery)
		} else {
			l.Infof("Launching snapshot of table '%s'", tableName)
		}

		switch {
		case s.pdbName != "":
			var conn *sql.Conn
			if conn, err = s.dbPool.Conn(ctx); err != nil {
				return fmt.Errorf("acquiring snapshot connection: %w", err)
			}
			defer func() {
				if err := conn.Close(); err != nil {
					// snapshot has completed at this point so logging the error is sufficient.
					s.log.Errorf("Closing snapshot connection: %v", err)
				}
			}()

			if _, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+s.pdbName); err != nil {
				return fmt.Errorf("switching session to PDB '%s' for snapshot: %w", s.pdbName, err)
			}
			defer func() {
				if _, err := conn.ExecContext(context.Background(), "ALTER SESSION SET CONTAINER = CDB$ROOT"); err != nil {
					// logging the error is sufficient here, connection will be closed in defer call above.
					s.log.Errorf("Switching session back to root container: %v", err)
				}
			}()
			// Use context.Background() to prevent database/sql from spawning an
			// awaitDone goroutine that races with our explicit Rollback below.
			// The go-ora v2 driver has an unsynchronized field in Session that
			// causes a data race between BreakConnection (from awaitDone) and
			// IsBreak (from our Rollback). Transaction lifetime is managed
			// manually via the defer and explicit Rollback at the end.
			if tx, err = conn.BeginTx(context.Background(), nil); err != nil {
				return fmt.Errorf("beginning snapshot transaction: %w", err)
			}
		default:
			// Non-CDB mode: use db.BeginTx directly — no *Conn needed.
			// See CDB path comment above for why context.Background() is used.
			if tx, err = s.dbPool.BeginTx(context.Background(), nil); err != nil {
				return fmt.Errorf("beginning snapshot transaction: %w", err)
			}
		}

		// In Oracle, READ ONLY transactions automatically provide serializable isolation
		if _, err = tx.ExecContext(ctx, "SET TRANSACTION READ ONLY"); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("setting transaction read-only: %w", err)
		}
		defer func() {
			if err != nil {
				if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
					l.Errorf("Failed to rollback snapshot transaction: %v", rbErr)
				}
			}
		}()

		var numRowsProcessed int
		if numRowsProcessed, err = s.snapshotTableFullScan(ctx, tx, table, query, maxBatchSize); err != nil {
			return fmt.Errorf("processing snapshot table scan of '%s': %w", tableName, err)
		}

		if err := tx.Rollback(); err != nil {
			l.Errorf("Failed rollback snapshot transaction: %v", err)
		}
		s.snapshotStatusMetric.Set(1, tableName)
		l.Infof("Table snapshot completed, %d rows processed", numRowsProcessed)

		return nil
	}
}

func (s *Snapshot) publishRow(ctx context.Context, table UserTable, columns []string, types []*sql.ColumnType, values []any, mappers []func(any) (any, error), colMeta []ColumnMeta) error {
	row := map[string]any{}
	for idx, value := range values {
		v, err := mappers[idx](value)
		if err != nil {
			return err
		}
		if !s.lobEnabled && IsLOBTypeName(types[idx].DatabaseTypeName()) {
			v = nil
		}
		row[columns[idx]] = v
	}

	m := MessageEvent{
		Table:      table.Name,
		Schema:     table.Schema,
		Data:       row,
		Operation:  MessageOperationRead,
		ColumnMeta: colMeta,
	}
	if s.scn != InvalidSCN {
		m.SCN = s.scn
	}
	if !s.commitTimestamp.IsZero() {
		m.CommitTimestamp = s.commitTimestamp
	}

	if err := s.publisher.Publish(ctx, &m); err != nil {
		return fmt.Errorf("handling snapshot table row: %w", err)
	}
	return nil
}

// snapshotTableFullScan publishes every row that query returns for table from one cursor,
// adding no order of its own, so Oracle is free to read an unfiltered table with fast
// sequential multiblock I/O.
func (s *Snapshot) snapshotTableFullScan(ctx context.Context, tx *sql.Tx, table UserTable, query string, maxBatchSize int) (numRowsProcessed int, err error) {
	tableName := table.FullName()
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("execute snapshot table scan: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("closing snapshot rows: %w", closeErr)
		}
	}()

	types, err := rows.ColumnTypes()
	if err != nil {
		return 0, fmt.Errorf("fetch column types: %w", err)
	}

	values, mappers := prepSnapshotScannerAndMappers(types, s.unboundedNumbers)

	columns, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("fetch columns: %w", err)
	}

	colMeta := buildColumnMeta(types)

	var sinceCancelCheck int
	for rows.Next() {
		if err = rows.Scan(values...); err != nil {
			return numRowsProcessed, err
		}

		if err = s.publishRow(ctx, table, columns, types, values, mappers, colMeta); err != nil {
			return numRowsProcessed, err
		}

		numRowsProcessed++
		s.snapshotRowsTotalMetric.Incr(1, tableName)

		sinceCancelCheck++
		if sinceCancelCheck >= maxBatchSize {
			sinceCancelCheck = 0
			if err = ctx.Err(); err != nil {
				return numRowsProcessed, err
			}
		}
	}

	if err = rows.Err(); err != nil {
		return numRowsProcessed, fmt.Errorf("iterating snapshot table row: %w", err)
	}

	return numRowsProcessed, nil
}

// Close safely closes all open connections opened for the snapshotting process.
// It should be called after a non-recoverale error or once the snapshot process has completed.
func (s *Snapshot) Close() error {
	if s.dbPool != nil {
		if err := s.dbPool.Close(); err != nil {
			return fmt.Errorf("closing database connection: %w", err)
		}
	}
	return nil
}

func prepSnapshotScannerAndMappers(cols []*sql.ColumnType, mode UnboundedNumberMode) (values []any, mappers []func(any) (any, error)) {
	for _, col := range cols {
		precision, scale, ok := col.DecimalSize()
		val, mapper := SnapshotScanDest(col.DatabaseTypeName(), col.Name(), precision, scale, ok, mode)
		values = append(values, val)
		mappers = append(mappers, mapper)
	}
	return
}

// SnapshotScanDest returns the scan destination and value mapper for a column
// with the given go-ora driver type name (sql.ColumnType.DatabaseTypeName())
// and decimal metadata. It is exported so tests can pin its classification of
// every driver type-name spelling against the schema mapping's — the two are
// separate case-sensitive enumerations of the same fact and have drifted
// before (see TestSnapshotScannerSchemaParity).
func SnapshotScanDest(dbTypeName, colName string, precision, scale int64, hasDecimalSize bool, mode UnboundedNumberMode) (val any, mapper func(any) (any, error)) {
	stringMapping := func(mapper func(s string) (any, error)) func(any) (any, error) {
		return func(v any) (any, error) {
			s, ok := v.(*sql.NullString)
			if !ok {
				return nil, fmt.Errorf("expected %T got %T", "", v)
			}
			if !s.Valid {
				return nil, nil
			}
			return mapper(s.String)
		}
	}

	// Oracle database type names
	switch dbTypeName {
	case "RAW", "LONG RAW", "BLOB", "VarRaw", "LongRaw", "LongVarRaw", "OCIBlobLocator":
		return new(sql.Null[[]byte]), snapshotValueMapper[[]byte]
	case "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE",
		"TimeStampTZ", "TimeStampDTY", "TimeStampTZ_DTY", "TimeStampLTZ_DTY", "TimeStampeLTZ", "TIMESTAMPTZ":
		return new(sql.NullTime), func(v any) (any, error) {
			s, ok := v.(*sql.NullTime)
			if !ok {
				return nil, fmt.Errorf("expected %T got %T", time.Time{}, v)
			}
			if !s.Valid {
				return nil, nil
			}
			return s.Time, nil
		}
	case "NUMBER", "INTEGER", "INT", "SMALLINT", "FLOAT":
		// Classify the column with the same NumberToCommon the streaming
		// schema cache uses, so snapshot and streaming agree on whether a
		// NUMBER is an Int64, a bounded Decimal, or a BigDecimal — and so
		// the emitted value type matches the schema in both modes.
		common := NumberToCommon(colName, precision, scale, hasDecimalSize, mode)
		if common.Type == schema.Int64 {
			// Scan integer-width columns natively; go-ora handles the
			// NUMBER → int64 conversion robustly without a string round-trip.
			return new(sql.Null[int64]), snapshotValueMapper[int64]
		}
		// Decimal / BigDecimal: scan as text and canonicalise to a
		// string via the shared coercion (never a bare number), so
		// downstream Avro string-field encoding accepts the value.
		return new(sql.NullString), stringMapping(func(text string) (any, error) {
			out, err := sqlutil.CoerceToCommon(common, text)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", colName, err)
			}
			return out, nil
		})
	case "BINARY_FLOAT", "IBFloat", "BFloat", "BINARY_DOUBLE", "IBDouble", "BDouble":
		return new(sql.Null[float64]), snapshotValueMapper[float64]
	case "CLOB", "NCLOB", "LONG", "LongVarChar", "OCIClobLocator":
		// Character large objects - handle as string
		return new(sql.NullString), stringMapping(func(s string) (any, error) {
			return s, nil
		})
	case "JSON", "TNSType(119)":
		// Oracle 21c+ native JSON type. go-ora v2.9.0's TNSType stringer
		// has no entry for it (119), so DatabaseTypeName() renders the
		// raw "TNSType(119)" form.
		return new(sql.NullString), stringMapping(func(s string) (v any, err error) {
			err = json.Unmarshal([]byte(s), &v)
			return
		})
	default:
		// Default to string for VARCHAR2, CHAR, NVARCHAR2, NCHAR, etc.
		return new(sql.Null[string]), snapshotValueMapper[string]
	}
}

// buildColumnMeta extracts lightweight type metadata from sql.ColumnType values
// for carrying through MessageEvent to the schema cache.
func buildColumnMeta(types []*sql.ColumnType) []ColumnMeta {
	meta := make([]ColumnMeta, len(types))
	for i, ct := range types {
		meta[i] = ColumnMeta{
			Name:     ct.Name(),
			TypeName: ct.DatabaseTypeName(),
		}
		if precision, scale, ok := ct.DecimalSize(); ok {
			meta[i].Precision = precision
			meta[i].Scale = scale
			meta[i].HasDecimalSize = true
		}
	}
	return meta
}

// IsLOBTypeName reports whether the given go-ora driver type name denotes a
// large-object column, whose value is nulled in snapshot rows when
// lob_enabled is false. Exported so tests can pin its classification against
// the schema mapping and scan-destination enumerations of the same spellings
// (see TestSnapshotScannerSchemaParity).
func IsLOBTypeName(dbType string) bool {
	switch dbType {
	case "CLOB", "NCLOB", "BLOB", "LONG", "LONG RAW",
		"LongVarChar", "LongRaw", "LongVarRaw", // go-ora driver-level names for CLOB/NCLOB/LONG and BLOB/LONG RAW (inline LOB mode)
		"OCIClobLocator", "OCIBlobLocator": // go-ora driver-level LOB locator names (non-inline mode)
		return true
	}
	return false
}

func snapshotValueMapper[T any](v any) (any, error) {
	s, ok := v.(*sql.Null[T])
	if !ok {
		var e T
		return nil, fmt.Errorf("expected %T got %T", e, v)
	}
	if !s.Valid {
		return nil, nil
	}
	return s.V, nil
}
