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
	"errors"
	"fmt"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/confx"
)

// DBQuerier is satisfied by both *sql.DB and *sql.Conn, allowing catalog
// queries to run on either a pool or a dedicated container-switched connection.
type DBQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// ChangePublisher is responsible for handling and processing of a replication.MessageEvent.
type ChangePublisher interface {
	Publish(ctx context.Context, msg *MessageEvent) error
	Close()
}

// UserTable represents a found user's OracleDB table (called a user-table).
type UserTable struct {
	Schema string
	Name   string
}

// FullName returns a string of the table name including the schema (ie <schemaname>.<tablename>).
func (t *UserTable) FullName() string {
	return fmt.Sprintf("%s.%s", t.Schema, t.Name)
}

// VerifyUserTables verifies underlying user tables based on supplied include and exclude filters,
// validating supplemental logging is enabled. The caller is responsible for switching the session
// to the correct container before calling (e.g. ALTER SESSION SET CONTAINER = <pdb>) when in
// CDB mode; this function uses ALL_TABLES and ALL_LOG_GROUPS which work in any container context.
func VerifyUserTables(
	ctx context.Context,
	db DBQuerier,
	tableFilter *confx.RegexpFilter,
	log *service.Logger,
) ([]UserTable, error) {
	tableQuery := `
		SELECT OWNER AS SchemeName, TABLE_NAME AS TableName
		FROM ALL_TABLES
		WHERE OWNER NOT IN ('SYS', 'SYSTEM', 'OUTLN', 'DBSNMP', 'APPQOSSYS', 'DBSFWUSER', 'GGSYS', 'ANONYMOUS', 'CTXSYS', 'DVSYS', 'DVF', 'GSMADMIN_INTERNAL', 'LBACSYS', 'MDSYS', 'OJVMSYS', 'OLAPSYS', 'ORDDATA', 'ORDSYS', 'WMSYS', 'XDB')
		AND OWNER NOT LIKE 'C##%'
		ORDER BY OWNER, TABLE_NAME`

	rows, err := db.QueryContext(ctx, tableQuery)
	if err != nil {
		return nil, fmt.Errorf("listing all user tables from 'ALL_TABLES' for verification: %w", err)
	}
	defer rows.Close()

	var userTables []UserTable
	for rows.Next() {
		var ut UserTable
		if err := rows.Scan(&ut.Schema, &ut.Name); err != nil {
			return nil, fmt.Errorf("scanning 'ALL_TABLES' row for user tables: %w", err)
		}
		if tableFilter.Matches(fmt.Sprintf("%s.%s", ut.Schema, ut.Name)) {
			userTables = append(userTables, ut)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating through 'ALL_TABLES' for user tables: %w", err)
	}

	if len(userTables) == 0 {
		return nil, errors.New("no user tables found for given include and exclude filters")
	}

	// perform a simple check that the tables are tracked, we could verify what columns are tracked but a simple check feels sufficient.
	for i, tbl := range userTables {
		var logGroupsCnt int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_LOG_GROUPS WHERE OWNER = :1 AND TABLE_NAME = :2`, tbl.Schema, tbl.Name).Scan(&logGroupsCnt); err != nil {
			return nil, fmt.Errorf("querying log groups for table '%s': %w", tbl.FullName(), err)
		}
		if logGroupsCnt == 0 {
			return nil, fmt.Errorf("supplemental logging not enabled for table '%s' - no log groups found", tbl.FullName())
		}
		userTables[i] = tbl
	}

	for _, t := range userTables {
		log.Infof("Found user table '%s'", t.FullName())
	}

	return userTables, nil
}

// ColumnLogging is which monitored tables have ALL COLUMNS supplemental
// logging, as found by DetectColumnLogging. It is a snapshot taken once at
// startup: a table altered later keeps the mode it was found in until the
// connector reconnects.
//
// LOB values are rebuilt from redo. With ALL COLUMNS logging every WHERE clause
// lists all non-NULL columns, so a column it omits is NULL. Under key-only
// logging the clauses list different columns and the reader has to match rows
// by a subset of them, which is best effort.
type ColumnLogging struct {
	allColumns map[string]struct{}
	// keyOnly are the tables found without it. A table whose logging could not
	// be determined is in neither list and counts as key-only for AllColumns,
	// but is not warned about.
	keyOnly []UserTable
}

// IsZero reports whether nothing was detected.
func (c ColumnLogging) IsZero() bool {
	return len(c.allColumns) == 0
}

// AllColumns reports whether the table is known to have ALL COLUMNS logging,
// for the schema and table as Oracle names them. An unknown table counts as
// not having it: treating a table as key-only keeps the reader's subset
// matching on, which is what a key-only table needs to keep a row in one piece,
// whereas wrongly trusting ALL COLUMNS would split rows of a key-only table.
func (c ColumnLogging) AllColumns(schema, table string) bool {
	_, exists := c.allColumns[strings.ToUpper(schema+"."+table)]
	return exists
}

// Warn logs a warning for each table found without ALL COLUMNS supplemental
// logging. No warning is emitted when ALL COLUMNS logging is enabled
// database-wide or for the PDB, as no per-table log group exists then.
func (c ColumnLogging) Warn(log *service.Logger) {
	for _, tbl := range c.keyOnly {
		log.Warnf("Table '%s' does not have ALL COLUMNS supplemental logging. LOB values are reconstructed most reliably with it: ALTER TABLE %s ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS", tbl.FullName(), tbl.FullName())
	}
}

// DetectColumnLogging finds which of the tables have ALL COLUMNS supplemental
// logging, database-wide or for the PDB, or per table. A failed catalog query is
// logged and does not stop the connector; the table is then left as unknown,
// which AllColumns reports as key-only, see there.
func DetectColumnLogging(ctx context.Context, db DBQuerier, tables []UserTable, log *service.Logger) ColumnLogging {
	logging := ColumnLogging{allColumns: make(map[string]struct{}, len(tables))}
	if allColumnLoggingEnabled(ctx, db, log) {
		log.Debugf("ALL COLUMNS supplemental logging is enabled at the database level")
		for _, tbl := range tables {
			logging.allColumns[strings.ToUpper(tbl.FullName())] = struct{}{}
		}
		return logging
	}
	for _, tbl := range tables {
		var allColumnGroups int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_LOG_GROUPS WHERE OWNER = :1 AND TABLE_NAME = :2 AND LOG_GROUP_TYPE = 'ALL COLUMN LOGGING'`, tbl.Schema, tbl.Name).Scan(&allColumnGroups); err != nil {
			log.Debugf("Checking for ALL COLUMNS supplemental logging on table '%s', treating it as key-only: %v", tbl.FullName(), err)
			continue
		}
		if allColumnGroups == 0 {
			logging.keyOnly = append(logging.keyOnly, tbl)
			continue
		}
		logging.allColumns[strings.ToUpper(tbl.FullName())] = struct{}{}
	}
	return logging
}

// allColumnLoggingEnabled reports whether ALL COLUMNS supplemental logging is
// enabled for the whole database or PDB. DBA_SUPPLEMENTAL_LOGGING reflects
// PDB-level settings, which V$DATABASE does not, so it is checked first and
// V$DATABASE is only a fallback for when the view is missing or not granted.
// When neither can be read the answer is false, and the per-table check decides.
func allColumnLoggingEnabled(ctx context.Context, db DBQuerier, log *service.Logger) bool {
	for _, query := range []string{
		`SELECT ALL_COLUMN FROM DBA_SUPPLEMENTAL_LOGGING`,
		`SELECT SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE`,
	} {
		var enabled string
		if err := db.QueryRowContext(ctx, query).Scan(&enabled); err != nil {
			log.Debugf("Checking for database level ALL COLUMNS supplemental logging with '%s': %v", query, err)
			continue
		}
		return enabled == "YES"
	}
	return false
}

// Satisfy both *sql.DB and *sql.Conn, allowing NLS settings to be applied to both *sql.Db (snapshots) and *sql.Conn (streaming)
type dbExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// ApplyNLSSettings ensures consistent datetime formatting for connection session.
// This is important for reading redo_logs and ensures consistency with snapshotting.
func ApplyNLSSettings(ctx context.Context, db dbExecer) error {
	if _, err := db.ExecContext(ctx, "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'"); err != nil {
		return fmt.Errorf("setting NLS_DATE_FORMAT: %w", err)
	}
	if _, err := db.ExecContext(ctx, "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'"); err != nil {
		return fmt.Errorf("setting NLS_TIMESTAMP_FORMAT: %w", err)
	}
	if _, err := db.ExecContext(ctx, "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'"); err != nil {
		return fmt.Errorf("setting NLS_TIMESTAMP_TZ_FORMAT: %w", err)
	}
	if _, err := db.ExecContext(ctx, "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'"); err != nil {
		return fmt.Errorf("setting NLS_NUMERIC_CHARACTERS: %w", err)
	}
	if _, err := db.ExecContext(ctx, "ALTER SESSION SET TIME_ZONE = '00:00'"); err != nil {
		return fmt.Errorf("setting session timezone: %w", err)
	}
	return nil
}

// SnapshotFilterTablesExist verifies that tables specified in the filters map exist in the tracked tables.
func SnapshotFilterTablesExist(userTables []UserTable, filters map[string]string) error {
	if len(filters) > 0 {
		known := make(map[string]struct{}, len(userTables))
		for _, t := range userTables {
			known[t.FullName()] = struct{}{}
		}
		for table := range filters {
			if _, ok := known[table]; !ok {
				return fmt.Errorf("snapshot filter references unknown table %q: table not found in monitored tables", table)
			}
		}
	}
	return nil
}
