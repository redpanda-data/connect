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
	"fmt"
	"slices"
	"strings"
)

// maxOwnersPerLOBQuery keeps the owner IN list well under Oracle's limit of
// 1000 elements. It is a protocol limit, not a tuning knob.
const maxOwnersPerLOBQuery = 400

// lobBackedTypes are the column types whose values LogMiner can return as
// out-of-line LOB data.
var lobBackedTypes = []string{"CLOB", "NCLOB", "BLOB", "XMLTYPE"}

// IsLOBBackedType reports whether a normalised ALL_TAB_COLUMNS.DATA_TYPE is a
// LOB or XML type.
func IsLOBBackedType(dataType string) bool {
	return slices.Contains(lobBackedTypes, dataType)
}

// LOBColumnTables describes the monitored tables that have a LOB-backed column.
type LOBColumnTables struct {
	// Count is the number of monitored tables with a LOB-backed column.
	Count int
	// Example is the full name of one such table, or empty if Count is zero.
	Example string
}

// DetectLOBColumnTables finds which of the tables have a LOB-backed column: a
// CLOB, NCLOB, BLOB or XMLTYPE column, or any LOB storage in ALL_LOBS. ALL_LOBS
// also covers hidden LOB storage such as extended VARCHAR2, JSON and varrays
// stored as LOBs. It matches on owner and table only, as an XMLTYPE column is
// reported there under a hidden column name.
//
// The catalog is queried by the distinct owners of the tables and the result is
// intersected with tables, so the query size does not grow with the table
// count. The caller is responsible for the container context of db.
func DetectLOBColumnTables(ctx context.Context, db DBQuerier, tables []UserTable) (LOBColumnTables, error) {
	var (
		wanted = make(map[UserTable]struct{}, len(tables))
		owners []string
		seen   = make(map[string]struct{})
	)
	for _, t := range tables {
		wanted[t] = struct{}{}
		if _, exists := seen[t.Schema]; !exists {
			seen[t.Schema] = struct{}{}
			owners = append(owners, t.Schema)
		}
	}
	slices.Sort(owners)

	found := make(map[UserTable]struct{})
	for chunk := range slices.Chunk(owners, maxOwnersPerLOBQuery) {
		if err := queryLOBColumnTables(ctx, db, chunk, wanted, found); err != nil {
			return LOBColumnTables{}, err
		}
	}

	var res LOBColumnTables
	for t := range found {
		res.Count++
		if name := t.FullName(); res.Example == "" || name < res.Example {
			res.Example = name
		}
	}
	return res, nil
}

func queryLOBColumnTables(ctx context.Context, db DBQuerier, owners []string, wanted, found map[UserTable]struct{}) error {
	var (
		binds = make([]string, len(owners))
		args  = make([]any, 0, 2*len(owners))
	)
	for i, o := range owners {
		binds[i] = fmt.Sprintf(":%d", i+1)
		args = append(args, o)
	}
	var (
		typeBinds = make([]string, len(owners))
		typeList  = make([]string, len(lobBackedTypes))
	)
	for i, o := range owners {
		typeBinds[i] = fmt.Sprintf(":%d", len(owners)+i+1)
		args = append(args, o)
	}
	for i, typ := range lobBackedTypes {
		typeList[i] = "'" + typ + "'"
	}
	query := fmt.Sprintf(`SELECT OWNER, TABLE_NAME FROM ALL_LOBS WHERE OWNER IN (%s)
UNION
SELECT OWNER, TABLE_NAME FROM ALL_TAB_COLUMNS WHERE OWNER IN (%s) AND DATA_TYPE IN (%s)`,
		strings.Join(binds, ", "), strings.Join(typeBinds, ", "), strings.Join(typeList, ", "))

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("querying LOB columns: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var t UserTable
		if err := rows.Scan(&t.Schema, &t.Name); err != nil {
			return fmt.Errorf("scanning LOB column tables: %w", err)
		}
		if _, monitored := wanted[t]; monitored {
			found[t] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterating LOB column tables: %w", err)
	}
	return nil
}

// TableHasLOBStorage reports whether ALL_LOBS has any row for the table. The
// caller is responsible for the container context of db.
func TableHasLOBStorage(ctx context.Context, db DBQuerier, table UserTable) (bool, error) {
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_LOBS WHERE OWNER = :1 AND TABLE_NAME = :2`, table.Schema, table.Name).Scan(&count); err != nil {
		return false, fmt.Errorf("checking LOB storage of %s: %w", table.FullName(), err)
	}
	return count > 0, nil
}
