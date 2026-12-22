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

// maxOwnersPerLOBQuery keeps the owner IN list under Oracle's 1000 limit.
const maxOwnersPerLOBQuery = 400

// lobBackedTypes are the column types stored as LOBs.
var lobBackedTypes = []string{"CLOB", "NCLOB", "BLOB", "XMLTYPE"}

// IsLOBBackedType reports whether a normalised DATA_TYPE is a LOB or XML type.
func IsLOBBackedType(dataType string) bool {
	return slices.Contains(lobBackedTypes, dataType)
}

// LOBColumnTables describes the monitored tables that have a LOB-backed column.
type LOBColumnTables struct {
	// Count is how many there are.
	Count int
	// Example is the full name of one, or empty.
	Example string
}

// DetectLOBColumnTables finds which tables have a CLOB, NCLOB, BLOB or XMLTYPE
// column, or any LOB storage in ALL_LOBS (which also covers hidden LOBs such as
// extended VARCHAR2 and JSON).
//
// It queries by owner and intersects with tables, so the query does not grow
// with the table count. The caller sets the container context of db.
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
// caller sets the container context of db.
func TableHasLOBStorage(ctx context.Context, db DBQuerier, table UserTable) (bool, error) {
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_LOBS WHERE OWNER = :1 AND TABLE_NAME = :2`, table.Schema, table.Name).Scan(&count); err != nil {
		return false, fmt.Errorf("checking LOB storage of %s: %w", table.FullName(), err)
	}
	return count > 0, nil
}
