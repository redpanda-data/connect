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
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/redpanda-data/benthos/v4/public/schema"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/sqlutil"
)

// typeNameSizeSuffix matches the parenthesised size qualifiers Oracle embeds
// in catalog type names, e.g. the "(6)" in TIMESTAMP(6).
var typeNameSizeSuffix = regexp.MustCompile(`\(\d+\)`)

// normalizeOracleTypeName upper-cases a type name and strips any parenthesised
// size qualifiers. ALL_TAB_COLUMNS.DATA_TYPE embeds fractional-seconds
// precision in the type name itself — TIMESTAMP(6), TIMESTAMP(9) WITH TIME
// ZONE, INTERVAL DAY(2) TO SECOND(6) — while the go-ora driver reports bare
// names, so both must be normalised before matching or the two schema sources
// disagree on the same column.
func normalizeOracleTypeName(dataType string) string {
	if strings.IndexByte(dataType, '(') >= 0 {
		dataType = typeNameSizeSuffix.ReplaceAllString(dataType, "")
	}
	return strings.ToUpper(strings.TrimSpace(dataType))
}

// oracleTypeToCommonType maps an Oracle type name to a schema.CommonType. It
// accepts both catalog names (ALL_TAB_COLUMNS.DATA_TYPE, precision qualifiers
// and all) and go-ora driver names (sql.ColumnType.DatabaseTypeName()), since
// the schema cache is populated from both sources and they must agree.
// For NUMBER columns, callers should use replication.NumberToCommon which
// considers precision and scale for a more specific mapping.
func oracleTypeToCommonType(dataType string) schema.CommonType {
	// go-ora's TNSType stringer (v2.9.0) has no entry for the native JSON type
	// (119), so DatabaseTypeName() renders it as "TNSType(119)". Alias it here,
	// before normalisation strips the parenthesised id.
	if dataType == "TNSType(119)" {
		return schema.Any
	}
	switch normalizeOracleTypeName(dataType) {
	case "BINARY_FLOAT", "IBFLOAT", "BFLOAT":
		return schema.Float32
	case "BINARY_DOUBLE", "IBDOUBLE", "BDOUBLE":
		return schema.Float64
	case "RAW", "LONG RAW", "BLOB",
		// go-ora driver names for the same binary types.
		"VARRAW", "LONGRAW", "LONGVARRAW", "OCIBLOBLOCATOR":
		return schema.ByteArray
	case "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE",
		"TIMESTAMPTZ", "TIMESTAMPDTY", "TIMESTAMPTZ_DTY", "TIMESTAMPLTZ_DTY", "TIMESTAMPELTZ":
		return schema.Timestamp
	case "JSON":
		return schema.Any
	default:
		return schema.String
	}
}

// catalogNumberInfo converts ALL_TAB_COLUMNS numeric metadata into the
// (precision, scale, hasDecimalInfo) triple NumberToCommon expects.
// DATA_PRECISION is NULL for NUMBER(*,s) columns — including INTEGER, INT and
// SMALLINT, which are NUMBER(*,0) — while the driver reports Oracle's maximum
// NUMBER precision for the same columns (verified against real Oracle by the
// restart leg of TestIntegrationOracleDBCDCDataTypeConsistency), so
// substitute it to keep the two schema sources identical.
// A NULL scale (bare NUMBER, FLOAT) stays hasDecimalInfo=false → BigDecimal,
// matching the driver's undeclared-scale sentinel.
func catalogNumberInfo(precision, scale sql.NullInt64) (p, s int64, hasDecimalInfo bool) {
	if !precision.Valid && scale.Valid {
		return replication.MaxOracleNumberPrecision, scale.Int64, true
	}
	return precision.Int64, scale.Int64, precision.Valid && scale.Valid
}

// columnToCommon maps one column's reported type metadata to its common schema
// type. It is the single mapping point for BOTH schema sources — catalog
// refreshes (fetchTableSchema, from ALL_TAB_COLUMNS) and snapshot seeding
// (seedFromColumnMeta, from driver column metadata) — so the two cannot drift
// through duplicated mapping logic. The sources still feed different type-name
// spellings and numeric metadata, so every spelling must be enumerated in
// oracleTypeToCommonType; that agreement is pinned by
// TestOracleSchemaSourceParity and TestSnapshotScannerSchemaParity. Divergence
// here is what caused snapshot and streaming messages to register conflicting
// Schema Registry schemas.
func columnToCommon(name, typeName string, precision, scale int64, hasDecimalInfo bool, mode replication.UnboundedNumberMode) schema.Common {
	if isNumberType(typeName) {
		return replication.NumberToCommon(name, precision, scale, hasDecimalInfo, mode)
	}
	c := schema.Common{
		Name:     name,
		Type:     oracleTypeToCommonType(typeName),
		Optional: true,
	}
	if c.Type == schema.Timestamp {
		c.Logical = oracleTimestampLogical(typeName)
	}
	return c
}

// oracleTimestampLogical returns the timestamp parameters for a Timestamp
// column. TIMESTAMP types use micros so TIMESTAMP(6) isn't truncated to
// millis; precision above 6 is still truncated. DATE has no fractional
// seconds, so it keeps the millis default.
func oracleTimestampLogical(typeName string) *schema.LogicalParams {
	if normalizeOracleTypeName(typeName) == "DATE" {
		return nil
	}
	return &schema.LogicalParams{
		Timestamp: &schema.TimestampParams{Unit: schema.TimeUnitMicros, AdjustToUTC: true},
	}
}

// isNumberType reports whether dataType is one of Oracle's numeric type names
// that should use precision/scale-aware mapping.
func isNumberType(dataType string) bool {
	switch normalizeOracleTypeName(dataType) {
	case "NUMBER", "INTEGER", "INT", "SMALLINT", "FLOAT":
		return true
	}
	return false
}

// ---------------------------------------------------------------------------
// Schema cache
// ---------------------------------------------------------------------------

// schemaCache holds per-table schema entries and performs addition-only drift
// detection: if an event references a column not in the cached schema, the
// cache is refreshed from ALL_TAB_COLUMNS.
//
// In CDB mode (pdbName != ""), each cache-miss refresh switches a dedicated
// *sql.Conn to the PDB context (ALTER SESSION SET CONTAINER) before running the
// catalog query, then switches back. Avoids both CDB_* view privilege issues and
// separate-connection login issues.
type schemaCache struct {
	mu         sync.Mutex
	schemas    map[string]*cachedSchema
	seededMeta map[string][]replication.ColumnMeta // last ColumnMeta each table was seeded with
	db         *sql.DB
	pdbName    string // non-empty in CDB mode; triggers ALTER SESSION SET CONTAINER per refresh
	log        *service.Logger
	numberMode replication.UnboundedNumberMode // typing of unbounded NUMBER columns, shared by catalog refresh and snapshot seeding
	// onLOBColumn is called, with the cache mutex held, when a catalog refresh
	// finds a LOB-backed column on a table, or can't tell. It is set once
	// before streaming starts and is nil until then.
	onLOBColumn func(table replication.UserTable, reason string)
}

type cachedSchema struct {
	schema     any                      // serialised schema.Common returned by ToAny()
	keys       map[string]struct{}      // column names for O(1) membership checks
	colTypes   map[string]schema.Common // column name → Common for value coercion (carries decimal precision/scale)
	hasLOBType bool                     // a column is a CLOB, NCLOB, BLOB or XMLTYPE
}

// newSchemaCache creates a schemaCache. db is used for on-demand cache-miss refreshes.
// pdbName is non-empty when connected to CDB$ROOT and monitoring a specific PDB; the cache
// will switch the session to that PDB for each catalog query.
func newSchemaCache(db *sql.DB, pdbName string, numberMode replication.UnboundedNumberMode, log *service.Logger) *schemaCache {
	return &schemaCache{
		schemas:    make(map[string]*cachedSchema),
		seededMeta: make(map[string][]replication.ColumnMeta),
		db:         db,
		pdbName:    pdbName,
		log:        log,
		numberMode: numberMode,
	}
}

// fetchTableSchema queries ALL_TAB_COLUMNS for the given table.
// The caller is responsible for ensuring the db/conn is in the correct container context.
func fetchTableSchema(ctx context.Context, db interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}, table replication.UserTable, mode replication.UnboundedNumberMode,
) (*cachedSchema, error) {
	query := `SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE
FROM ALL_TAB_COLUMNS
WHERE OWNER = :1 AND TABLE_NAME = :2
ORDER BY COLUMN_ID`

	rows, err := db.QueryContext(ctx, query, table.Schema, table.Name)
	if err != nil {
		return nil, fmt.Errorf("querying column metadata for %s.%s: %w", table.Schema, table.Name, err)
	}
	defer rows.Close()

	var (
		children []schema.Common
		keySet   = make(map[string]struct{})
		colTypes = make(map[string]schema.Common)

		hasLOBType bool
	)
	for rows.Next() {
		var (
			colName   string
			dataType  string
			precision sql.NullInt64
			scale     sql.NullInt64
		)
		if err := rows.Scan(&colName, &dataType, &precision, &scale); err != nil {
			return nil, fmt.Errorf("scanning column metadata: %w", err)
		}

		p, s, hasInfo := catalogNumberInfo(precision, scale)
		common := columnToCommon(colName, dataType, p, s, hasInfo, mode)

		children = append(children, common)
		keySet[colName] = struct{}{}
		colTypes[colName] = common
		hasLOBType = hasLOBType || replication.IsLOBBackedType(normalizeOracleTypeName(dataType))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating column metadata: %w", err)
	}
	if len(children) == 0 {
		return nil, fmt.Errorf("no columns found for %s.%s in ALL_TAB_COLUMNS", table.Schema, table.Name)
	}

	c := schema.Common{
		Name:     table.Name,
		Type:     schema.Object,
		Optional: false,
		Children: children,
	}
	return &cachedSchema{schema: c.ToAny(), keys: keySet, colTypes: colTypes, hasLOBType: hasLOBType}, nil
}

// schemaForEvent returns the schema for the given table, refreshing the cache
// when eventKeys contains a column name not present in the stored schema.
// If a refresh fails but a prior schema exists, the old schema is returned
// alongside the error so callers can degrade gracefully.
//
// The mutex is held for the full duration including any DB query on drift.
// This is intentional: it avoids TOCTOU races and is acceptable because
// drift is rare (only on column additions). The tradeoff is that a slow
// catalog query during drift will stall all concurrent Publish() calls.
// columnTypeInfo holds the type metadata needed for streaming value coercion.
type columnTypeInfo struct {
	colTypes map[string]schema.Common
}

func (sc *schemaCache) schemaForEvent(ctx context.Context, table replication.UserTable, eventKeys []string) (any, *columnTypeInfo, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	tableKey := table.Schema + "." + table.Name

	if cached, exists := sc.schemas[tableKey]; exists {
		allKnown := true
		for _, k := range eventKeys {
			if _, ok := cached.keys[k]; !ok {
				allKnown = false
				break
			}
		}
		if allKnown {
			return cached.schema, &columnTypeInfo{cached.colTypes}, nil
		}
		sc.log.Debugf("Schema drift detected for %s: refreshing after unknown column in event", tableKey)
	}

	var (
		fresh *cachedSchema
		err   error
	)
	if sc.pdbName != "" {
		// CDB mode: get a dedicated connection and switch to the PDB container
		// before querying ALL_TAB_COLUMNS.
		conn, connErr := sc.db.Conn(ctx)
		if connErr != nil {
			if existing, exists := sc.schemas[tableKey]; exists {
				sc.log.Warnf("Failed to get connection for schema refresh of %s, using cached version: %v", tableKey, connErr)
				return existing.schema, &columnTypeInfo{existing.colTypes}, connErr
			}
			return nil, nil, connErr
		}
		defer conn.Close()
		if _, execErr := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+sc.pdbName); execErr != nil {
			if existing, exists := sc.schemas[tableKey]; exists {
				sc.log.Warnf("Failed to switch to PDB %s for schema refresh of %s, using cached version: %v", sc.pdbName, tableKey, execErr)
				return existing.schema, &columnTypeInfo{existing.colTypes}, execErr
			}
			return nil, nil, execErr
		}
		defer func() {
			if _, resetErr := conn.ExecContext(context.Background(), "ALTER SESSION SET CONTAINER = CDB$ROOT"); resetErr != nil {
				sc.log.Errorf("Failed to reset session back to CDB$ROOT after schema refresh: %v", resetErr)
			}
		}()
		fresh, err = fetchTableSchema(ctx, conn, table, sc.numberMode)
		if err == nil {
			sc.checkLOBColumn(ctx, conn, table, fresh)
		}
	} else {
		fresh, err = fetchTableSchema(ctx, sc.db, table, sc.numberMode)
		if err == nil {
			sc.checkLOBColumn(ctx, sc.db, table, fresh)
		}
	}
	if err != nil {
		if existing, exists := sc.schemas[tableKey]; exists {
			sc.log.Warnf("Failed to refresh schema for %s, using cached version: %v", tableKey, err)
			return existing.schema, &columnTypeInfo{existing.colTypes}, err
		}
		return nil, nil, err
	}

	sc.schemas[tableKey] = fresh
	return fresh.schema, &columnTypeInfo{fresh.colTypes}, nil
}

// setOnLOBColumn sets the callback for tables found to have a LOB-backed column
// on refresh.
func (sc *schemaCache) setOnLOBColumn(fn func(table replication.UserTable, reason string)) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.onLOBColumn = fn
}

// checkLOBColumn tells onLOBColumn if a refreshed table has a LOB-backed
// column. A failed ALL_LOBS query counts as a LOB column, as the reader must
// then keep re-mining. The caller must hold sc.mu and have db in the right
// container context.
func (sc *schemaCache) checkLOBColumn(ctx context.Context, db replication.DBQuerier, table replication.UserTable, fresh *cachedSchema) {
	if sc.onLOBColumn == nil {
		return
	}
	if fresh.hasLOBType {
		sc.onLOBColumn(table, fmt.Sprintf("table %s has a LOB or XML column", table.FullName()))
		return
	}
	hasLOB, err := replication.TableHasLOBStorage(ctx, db, table)
	if err != nil {
		sc.log.Warnf("Checking %s for LOB columns failed, re-mining open transactions: %v", table.FullName(), err)
		sc.onLOBColumn(table, fmt.Sprintf("LOB columns of table %s could not be checked", table.FullName()))
		return
	}
	if hasLOB {
		sc.onLOBColumn(table, fmt.Sprintf("table %s has LOB storage", table.FullName()))
	}
}

// seedFromColumnMeta caches table's schema from snapshot column metadata,
// overriding any existing entry. It's called for every snapshot row, so it
// skips the rebuild when meta matches the last meta seeded for the table by
// content, since each snapshot page builds its own slice.
//
// The match is against the last seeded meta, not the cached schema, so a
// schema replaced by schemaForEvent's catalog refresh isn't restored by a
// later seed with the same columns.
func (sc *schemaCache) seedFromColumnMeta(table replication.UserTable, meta []replication.ColumnMeta) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	tableKey := table.Schema + "." + table.Name

	if sameColumnMeta(sc.seededMeta[tableKey], meta) {
		return
	}
	sc.seededMeta[tableKey] = meta

	children := make([]schema.Common, 0, len(meta))
	keySet := make(map[string]struct{}, len(meta))
	colTypes := make(map[string]schema.Common, len(meta))
	for _, m := range meta {
		common := columnToCommon(m.Name, m.TypeName, m.Precision, m.Scale, m.HasDecimalSize, sc.numberMode)
		children = append(children, common)
		keySet[m.Name] = struct{}{}
		colTypes[m.Name] = common
	}

	c := schema.Common{
		Name:     table.Name,
		Type:     schema.Object,
		Optional: false,
		Children: children,
	}
	sc.schemas[tableKey] = &cachedSchema{schema: c.ToAny(), keys: keySet, colTypes: colTypes}
}

// sameColumnMeta reports whether a and b describe the same columns. Comparing the
// first element's address first makes the common same-slice case O(1).
func sameColumnMeta(a, b []replication.ColumnMeta) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 || &a[0] == &b[0] {
		return true
	}
	return slices.Equal(a, b)
}

// ---------------------------------------------------------------------------
// Streaming value coercion
// ---------------------------------------------------------------------------

// coerceStreamingValues converts values from LogMiner SQL_REDO parsing to their
// proper Go types based on schema column metadata. This ensures type
// consistency between snapshot (which returns native Go types via sql.Scan) and
// streaming (whose redo values arrive as quoted strings, bare int64 integer
// literals, or json.Number floats depending on the value and Oracle version).
//
// All numeric inputs — string, int64, or json.Number — are routed through the
// shared sqlutil.CoerceToCommon so that Int64 columns become int64,
// Float32/Float64 become float64, and Decimal/BigDecimal become canonical
// decimal strings. In particular a bare integer literal (int64) destined for a
// Decimal column is canonicalised to a string rather than leaking as a JSON
// number, which downstream Avro string-field encoding rejects.
//
// The data map is mutated in place. On a recoverable parse failure the original
// value is preserved and a warning is logged.
func coerceStreamingValues(data map[string]any, info *columnTypeInfo, log *service.Logger) {
	if info == nil {
		return
	}
	for col, val := range data {
		c, known := info.colTypes[col]
		if !known {
			continue
		}
		coerced, err := sqlutil.CoerceToCommon(c, val)
		if err != nil {
			log.Warnf("coerce %s: %v", col, err)
			continue
		}
		data[col] = coerced
	}
}
