// Copyright 2024 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"database/sql"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"

	bschema "github.com/redpanda-data/benthos/v4/public/schema"
)

// pgTypeNameToCommonType maps a PostgreSQL type name to a bschema.CommonType.
// The typeName argument is case-insensitive.
//
// NUMERIC and DECIMAL deliberately fall through to a String fallback here —
// callers with access to precision/scale (atttypmod or sql.ColumnType.DecimalSize)
// should issue a Decimal/BigDecimal common via pgNumericToCommon directly,
// bypassing this helper for those types.
func pgTypeNameToCommonType(typeName string) bschema.CommonType {
	switch strings.ToLower(typeName) {
	case "bool", "boolean":
		return bschema.Boolean
	case "int2", "smallint":
		return bschema.Int32
	case "int4", "integer", "int":
		return bschema.Int32
	case "int8", "bigint":
		return bschema.Int64
	case "float4", "real":
		return bschema.Float32
	case "float8", "double precision", "double":
		return bschema.Float64
	case "numeric", "decimal":
		return bschema.String
	case "text", "varchar", "character varying", "char", "bpchar", "name":
		return bschema.String
	case "bytea":
		return bschema.ByteArray
	case "date":
		return bschema.Timestamp
	case "time", "timetz", "time without time zone", "time with time zone":
		return bschema.String
	case "timestamp", "timestamptz", "timestamp without time zone", "timestamp with time zone":
		return bschema.Timestamp
	case "json", "jsonb":
		return bschema.Any
	case "uuid":
		return bschema.String
	default:
		return bschema.Any
	}
}

// isPgNumericType reports whether typeName is Postgres NUMERIC/DECIMAL,
// which is the only type that requires precision/scale-aware mapping in
// this driver.
func isPgNumericType(typeName string) bool {
	switch strings.ToLower(typeName) {
	case "numeric", "decimal":
		return true
	}
	return false
}

// pgNumericModFromAtttypmod decodes Postgres' atttypmod for NUMERIC/DECIMAL.
// Returns precision, scale, and ok=true when the modifier is present.
// Postgres uses -1 for "no modifier" and encodes NUMERIC's modifier as
// ((precision << 16) | scale) + VARHDRSZ where VARHDRSZ = 4. atttypmod
// values less than VARHDRSZ are treated as missing (covers the Postgres
// sentinel and Go zero-value defensively).
func pgNumericModFromAtttypmod(atttypmod int32) (precision, scale int32, ok bool) {
	if atttypmod < 4 {
		return 0, 0, false
	}
	mod := atttypmod - 4
	// The scale is the low 11 bits in two's complement, as PostgreSQL's
	// NUMERIC_TYPMOD_SCALE reads it: PostgreSQL 15 allows a negative scale,
	// which has no fixed-scale decimal form, so it reads as no modifier.
	scale = ((mod & 0x7ff) ^ 1024) - 1024
	if scale < 0 {
		return 0, 0, false
	}
	return (mod >> 16) & 0xFFFF, scale, true
}

// pgNumericToCommon builds a Decimal common when precision/scale is known,
// or BigDecimal otherwise. Returns the Decimal/BigDecimal Common with
// Optional set to the provided flag.
func pgNumericToCommon(name string, precision, scale int32, hasMod, optional bool) bschema.Common {
	if hasMod {
		if c, err := bschema.NewDecimal(name, precision, scale, optional); err == nil {
			return c
		}
	}
	return bschema.NewBigDecimal(name, optional)
}

// pgOIDToTypeName maps PostgreSQL type OIDs that pgtype.NewMap() does not register
// by default to their type names, so they can be resolved by pgTypeNameToCommonType.
var pgOIDToTypeName = map[uint32]string{
	pgtype.TimetzOID: "timetz", // OID 1266 — intentionally omitted from pgtype's default map
}

// relationMessageToSchema converts a RelationMessage to a serialized schema.Common,
// suitable for use as message metadata. Unknown OIDs fall back to string.
func relationMessageToSchema(rel *RelationMessage, typeMap *pgtype.Map) any {
	children := make([]bschema.Common, len(rel.Columns))
	for i, col := range rel.Columns {
		typeName := ""
		if dt, ok := typeMap.TypeForOID(col.DataType); ok {
			typeName = dt.Name
		} else if name, ok := pgOIDToTypeName[col.DataType]; ok {
			typeName = name
		}
		if isPgNumericType(typeName) {
			p, s, ok := pgNumericModFromAtttypmod(col.TypeModifier)
			children[i] = pgNumericToCommon(col.Name, p, s, ok, true)
			continue
		}
		children[i] = bschema.Common{
			Name:     col.Name,
			Type:     pgTypeNameToCommonType(typeName),
			Optional: true,
		}
	}
	c := bschema.Common{
		Name:     rel.RelationName,
		Type:     bschema.Object,
		Optional: false,
		Children: children,
	}
	return c.ToAny()
}

// resolveTypeName resolves a database type name that may be a numeric OID string
// (as returned by pgx/v5 stdlib for unregistered types like timetz) into a
// canonical uppercase type name. Known OIDs are resolved via pgOIDToTypeName;
// all other names are returned as-is.
func resolveTypeName(name string) string {
	if oid, err := strconv.ParseUint(name, 10, 32); err == nil {
		if resolved, ok := pgOIDToTypeName[uint32(oid)]; ok {
			return strings.ToUpper(resolved)
		}
	}
	return name
}

// columnTypesToSchema converts sql.ColumnType slice (from a snapshot query) to a
// serialized schema.Common suitable for use as message metadata.
func columnTypesToSchema(tableName string, columnNames []string, columnTypes []*sql.ColumnType) any {
	children := make([]bschema.Common, len(columnTypes))
	for i, ct := range columnTypes {
		typeName := resolveTypeName(ct.DatabaseTypeName())
		if isPgNumericType(typeName) {
			precision, scale, hasSize := ct.DecimalSize()
			children[i] = pgNumericToCommon(columnNames[i], int32(precision), int32(scale), hasSize, true)
			continue
		}
		children[i] = bschema.Common{
			Name:     columnNames[i],
			Type:     pgTypeNameToCommonType(typeName),
			Optional: true,
		}
	}
	c := bschema.Common{
		Name:     tableName,
		Type:     bschema.Object,
		Optional: false,
		Children: children,
	}
	return c.ToAny()
}
