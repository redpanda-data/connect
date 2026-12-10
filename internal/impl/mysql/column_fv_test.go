// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package mysql

import (
	"testing"

	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/stretchr/testify/require"
)

// TestFV_Finding_C215: a JSON column with an empty document (go-mysql gives
// an empty []byte) maps to null; it must not stop the stream.
func TestFV_Finding_C215(t *testing.T) {
	col := schema.TableColumn{Name: "doc", Type: schema.TYPE_JSON, RawType: "json"}
	v, err := mapMessageColumn([]byte{}, col)
	require.NoError(t, err)
	require.Nil(t, v)
	v, err = mapMessageColumn([]byte(`{"a":1}`), col)
	require.NoError(t, err)
	require.NotNil(t, v)
}

// TestC215_EmptyString: an empty string for a JSON column maps to null.
func TestC215_EmptyString(t *testing.T) {
	col := schema.TableColumn{Name: "doc", Type: schema.TYPE_JSON, RawType: "json"}
	v, err := mapMessageColumn("", col)
	require.NoError(t, err)
	require.Nil(t, v)
}

// TestC215_WrongType: a value that is not a string or a []byte still gives
// the type error.
func TestC215_WrongType(t *testing.T) {
	col := schema.TableColumn{Name: "doc", Type: schema.TYPE_JSON, RawType: "json"}
	_, err := mapMessageColumn(int64(1), col)
	require.ErrorContains(t, err, "expected string value for json column")
}
