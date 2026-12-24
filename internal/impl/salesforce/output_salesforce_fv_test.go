// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package salesforce

import (
	"bytes"
	"encoding/csv"
	"testing"

	"github.com/stretchr/testify/require"
)

// fvParseCSV parses the CSV of recordsToCSV into one map for each row,
// with the columns that have a value.
func fvParseCSV(t *testing.T, data []byte) []map[string]string {
	t.Helper()
	if len(data) == 0 {
		return []map[string]string{}
	}
	rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	require.NoError(t, err)
	out := []map[string]string{}
	for _, r := range rows[1:] {
		m := map[string]string{}
		for i, h := range rows[0] {
			if r[i] != "" {
				m[h] = r[i]
			}
		}
		out = append(out, m)
	}
	return out
}

// TestFV_Finding_C302: recordsToCSV takes the CSV columns from the first
// record only. A field that only a later record has is not in the CSV, and
// the bulk job never writes it.
func TestFV_Finding_C302(t *testing.T) {
	data, err := recordsToCSV([]map[string]any{{"Name": "a"}, {"Name": "b", "Phone": "555"}})
	require.NoError(t, err)
	require.Equal(t, []map[string]string{{"Name": "a"}, {"Name": "b", "Phone": "555"}}, fvParseCSV(t, data),
		"the Phone field of the second record is lost")
}
