// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package mssqlserver

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/mssqlserver/replication"
)

// TestFV_Finding_C10: an LSN is 10 bytes (varbinary(10)), and the stream
// compares LSNs as bytes, which is the LSN order only for values of one
// length. A stored value of another length (a cache key that another input
// also uses, or a value written by hand) must be refused, not used as the
// resume position.
func TestFV_Finding_C10(t *testing.T) {
	res := service.MockResources(service.MockResourcesOptAddCache("fv_cache"))
	require.NoError(t, res.AccessCache(t.Context(), "fv_cache", func(c service.Cache) {
		require.NoError(t, c.Set(t.Context(), "lsn", []byte("bin.000001@0000"), nil))
	}))
	i := &sqlServerCDCInput{cfg: &config{lsnCache: "fv_cache", lsnCacheKey: "lsn"}, res: res}
	_, err := i.getCachedLSN(t.Context())
	assert.Error(t, err)
}

// fvCachedLSN stores val under the checkpoint key and reads it back with
// getCachedLSN.
func fvCachedLSN(t *testing.T, val []byte) (replication.LSN, error) {
	t.Helper()
	res := service.MockResources(service.MockResourcesOptAddCache("fv_cache"))
	require.NoError(t, res.AccessCache(t.Context(), "fv_cache", func(c service.Cache) {
		require.NoError(t, c.Set(t.Context(), "lsn", val, nil))
	}))
	i := &sqlServerCDCInput{cfg: &config{lsnCache: "fv_cache", lsnCacheKey: "lsn"}, res: res}
	return i.getCachedLSN(t.Context())
}

// TestC10_GetCachedLSNAccepts10Bytes: a stored 10-byte value is still the
// resume LSN, unchanged.
func TestC10_GetCachedLSNAccepts10Bytes(t *testing.T) {
	want := []byte{0, 0, 0, 0x2a, 0, 0, 0x01, 0xb0, 0, 0x03}
	lsn, err := fvCachedLSN(t, want)
	require.NoError(t, err)
	assert.Equal(t, replication.LSN(want), lsn)
}

// TestC10_GetCachedLSNShort: a stored value one byte short of an LSN is
// refused with an error that names the checkpoint key.
func TestC10_GetCachedLSNShort(t *testing.T) {
	_, err := fvCachedLSN(t, []byte{0, 0, 0, 0x2a, 0, 0, 0x01, 0xb0, 0})
	assert.ErrorContains(t, err, `key "lsn"`)
}
