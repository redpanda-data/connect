// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package int128

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_K413: FromString of an infinity, which a NUMBER column gets
// from a message string, must give an error and not panic.
func TestFV_Finding_K413(t *testing.T) {
	for _, s := range []string{"inf", "-Inf", "+INF"} {
		for _, scale := range []int32{0, 2} {
			assert.NotPanics(t, func() {
				_, err := FromString(s, 38, scale)
				assert.Error(t, err, "%q scale %d", s, scale)
			}, "%q scale %d", s, scale)
		}
	}
}

// TestFromStringInfNegativeScale: FromString of an infinity with a negative
// scale gives an error and does not panic.
func TestFromStringInfNegativeScale(t *testing.T) {
	for _, s := range []string{"inf", "-Inf"} {
		assert.NotPanics(t, func() {
			_, err := FromString(s, 38, -2)
			assert.Error(t, err, "%q", s)
		}, "%q", s)
	}
}

// TestFV_Finding_K414: FromString of a short string with a large exponent
// must give an error with no allocation of the full integer.
func TestFV_Finding_K414(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := FromString("1e600000000", 38, 0)
	runtime.ReadMemStats(&after)
	assert.Error(t, err)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "bytes allocated")
}

// TestFromStringSlowLargestValues: the exponent check does not reject the
// largest values of a NUMBER(38, 0), and values above them still fail.
func TestFromStringSlowLargestValues(t *testing.T) {
	n, err := FromString("9.9999999999999999999999999999999999999e37", 38, 0)
	assert.NoError(t, err)
	assert.Equal(t, "99999999999999999999999999999999999999", n.String())
	n, err = FromString("-9.9999999999999999999999999999999999999e37", 38, 0)
	assert.NoError(t, err)
	assert.Equal(t, "-99999999999999999999999999999999999999", n.String())
	for _, s := range []string{"1e38", "3.4e38", "3.5e38", "-3.5e38"} {
		n, err := FromString(s, 38, 0)
		assert.Error(t, err, "%q gave %s", s, n)
	}
}

// TestFromStringLargeExponentNegativeScale: FromString of a short string with
// a large exponent and a negative scale gives an error with no allocation of
// the full integer.
func TestFromStringLargeExponentNegativeScale(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := FromString("1e600000000", 38, -2)
	runtime.ReadMemStats(&after)
	assert.Error(t, err)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "bytes allocated")
}
