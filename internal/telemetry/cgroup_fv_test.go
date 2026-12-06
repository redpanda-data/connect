// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package telemetry

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFV_Finding_K852: cpuMillis must not overflow: a quota of
// MaxInt64/100 microseconds over a period of 100000 is about 9.2e13
// millicores, not a negative number.
func TestFV_Finding_K852(t *testing.T) {
	m, err := cpuMillis(math.MaxInt64/100, 100000)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64/100/100), *m)
}

// TestFV_Finding_K852Guard: when the high word of quota * 1000 is at or
// above the period, the result does not fit in 64 bits. cpuMillis must
// return an error and not panic in the division. The high word of
// MaxInt64 * 1000 is 499.
func TestFV_Finding_K852Guard(t *testing.T) {
	for name, period := range map[string]int64{
		"period 1":                  1,
		"period equal to high word": 499,
	} {
		t.Run(name, func(t *testing.T) {
			var m *int64
			var err error
			require.NotPanics(t, func() { m, err = cpuMillis(math.MaxInt64, period) })
			require.Error(t, err)
			require.Nil(t, m)
		})
	}

	// A period above the high word passes the guard.
	m, err := cpuMillis(math.MaxInt64, 1000)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64), *m)
}
