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

package sql

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_K21: a stored row whose metadata length is more than the
// bytes that follow must give errFailedParse, not a panic of ReadBatch.
func TestFV_Finding_K21(t *testing.T) {
	row := []byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 5}
	assert.NotPanics(t, func() {
		_, _, err := readBatch(row)
		assert.ErrorIs(t, err, errFailedParse)
	})
}

// TestFV_Finding_K22: the message count of a stored row must not size an
// allocation larger than the row can hold.
func TestFV_Finding_K22(t *testing.T) {
	row := []byte{0, 0, 0, 0, 0x01, 0, 0, 0}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _, err := readBatch(row)
	runtime.ReadMemStats(&after)
	assert.ErrorIs(t, err, errFailedParse)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}
