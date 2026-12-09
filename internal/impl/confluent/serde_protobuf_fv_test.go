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

package confluent

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFV_FindingS13 feeds message index headers from the payload of a Kafka
// record to readMessageIndexes. A negative or huge count must not panic, and
// a negative index must be an error (the decoder uses it as a slice index).
func TestFV_FindingS13(t *testing.T) {
	for name, payload := range map[string][]byte{
		"count -1":           {0x01},
		"count 2^62":         {0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01},
		"count 1, index -1":  {0x02, 0x01},
		"count 3, one index": {0x06, 0x00},
		"count 1, index -2":  {0x02, 0x03},
	} {
		t.Run(name, func(t *testing.T) {
			var err error
			assert.NotPanics(t, func() { _, _, err = readMessageIndexes(payload) })
			assert.Error(t, err)
		})
	}
}

// TestFV_FindingS13Boundary: a count equal to the number of bytes that are
// left (two indexes of one byte each, nothing after) is valid.
func TestFV_FindingS13Boundary(t *testing.T) {
	read, idxs, err := readMessageIndexes([]byte{0x04, 0x00, 0x02})
	require.NoError(t, err)
	assert.Equal(t, 3, read)
	assert.Equal(t, []int{0, 1}, idxs)
}
