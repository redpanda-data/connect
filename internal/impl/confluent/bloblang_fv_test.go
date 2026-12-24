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

	"github.com/redpanda-data/benthos/v4/public/bloblang"
)

// TestFV_FindingS14 calls with_schema_registry_header on a byte slice with
// spare capacity. The function must not change the bytes of its argument.
func TestFV_FindingS14(t *testing.T) {
	exe, err := bloblang.Parse(`root = with_schema_registry_header(7, this)`)
	require.NoError(t, err)

	in := make([]byte, 3, 16)
	copy(in, "abc")
	out, err := exe.Query(in)
	require.NoError(t, err)

	assert.Equal(t, []byte{0, 0, 0, 0, 7, 'a', 'b', 'c'}, out)
	assert.Equal(t, []byte("abc"), in)
}
