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

package changelog

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
)

// TestFV_Finding_P1: diff gives the same changelog for the same values. The
// keys "x.y" and x then y have the same dotted path text, and the sort by
// that text alone leaves their order to the map iteration of the library.
func TestFV_Finding_P1(t *testing.T) {
	exe, err := bloblang.Parse(`root = this.a.diff(this.b)`)
	require.NoError(t, err)
	in := func() map[string]any {
		return map[string]any{
			"a": map[string]any{"x.y": int64(1), "x": map[string]any{"y": int64(1)}},
			"b": map[string]any{"x.y": int64(2), "x": map[string]any{"y": int64(2)}},
		}
	}
	first, err := exe.Query(in())
	require.NoError(t, err)
	for range 100 {
		res, err := exe.Query(in())
		require.NoError(t, err)
		require.Equal(t, first, res)
	}
}
