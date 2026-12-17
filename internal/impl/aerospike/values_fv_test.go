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

package aerospike

import (
	"testing"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFV_Finding_K267 shows that keyID gives one ID for two records: the
// namespace "a\x00b" with the set "c", and the namespace "a" with the set
// "b\x00c", with the same digest. coalesceOps then folds the second write
// into the first record.
func TestFV_Finding_K267(t *testing.T) {
	digest := make([]byte, digestLen)
	k1, err := as.NewKeyWithDigest("a\x00b", "c", nil, digest)
	require.NoError(t, err)
	k2, err := as.NewKeyWithDigest("a", "b\x00c", nil, digest)
	require.NoError(t, err)
	ops := []*pendingOp{newPendingOp(0, k1, opWrite, 0), newPendingOp(1, k2, opWrite, 0)}
	ops[0].setBin("x", 1)
	ops[1].setBin("x", 2)
	assert.Len(t, coalesceOps(ops, true), 2)
}
