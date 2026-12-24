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

package dispatch

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_K850: two contexts made from one parent must each call
// their own closure. The parent has three closures, so its slice has room for
// a fourth, and append on it shares that slot between the two children.
func TestFV_Finding_K850(t *testing.T) {
	var calls []string
	parent := context.Background()
	for range 3 {
		parent = CtxOnTriggerSignal(parent, func() {})
	}
	a := CtxOnTriggerSignal(parent, func() { calls = append(calls, "a") })
	_ = CtxOnTriggerSignal(parent, func() { calls = append(calls, "b") })

	TriggerSignal(a)
	assert.Equal(t, []string{"a"}, calls)
}
