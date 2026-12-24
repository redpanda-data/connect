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

package typed

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_Finding_K851: the copylocks check of go vet looks for a type with
// both a Lock and an Unlock method, so noCopy must have Unlock (not UnLock)
// for vet to report a copy of an AtomicValue.
func TestFV_Finding_K851(t *testing.T) {
	typ := reflect.TypeFor[*noCopy]()
	_, hasLock := typ.MethodByName("Lock")
	_, hasUnlock := typ.MethodByName("Unlock")
	assert.True(t, hasLock)
	assert.True(t, hasUnlock)
}
