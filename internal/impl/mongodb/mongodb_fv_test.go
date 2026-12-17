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

package mongodb

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// TestFV_Finding_K247: the error code of a write exception that has only a
// write concern error must not panic.
func TestFV_Finding_K247(t *testing.T) {
	var code int
	require.NotPanics(t, func() {
		code = getMongoErrorCode(mongo.WriteException{WriteConcernError: &mongo.WriteConcernError{Code: 64}})
	})
	assert.NotEqual(t, mongoDuplicateKeyErrCode, code)
}

// TestFV_Finding_K246: a cache document whose value field is not a string
// must give an error, not a panic.
func TestFV_Finding_K246(t *testing.T) {
	doc, err := bson.Marshal(bson.M{"k": "x", "v": int32(5)})
	require.NoError(t, err)
	require.NotPanics(t, func() { _, err = cacheValue(doc, "v") })
	assert.Error(t, err)
}
