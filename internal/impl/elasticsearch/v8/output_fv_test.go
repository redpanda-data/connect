// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package elasticsearch

import (
	"testing"

	"github.com/elastic/go-elasticsearch/v8/typedapi/types"
	"github.com/elastic/go-elasticsearch/v8/typedapi/types/enums/operationtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_K67: Reason of an error item is optional in the bulk
// response; an error item with no reason panics in bulkItemErrors.
func TestFV_Finding_K67(t *testing.T) {
	batch := service.MessageBatch{service.NewMessage([]byte(`{}`))}
	items := []map[operationtype.OperationType]types.ResponseItem{
		{operationtype.Index: {Status: 500, Error: &types.ErrorCause{Type: "illegal_state_exception"}}},
	}
	assert.NotPanics(t, func() {
		assert.NotNil(t, bulkItemErrors(batch, items))
	}, "an error item with no reason must fail its message")
}

// TestBulkItemErrorsNilReasonText: an error item with no reason fails its
// message, and only that one, with the error type as the error text.
func TestBulkItemErrorsNilReasonText(t *testing.T) {
	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"a":0}`)),
		service.NewMessage([]byte(`{"a":1}`)),
	}
	items := []map[operationtype.OperationType]types.ResponseItem{
		{operationtype.Index: {Status: 201}},
		{operationtype.Index: {Status: 500, Error: &types.ErrorCause{Type: "illegal_state_exception"}}},
	}
	indexer := batch.Index()
	batchErr := bulkItemErrors(batch, items)
	require.NotNil(t, batchErr)
	failed := map[int]string{}
	batchErr.WalkMessagesIndexedBy(indexer, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed[i] = err.Error()
		}
		return true
	})
	assert.Equal(t, map[int]string{1: "illegal_state_exception"}, failed)
}

// TestBulkItemErrorsReasonKept: an error item with a reason keeps the
// reason as the error text.
func TestBulkItemErrorsReasonKept(t *testing.T) {
	batch := service.MessageBatch{service.NewMessage([]byte(`{}`))}
	items := []map[operationtype.OperationType]types.ResponseItem{
		{operationtype.Index: {Status: 400, Error: &types.ErrorCause{Type: "t", Reason: new("r")}}},
	}
	batchErr := bulkItemErrors(batch, items)
	require.NotNil(t, batchErr)
	assert.EqualError(t, batchErr, "r")
}
