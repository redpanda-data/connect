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

package opensearch

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opensearch-project/opensearch-go/v3/opensearchapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvOnFailure calls the OnFailure of a bulk request of the action with the
// item and gives the errors that it reports.
func fvOnFailure(t *testing.T, action string, item opensearchapi.BulkRespItem) []error {
	t.Helper()
	var failed []error
	r, err := buildBulkableRequest(&pendingBulkIndex{Action: action, Index: "foo", ID: "x", Payload: []byte(`{}`)}, func(err error) {
		failed = append(failed, err)
	})
	require.NoError(t, err)
	require.NotPanics(t, func() {
		r.OnFailure(t.Context(), *r, item, nil)
	})
	return failed
}

// TestFV_Finding_K621: the bulk indexer calls OnFailure for a status above
// 201 with no error object, which is the answer to a delete of a missing
// document (404, not_found). OnFailure reads biri.Error.Type and panics in a
// worker goroutine, which stops the process.
func TestFV_Finding_K621(t *testing.T) {
	var failed []error
	r, err := buildBulkableRequest(&pendingBulkIndex{Action: "delete", Index: "foo", ID: "gone"}, func(err error) {
		failed = append(failed, err)
	})
	require.NoError(t, err)
	assert.NotPanics(t, func() {
		r.OnFailure(t.Context(), *r, opensearchapi.BulkRespItem{Status: 404, Result: "not_found"}, nil)
	})
	assert.Empty(t, failed, "a delete of a missing document is done, as in the elasticsearch outputs")
}

// TestOpensearchOnFailureNilErrorIndex: a status above 201 with no error
// object on an index action fails the message with the status.
func TestOpensearchOnFailureNilErrorIndex(t *testing.T) {
	failed := fvOnFailure(t, "index", opensearchapi.BulkRespItem{Status: 429})
	require.Len(t, failed, 1)
	assert.EqualError(t, failed[0], "status 429")
}

// TestOpensearchOnFailureUpdate404NoError: only a delete is done on a 404
// with no error object. An update of a missing document fails the message.
func TestOpensearchOnFailureUpdate404NoError(t *testing.T) {
	for _, action := range []string{"update", "index"} {
		failed := fvOnFailure(t, action, opensearchapi.BulkRespItem{Status: 404, Result: "not_found"})
		require.Len(t, failed, 1, action)
		assert.EqualError(t, failed[0], "status 404", action)
	}
}

// TestOpensearchOnFailureDeleteOtherStatus: a delete with no error object and
// a status other than 404 fails the message.
func TestOpensearchOnFailureDeleteOtherStatus(t *testing.T) {
	failed := fvOnFailure(t, "delete", opensearchapi.BulkRespItem{Status: 409})
	require.Len(t, failed, 1)
	assert.EqualError(t, failed[0], "status 409")
}

// TestOpensearchOnFailureErrorObject: an item with an error object fails the
// message with the type and the reason, also for a delete that gets 404.
func TestOpensearchOnFailureErrorObject(t *testing.T) {
	var item opensearchapi.BulkRespItem
	require.NoError(t, json.Unmarshal([]byte(`{"status":404,"error":{"type":"index_not_found_exception","reason":"no such index [foo]"}}`), &item))
	require.NotNil(t, item.Error)
	for _, action := range []string{"delete", "index"} {
		failed := fvOnFailure(t, action, item)
		require.Len(t, failed, 1, action)
		assert.EqualError(t, failed[0], "index_not_found_exception: no such index [foo]", action)
	}

	item.Error.Type = ""
	failed := fvOnFailure(t, "index", item)
	require.Len(t, failed, 1)
	assert.EqualError(t, failed[0], "status 404: no such index [foo]")
}

// TestOpensearchDeleteMissingDocAcks: the cluster answers a delete of a
// missing document with 404 and no error object. WriteBatch returns no error.
func TestOpensearchDeleteMissingDocAcks(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"took":1,"errors":false,"items":[{"delete":{"_index":"foo","_id":"gone","status":404,"result":"not_found"}}]}`)
	}))
	defer ts.Close()

	pConf, err := OutputSpec().ParseYAML(`
urls: [ "`+ts.URL+`" ]
index: foo
id: gone
action: delete
`, nil)
	require.NoError(t, err)
	o, err := OutputFromParsed(pConf, service.MockResources())
	require.NoError(t, err)
	require.NoError(t, o.Connect(t.Context()))

	require.NoError(t, o.WriteBatch(t.Context(), service.MessageBatch{service.NewMessage([]byte(`{}`))}))
}
