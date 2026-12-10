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

package azure

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvBlobServer is a Blob service on loopback for the container c. pages maps
// the list marker ("" for the first page) to the blob names of the page and
// its next marker. fail gives the status of the first requests of a path
// (the list of a marker is "list:<marker>").
func fvBlobServer(t *testing.T, pages map[string][2][]string, fail map[string][]int) string {
	t.Helper()
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Path
		if r.URL.Query().Get("comp") == "list" {
			key = "list:" + r.URL.Query().Get("marker")
		}
		mu.Lock()
		if f := fail[key]; len(f) > 0 {
			fail[key] = f[1:]
			mu.Unlock()
			w.WriteHeader(f[0])
			return
		}
		mu.Unlock()
		if r.URL.Query().Get("comp") == "list" {
			p := pages[r.URL.Query().Get("marker")]
			w.Header().Set("Content-Type", "application/xml")
			body := `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="c"><Blobs>`
			for _, n := range p[0] {
				if n == "" {
					body += `<Blob><Properties></Properties></Blob>`
					continue
				}
				body += `<Blob><Name>` + n + `</Name><Properties></Properties></Blob>`
			}
			body += `</Blobs>`
			if len(p[1]) > 0 {
				body += `<NextMarker>` + p[1][0] + `</NextMarker>`
			}
			body += `</EnumerationResults>`
			_, _ = w.Write([]byte(body))
			return
		}
		name := r.URL.Path[len("/acct/c/"):]
		w.Header().Set("Content-Length", fmt.Sprint(len(name)))
		_, _ = w.Write([]byte(name))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// fvReadBlobs reads the blobs of the input until the end, or 20 reads.
func fvReadBlobs(t *testing.T, url string) ([]string, bool) {
	t.Helper()
	pConf, err := bsiSpec().ParseYAML(fmt.Sprintf(`
storage_connection_string: "DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=a2V5;BlobEndpoint=%s/acct;"
container: c
scanner: { to_the_end: {} }
`, url), nil)
	require.NoError(t, err)
	conf, err := bsiConfigFromParsed(pConf)
	require.NoError(t, err)
	a, err := newAzureBlobStorage(conf, service.MockResources().Logger())
	require.NoError(t, err)
	require.NoError(t, a.Connect(t.Context()))
	var got []string
	for range 20 {
		batch, ackFn, err := a.ReadBatch(t.Context())
		if errors.Is(err, service.ErrEndOfInput) {
			return got, true
		}
		if err != nil {
			continue
		}
		for _, m := range batch {
			b, _ := m.AsBytes()
			got = append(got, string(b))
		}
		_ = ackFn(t.Context(), nil)
	}
	return got, false
}

// TestFV_Finding_K378: a listing answer with a blob that has no name (a
// hostile or MITM server) does not panic the input; the blob is skipped.
func TestFV_Finding_K378(t *testing.T) {
	url := fvBlobServer(t, map[string][2][]string{"": {{"", "b1"}, nil}}, map[string][]int{})
	var got []string
	var ended bool
	require.NotPanics(t, func() { got, ended = fvReadBlobs(t, url) })
	assert.True(t, ended)
	assert.Equal(t, []string{"b1"}, got)
}

// TestBlobListNilNameOnLaterPage: a blob with no name on a page after the
// first is skipped too, and the blobs around it are read.
func TestBlobListNilNameOnLaterPage(t *testing.T) {
	url := fvBlobServer(t, map[string][2][]string{
		"":   {{"b1"}, {"m1"}},
		"m1": {{"", "b2"}, nil},
	}, map[string][]int{})
	var got []string
	var ended bool
	require.NotPanics(t, func() { got, ended = fvReadBlobs(t, url) })
	assert.True(t, ended)
	assert.Equal(t, []string{"b1", "b2"}, got)
}

// fvQueueInput gives an azure_queue_storage input on a Queue service on
// loopback that answers each dequeue with the messages of body. The fake
// service records the delete and update calls.
func fvQueueInput(t *testing.T, body string) (*azureQueueStorage, *fakeQueueService) {
	t.Helper()
	fake := newFakeQueueService()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/messages") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><QueueMessagesList>` + body + `</QueueMessagesList>`))
			return
		}
		fake.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return newQueueStorageInputForServer(t, srv), fake
}

// TestQueueDequeueNilFields: a queue message with no text, ID or pop receipt
// is read as an empty message, and the ack deletes only the message that has
// an ID and a pop receipt.
func TestQueueDequeueNilFields(t *testing.T) {
	input, fake := fvQueueInput(t, `<QueueMessage/>`+
		`<QueueMessage><MessageId>a</MessageId><PopReceipt>receipt-a</PopReceipt><MessageText>body-a</MessageText></QueueMessage>`+
		`<QueueMessage><MessageId>b</MessageId><MessageText>body-b</MessageText></QueueMessage>`+
		`<QueueMessage><PopReceipt>receipt-c</PopReceipt><MessageText>body-c</MessageText></QueueMessage>`)

	var batch service.MessageBatch
	var ackFn service.AckFunc
	var err error
	require.NotPanics(t, func() { batch, ackFn, err = input.ReadBatch(t.Context()) })
	require.NoError(t, err)
	var got []string
	for _, m := range batch {
		b, err := m.AsBytes()
		require.NoError(t, err)
		got = append(got, string(b))
	}
	assert.Equal(t, []string{"", "body-a", "body-b", "body-c"}, got)

	require.NotPanics(t, func() { err = ackFn(t.Context(), nil) })
	require.NoError(t, err)
	deleted, updated := fake.snapshot()
	assert.Equal(t, []string{"a"}, deleted)
	assert.Empty(t, updated)
}

// TestQueueNackNilFields: a nack releases the message that has an ID and a
// pop receipt, with or without a text, and leaves the others alone.
func TestQueueNackNilFields(t *testing.T) {
	input, fake := fvQueueInput(t, `<QueueMessage/>`+
		`<QueueMessage><MessageId>a</MessageId><PopReceipt>receipt-a</PopReceipt></QueueMessage>`+
		`<QueueMessage><MessageId>b</MessageId><MessageText>body-b</MessageText></QueueMessage>`)

	batch, ackFn, err := input.ReadBatch(t.Context())
	require.NoError(t, err)
	require.Len(t, batch, 3)

	require.NotPanics(t, func() { err = ackFn(t.Context(), errors.New("processing failed")) })
	require.NoError(t, err)
	deleted, updated := fake.snapshot()
	assert.Empty(t, deleted)
	assert.Equal(t, map[string]string{"a": "0"}, updated)
}
