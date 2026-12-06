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

package pusher

import (
	"context"
	"encoding/json"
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

type fvBatchEvent struct {
	Channel string `json:"channel"`
	Name    string `json:"name"`
	Data    string `json:"data"`
}

// fvPusher starts a fake Pusher API that records the events of each
// batch_events request, and a pusherWriter that sends to it.
func fvPusher(t *testing.T, channel string) (*pusherWriter, func() [][]fvBatchEvent) {
	t.Helper()
	var mu sync.Mutex
	var reqs [][]fvBatchEvent
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Batch []fvBatchEvent `json:"batch"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		reqs = append(reqs, body.Batch)
		mu.Unlock()
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)

	ch, err := service.NewInterpolatedString(channel)
	require.NoError(t, err)
	p := &pusherWriter{log: service.MockResources().Logger(), event: "ev", appID: "1", key: "k", secret: "s", channel: ch}
	require.NoError(t, p.Connect(context.Background()))
	p.client.Host = strings.TrimPrefix(srv.URL, "http://")
	return p, func() [][]fvBatchEvent {
		mu.Lock()
		defer mu.Unlock()
		return reqs
	}
}

// TestFV_Finding_K72: the Pusher batch_events API takes at most 10 events
// in one request, so a batch of 11 messages must go in more than one request.
func TestFV_Finding_K72(t *testing.T) {
	p, reqs := fvPusher(t, "c")
	var b service.MessageBatch
	for i := range 11 {
		b = append(b, service.NewMessage(fmt.Appendf(nil, "m%d", i)))
	}
	require.NoError(t, p.WriteBatch(context.Background(), b))
	n := 0
	for _, r := range reqs() {
		assert.LessOrEqual(t, len(r), 10)
		n += len(r)
	}
	assert.Equal(t, 11, n)
}

// TestFV_Finding_K72Partial: when a request after the first fails, the
// messages of the requests that Pusher took are not sent again: WriteBatch
// fails only the messages of the failed request and of the later ones.
func TestFV_Finding_K72Partial(t *testing.T) {
	var mu sync.Mutex
	reqs := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		reqs++
		n := reqs
		mu.Unlock()
		if n == 2 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)
	p, _ := fvPusher(t, "c")
	p.client.Host = strings.TrimPrefix(srv.URL, "http://")
	var b service.MessageBatch
	for i := range 25 {
		b = append(b, service.NewMessage(fmt.Appendf(nil, "m%d", i)))
	}
	idx := b.Index()
	err := p.WriteBatch(context.Background(), b)
	require.Error(t, err)
	var bErr *service.BatchError
	require.ErrorAs(t, err, &bErr, "a plain error makes the engine send the whole batch again")
	var failed []int
	bErr.WalkMessagesIndexedBy(idx, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed = append(failed, i)
		}
		return true
	})
	want := make([]int, 0, 15)
	for i := 10; i < 25; i++ {
		want = append(want, i)
	}
	assert.Equal(t, want, failed)
}

// TestFV_Finding_K72FirstRequestFails: when the first request fails, no
// message was sent, so WriteBatch returns the plain error and not a
// BatchError.
func TestFV_Finding_K72FirstRequestFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	p, _ := fvPusher(t, "c")
	p.client.Host = strings.TrimPrefix(srv.URL, "http://")
	var b service.MessageBatch
	for i := range 25 {
		b = append(b, service.NewMessage(fmt.Appendf(nil, "m%d", i)))
	}
	err := p.WriteBatch(context.Background(), b)
	require.Error(t, err)
	var bErr *service.BatchError
	assert.NotErrorAs(t, err, &bErr)
}
