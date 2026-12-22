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

package http

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_K284: an SSE comment (a keep-alive) and extra blank lines are
// valid SSE with no event to dispatch. They must not stop the query.
func TestFV_Finding_K284(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "event: query\ndata: {\"result\":{\"header\":[{\"name\":\"a\",\"type\":\"int\"}]}}\n\n"+
			": keep-alive\n\n\n\ndata: [[1]]\n\n")
	}))
	defer srv.Close()
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)

	c := NewSSEClient(service.MockResources().Logger(), u, "ws", "", "", "")
	require.NoError(t, c.Run("select 1"))
	defer func() { _ = c.Close(t.Context()) }()

	// Read does not block: it gives (nil, nil) while no row is ready and
	// after the end of the stream. Poll it until the row or an error.
	var msg map[string]any
	deadline := time.Now().Add(5 * time.Second)
	for msg == nil && time.Now().Before(deadline) {
		msg, err = c.Read(t.Context())
		require.NoError(t, err)
		if msg == nil {
			time.Sleep(time.Millisecond)
		}
	}
	require.Equal(t, map[string]any{"a": float64(1)}, msg)
}
