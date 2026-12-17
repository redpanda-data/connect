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

package cohere

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvServer is a Cohere API whose path gives the JSON responses of script in
// call order (nil and the end of the script are HTTP 400, which the client
// does not retry). Each request body goes to bodies.
func fvServer(t *testing.T, path string, script []any) (string, *[]map[string]any) {
	t.Helper()
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, path, r.URL.Path)
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		bodies = append(bodies, body)
		if len(bodies) > len(script) || script[len(bodies)-1] == nil {
			http.Error(w, "no response", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(script[len(bodies)-1]))
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &bodies
}

// fvToolChat is a cohere_chat processor against the responses of script,
// with max_tool_calls max and the tool "a" whose pipeline fails with "ran",
// so an error that holds "ran" shows that the tool ran.
func fvToolChat(t *testing.T, maxCalls int, script []any) *chatProcessor {
	t.Helper()
	url, _ := fvServer(t, "/v2/chat", script)
	conf, err := chatProcessorConfig().ParseYAML(fmt.Sprintf(`
base_url: %s
api_key: k
model: command-r
max_tool_calls: %d
tools:
  - name: a
    description: d
    parameters:
      properties: {}
    processors:
      - mapping: 'root = throw("ran")'
`, url, maxCalls), nil)
	require.NoError(t, err)
	p, err := makeChatProcessor(conf, service.MockResources())
	require.NoError(t, err)
	return p.(*chatProcessor)
}

// TestFV_Finding_K594: a 200 response with no message (an LLM gateway that
// answers with an error body) gives a nil resp.Message, and Process panics.
func TestFV_Finding_K594(t *testing.T) {
	p := fvToolChat(t, 3, []any{map[string]any{"id": "r", "finish_reason": "COMPLETE"}})
	assert.NotPanics(t, func() {
		_, err := p.Process(t.Context(), service.NewMessage([]byte("hi")))
		assert.Error(t, err)
	})
}
