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

package ollama

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvChatServer is an ollama server whose /api/chat gives the responses of
// script in call order; nil and the end of the script are HTTP 500.
func fvChatServer(t *testing.T, script []*ChatResponse) (*Client, *int) {
	t.Helper()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			http.NotFound(w, r)
			return
		}
		calls++
		if calls > len(script) || script[calls-1] == nil {
			http.Error(w, "no response", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(script[calls-1])
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return NewClient(u, srv.Client()), &calls
}

// fvChat is an ollama_chat processor with the client c and no tool.
func fvChat(c *Client) *ollamaCompletionProcessor {
	return &ollamaCompletionProcessor{baseOllamaProcessor: &baseOllamaProcessor{model: "m", client: c}, maxToolCalls: 3}
}

// TestFV_Finding_K515: Client.Chat reads the response with a bufio.Scanner
// of the default 64 KiB line limit, so a response with a long content fails
// with "token too long".
func TestFV_Finding_K515(t *testing.T) {
	long := strings.Repeat("a", 100*1024)
	c, _ := fvChatServer(t, []*ChatResponse{{Message: Message{Role: "assistant", Content: long}, Done: true}})
	batch, err := fvChat(c).Process(t.Context(), service.NewMessage([]byte("write a long text")))
	require.NoError(t, err)
	b, err := batch[0].AsBytes()
	require.NoError(t, err)
	assert.Len(t, b, len(long))
}
