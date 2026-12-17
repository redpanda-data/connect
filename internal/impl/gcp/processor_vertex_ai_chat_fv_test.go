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

package gcp

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genai"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_P4: a response candidate with no content (a candidate that
// the safety filters stopped, with the finish reason SAFETY) is an error of
// the message, not a panic of the processor.
func TestFV_Finding_P4(t *testing.T) {
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"candidates":[{"finishReason":"SAFETY"}]}`))
	}))
	t.Cleanup(srv.Close)

	client, err := genai.NewClient(t.Context(), &genai.ClientConfig{
		Project:     "test-project",
		Location:    "us-central1",
		Backend:     genai.BackendVertexAI,
		HTTPClient:  srv.Client(),
		HTTPOptions: genai.HTTPOptions{BaseURL: srv.URL},
	})
	require.NoError(t, err)

	userPrompt, err := service.NewInterpolatedString("hi")
	require.NoError(t, err)
	proc := &vertexAIChatProcessor{
		client:       client,
		model:        "gemini-test",
		userPrompt:   userPrompt,
		maxToolCalls: 10,
	}

	var batch service.MessageBatch
	require.NotPanics(t, func() {
		batch, err = proc.Process(t.Context(), service.NewMessage(nil))
	})
	require.EqualError(t, err, "no candidate response parts returned")
	assert.Nil(t, batch)
	assert.Equal(t, 1, requests)
}
