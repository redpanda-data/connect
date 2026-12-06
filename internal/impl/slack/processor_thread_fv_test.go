// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package slack

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvRepliesPage is one conversations.replies page of a fake Slack API.
type fvRepliesPage struct {
	Texts   []string `json:"texts"`
	HasMore bool     `json:"has_more"`
	Next    string   `json:"next"`
}

// fvRepliesServer starts a fake Slack API that answers conversations.replies
// with pages[cursor], and records the cursor of each request. An unknown
// cursor gets an error response.
func fvRepliesServer(t *testing.T, pages map[string]fvRepliesPage) (*slack.Client, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var reqs []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := r.FormValue("cursor")
		mu.Lock()
		reqs = append(reqs, cur)
		mu.Unlock()
		p, ok := pages[cur]
		if !ok {
			_, _ = w.Write([]byte(`{"ok":false,"error":"invalid_cursor"}`))
			return
		}
		msgs := make([]map[string]string, 0, len(p.Texts))
		for _, txt := range p.Texts {
			msgs = append(msgs, map[string]string{"text": txt})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "messages": msgs, "has_more": p.HasMore,
			"response_metadata": map[string]string{"next_cursor": p.Next},
		})
	}))
	t.Cleanup(srv.Close)
	return slack.New("xoxb-test", slack.OptionAPIURL(srv.URL+"/")), func() []string {
		mu.Lock()
		defer mu.Unlock()
		return reqs
	}
}

func fvThreadProcessor(t *testing.T, client *slack.Client) *threadProcessor {
	t.Helper()
	ch, err := service.NewInterpolatedString("C1")
	require.NoError(t, err)
	ts, err := service.NewInterpolatedString("1.0")
	require.NoError(t, err)
	return &threadProcessor{client: client, channelID: ch, threadTS: ts}
}

// TestFV_Finding_K73: a page with has_more and no next cursor must end the
// read; the processor must not ask for the first page again.
func TestFV_Finding_K73(t *testing.T) {
	client, reqs := fvRepliesServer(t, map[string]fvRepliesPage{
		"": {Texts: []string{"a"}, HasMore: true, Next: ""},
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := fvThreadProcessor(t, client).Process(ctx, service.NewMessage(nil))
	require.NoError(t, err)
	assert.Equal(t, []string{""}, reqs())
}
