// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fvUsersResp is one users.list response of a fake Slack API: a page of
// user IDs and the next cursor, a rate limit, or an API error.
type fvUsersResp struct {
	Users       []string `json:"users"`
	Next        string   `json:"next"`
	RateLimited bool     `json:"rate_limited"`
	Fail        bool     `json:"fail"`
}

type fvRoundTrip func(*http.Request) (*http.Response, error)

func (f fvRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// fvUsersAPI replaces http.DefaultTransport, which slack.New uses, with a
// fake Slack API that gives resps in order, one for each users.list
// request, and an API error after the last one.
func fvUsersAPI(t *testing.T, resps []fvUsersResp) {
	t.Helper()
	var mu sync.Mutex
	prev := http.DefaultTransport
	http.DefaultTransport = fvRoundTrip(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		var resp fvUsersResp
		if len(resps) == 0 {
			resp = fvUsersResp{Fail: true}
		} else {
			resp, resps = resps[0], resps[1:]
		}
		mu.Unlock()
		out := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Request: r}
		var body any
		switch {
		case resp.RateLimited:
			out.StatusCode = http.StatusTooManyRequests
			out.Header.Set("Retry-After", "0")
			body = map[string]any{"ok": false, "error": "ratelimited"}
		case resp.Fail:
			body = map[string]any{"ok": false, "error": "fake_error"}
		default:
			members := make([]map[string]string, 0, len(resp.Users))
			for _, u := range resp.Users {
				members = append(members, map[string]string{"id": u})
			}
			body = map[string]any{"ok": true, "members": members, "response_metadata": map[string]string{"next_cursor": resp.Next}}
		}
		b, _ := json.Marshal(body)
		out.Body = io.NopCloser(bytes.NewReader(b))
		return out, nil
	})
	t.Cleanup(func() { http.DefaultTransport = prev })
}

// TestFV_Finding_K74: Close must end the read goroutine of slack_users also
// when no Read takes the next user.
func TestFV_Finding_K74(t *testing.T) {
	fvUsersAPI(t, []fvUsersResp{{Users: []string{"U1", "U2"}}})
	in := &usersInput{botToken: "xoxb-test", channel: make(chan readResult)}
	require.NoError(t, in.Connect(context.Background()))
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	assert.NoError(t, in.Close(ctx))
}
