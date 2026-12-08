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

package discord

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func fvWriter(t *testing.T) *writer {
	t.Helper()
	sess, err := discordgo.New("Bot test")
	require.NoError(t, err)
	return &writer{mgr: service.MockResources(), channelID: "C1", sess: sess}
}

// TestFV_Finding_K77: Write of a message object must stop when its context
// ends, as Write of a text does.
func TestFV_Finding_K77(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		_, _ = w.Write([]byte(`{"id":"1","channel_id":"C1"}`))
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	prev := discordgo.EndpointChannels
	discordgo.EndpointChannels = srv.URL + "/channels/"
	t.Cleanup(func() { discordgo.EndpointChannels = prev })

	w := fvWriter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := w.Write(ctx, service.NewMessage([]byte(`{"content":"hi"}`)))
	assert.Error(t, err)
	assert.Less(t, time.Since(start), 2*time.Second)
}
