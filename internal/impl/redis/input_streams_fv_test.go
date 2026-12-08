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

package redis

import (
	"net"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fvClosingClient records the Close of a client.
type fvClosingClient struct {
	redis.UniversalClient
	closed *bool
}

func (c fvClosingClient) Close() error {
	*c.closed = true
	return c.UniversalClient.Close()
}

// TestFV_Finding_K298: a Connect of redis_streams that fails closes the
// client that it opened.
func TestFV_Finding_K298(t *testing.T) {
	s := fvRedisServer(t, func(cmd []string) string {
		if len(cmd) > 0 && strings.EqualFold(cmd[0], "XGROUP") {
			return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
		}
		return "+OK\r\n"
	})
	closed := false
	r := &redisStreamsReader{
		streams:       []string{"mystream"},
		consumerGroup: "g",
		clientCtor: func() (redis.UniversalClient, error) {
			return fvClosingClient{UniversalClient: redis.NewClient(&redis.Options{Addr: s.addr, Protocol: 2}), closed: &closed}, nil
		},
	}
	require.Error(t, r.Connect(t.Context()))
	assert.True(t, closed, "the failed Connect leaks its client")
}

// TestK298_PingFailureClosesClient: a Connect of redis_streams that fails
// on the ping closes the client that it opened.
func TestK298_PingFailureClosesClient(t *testing.T) {
	// An address with no listener, so the ping fails.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	closed := false
	r := &redisStreamsReader{
		streams:       []string{"mystream"},
		consumerGroup: "g",
		clientCtor: func() (redis.UniversalClient, error) {
			return fvClosingClient{UniversalClient: redis.NewClient(&redis.Options{Addr: addr, Protocol: 2, MaxRetries: -1}), closed: &closed}, nil
		},
	}
	require.Error(t, r.Connect(t.Context()))
	assert.True(t, closed, "the failed Connect leaks its client")
	assert.Nil(t, r.client)
}

// TestK298_BusyGroupKeepsClient: a consumer group that already exists is
// not a failure, so Connect keeps the client open.
func TestK298_BusyGroupKeepsClient(t *testing.T) {
	s := fvRedisServer(t, func(cmd []string) string {
		if len(cmd) > 0 && strings.EqualFold(cmd[0], "XGROUP") {
			return "-BUSYGROUP Consumer Group name already exists\r\n"
		}
		return "+OK\r\n"
	})
	closed := false
	r := &redisStreamsReader{
		streams:       []string{"mystream"},
		consumerGroup: "g",
		clientCtor: func() (redis.UniversalClient, error) {
			return fvClosingClient{UniversalClient: redis.NewClient(&redis.Options{Addr: s.addr, Protocol: 2}), closed: &closed}, nil
		},
	}
	require.NoError(t, r.Connect(t.Context()))
	assert.False(t, closed, "Connect closed a client that it keeps")
	require.NotNil(t, r.client)
	require.NoError(t, r.client.Close())
}
