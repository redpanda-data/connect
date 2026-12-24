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

package nanomsg

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_FK183 shows that a failed Connect of the nanomsg output
// closes its socket. Each retry against a down peer leaked one socket and
// its goroutine.
func TestFV_Finding_FK183(t *testing.T) {
	conf, err := outputConfigSpec().ParseYAML(`urls: [ "tcp://127.0.0.1:1" ]
socket_type: PUSH`, nil)
	require.NoError(t, err)
	w, err := newNanomsgWriterFromParsed(conf, service.MockResources())
	require.NoError(t, err)

	before := runtime.NumGoroutine()
	for range 20 {
		require.Error(t, w.Connect(context.Background()))
	}
	assert.Eventually(t, func() bool {
		return runtime.NumGoroutine() < before+5
	}, time.Second, 10*time.Millisecond, "goroutines %d before 20 failed connects", before)
}

// TestFV_Finding_FK183_Bind shows that a failed Connect with bind set closes
// the listeners it opened. The first URL binds and the second is in use, so
// Connect fails. The first port must be free again, and the next Connect
// must bind both once the second port is free.
func TestFV_Finding_FK183_Bind(t *testing.T) {
	free, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	freeAddr := free.Addr().String()
	require.NoError(t, free.Close())

	busy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer busy.Close()

	conf, err := outputConfigSpec().ParseYAML(fmt.Sprintf(`urls: [ "tcp://%s", "tcp://%s" ]
bind: true
socket_type: PUSH`, freeAddr, busy.Addr().String()), nil)
	require.NoError(t, err)
	w, err := newNanomsgWriterFromParsed(conf, service.MockResources())
	require.NoError(t, err)

	require.Error(t, w.Connect(context.Background()))

	// The failed Connect must not keep the first port bound.
	l, err := net.Listen("tcp", freeAddr)
	require.NoError(t, err, "the first URL is still bound after a failed Connect")
	require.NoError(t, l.Close())

	require.NoError(t, busy.Close())
	require.NoError(t, w.Connect(context.Background()))
	require.NoError(t, w.Close(context.Background()))
}
