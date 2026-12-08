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

package amqp1

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestFV_Finding_FK112 shows that the renew-lock request of a message with
// no properties section does not panic.
func TestFV_Finding_FK112(t *testing.T) {
	var req *amqp.Message
	require.NotPanics(t, func() {
		req = amqp1RenewRequest(&amqp.Message{DeliveryTag: make([]byte, 16)}, "reply", amqp.UUID{})
	})
	require.NotNil(t, req.Properties)
	assert.Nil(t, req.Properties.MessageID)
}

// TestAmqp1RenewRequestKeepsMessageID shows that the renew-lock request of a
// message with a properties section still carries its message ID.
func TestAmqp1RenewRequestKeepsMessageID(t *testing.T) {
	req := amqp1RenewRequest(&amqp.Message{
		Properties:  &amqp.MessageProperties{MessageID: "m1"},
		DeliveryTag: make([]byte, 16),
	}, "reply", amqp.UUID{})
	require.NotNil(t, req.Properties)
	assert.Equal(t, "m1", req.Properties.MessageID)
	require.NotNil(t, req.Properties.ReplyTo)
	assert.Equal(t, "reply", *req.Properties.ReplyTo)
}

// lockedBuffer is a bytes.Buffer that a log handler and a test share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestAmqp1RenewJobRecovers shows that a panic of the renew goroutine is
// logged and does not stop the process. The connection has no renew sender,
// so the send of the renew request panics.
func TestAmqp1RenewJobRecovers(t *testing.T) {
	var logs lockedBuffer
	a := &amqp1Reader{
		log:  service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, nil))),
		conn: &amqp1Conn{},
	}

	done := a.startRenewJob(&amqp.Message{
		DeliveryTag: make([]byte, 16),
		Annotations: amqp.Annotations{"x-opt-locked-until": time.Now()},
	})
	defer close(done)

	require.Eventually(t, func() bool {
		return strings.Contains(logs.String(), "Lock renew stopped")
	}, 5*time.Second, 10*time.Millisecond)
}
