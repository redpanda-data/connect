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

package nsq

import (
	"errors"
	"testing"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

type fvDelegate struct{ finished, requeued int }

func (d *fvDelegate) OnFinish(*nsq.Message)                       { d.finished++ }
func (d *fvDelegate) OnRequeue(*nsq.Message, time.Duration, bool) { d.requeued++ }
func (*fvDelegate) OnTouch(*nsq.Message)                          {}

func fvReader(t *testing.T, yaml string) (*nsqReader, error) {
	t.Helper()
	conf, err := inputConfigSpec().ParseYAML(yaml, nil)
	require.NoError(t, err)
	return newNSQReaderFromParsed(conf, service.MockResources())
}

// TestFV_Finding_FK144 shows that the nsq input keeps no acked message. Each
// message that Read returned stayed in unAckMsgs, with its body, for the
// life of the input.
func TestFV_Finding_FK144(t *testing.T) {
	r, err := fvReader(t, "nsqd_tcp_addresses: [ localhost:4150 ]\ntopic: t\nchannel: c\n")
	require.NoError(t, err)

	d := &fvDelegate{}
	go func() {
		for i := range 100 {
			m := nsq.NewMessage(nsq.MessageID{byte(i)}, make([]byte, 1024))
			m.Delegate = d
			r.internalMessages <- m
		}
	}()
	for range 100 {
		_, ack, err := r.Read(t.Context())
		require.NoError(t, err)
		require.NoError(t, ack(t.Context(), nil))
	}
	assert.Equal(t, 100, d.finished)
	assert.Empty(t, r.unAckMsgs, "acked messages stay in memory")
}

// fvFeed sends n messages with the delegate d to the reader.
func fvFeed(r *nsqReader, d *fvDelegate, n int) {
	go func() {
		for i := range n {
			m := nsq.NewMessage(nsq.MessageID{byte(i)}, []byte("x"))
			m.Delegate = d
			r.internalMessages <- m
		}
	}()
}

// TestNsqNackRemovesFromUnacked shows that a nack requeues the message and
// removes it from the unacked set, the same as an ack.
func TestNsqNackRemovesFromUnacked(t *testing.T) {
	r, err := fvReader(t, "nsqd_tcp_addresses: [ localhost:4150 ]\ntopic: t\nchannel: c\n")
	require.NoError(t, err)

	d := &fvDelegate{}
	fvFeed(r, d, 1)
	_, ack, err := r.Read(t.Context())
	require.NoError(t, err)
	require.Len(t, r.unAckMsgs, 1)

	require.NoError(t, ack(t.Context(), errors.New("nope")))
	assert.Equal(t, 1, d.requeued)
	assert.Equal(t, 0, d.finished)
	assert.Empty(t, r.unAckMsgs, "a nacked message stays in memory")
}

// TestNsqCloseRequeuesOnlyUnacked shows that Close requeues each message
// that is not acked, leaves the acked ones alone and empties the set.
func TestNsqCloseRequeuesOnlyUnacked(t *testing.T) {
	r, err := fvReader(t, "nsqd_tcp_addresses: [ localhost:4150 ]\ntopic: t\nchannel: c\n")
	require.NoError(t, err)

	d := &fvDelegate{}
	fvFeed(r, d, 3)
	var acks []service.AckFunc
	for range 3 {
		_, ack, err := r.Read(t.Context())
		require.NoError(t, err)
		acks = append(acks, ack)
	}
	require.NoError(t, acks[0](t.Context(), nil))
	require.NoError(t, acks[2](t.Context(), nil))
	require.Len(t, r.unAckMsgs, 1)

	require.NoError(t, r.Close(t.Context()))
	_, _, err = r.Read(t.Context())
	require.ErrorIs(t, err, service.ErrEndOfInput)

	assert.Equal(t, 2, d.finished)
	assert.Equal(t, 1, d.requeued)
	assert.Empty(t, r.unAckMsgs)
}
