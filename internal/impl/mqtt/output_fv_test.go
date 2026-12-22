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

package mqtt

import (
	"context"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvToken is a done mqtt.Token with an error.
type fvToken struct{ err error }

func (*fvToken) Wait() bool                     { return true }
func (*fvToken) WaitTimeout(time.Duration) bool { return true }
func (*fvToken) Done() <-chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}
func (t *fvToken) Error() error { return t.err }

// fvClient is an mqtt.Client whose Publish runs onPublish and fails with
// ErrNotConnected.
type fvClient struct {
	mqtt.Client
	onPublish    func()
	disconnected bool
}

func (c *fvClient) Publish(string, byte, bool, any) mqtt.Token {
	if c.onPublish != nil {
		c.onPublish()
	}
	return &fvToken{err: mqtt.ErrNotConnected}
}

func (c *fvClient) Disconnect(uint) { c.disconnected = true }

// TestFV_Finding_FK195: a Write whose publish fails with ErrNotConnected
// must clear only its own client. A Connect that ran during the publish set
// a new client; the stale Write cleared it, so it was never disconnected
// and the next Connect opened a second session with the same client_id.
func TestFV_Finding_FK195(t *testing.T) {
	conf, err := outputConfigSpec().ParseYAML("urls: [ tcp://localhost:1883 ]\ntopic: foo\n", nil)
	require.NoError(t, err)
	w, err := newMQTTWriterFromParsed(conf, service.MockResources())
	require.NoError(t, err)

	newClient := &fvClient{}
	oldClient := &fvClient{onPublish: func() {
		w.connMut.Lock()
		w.client = newClient
		w.connMut.Unlock()
	}}
	w.client = oldClient
	err = w.Write(context.Background(), service.NewMessage([]byte("x")))
	assert.ErrorIs(t, err, service.ErrNotConnected)
	w.connMut.RLock()
	defer w.connMut.RUnlock()
	assert.Equal(t, mqtt.Client(newClient), w.client, "a stale Write cleared the new client")
}

func fvWriter(t *testing.T) *mqttWriter {
	t.Helper()
	conf, err := outputConfigSpec().ParseYAML("urls: [ tcp://localhost:1883 ]\ntopic: foo\n", nil)
	require.NoError(t, err)
	w, err := newMQTTWriterFromParsed(conf, service.MockResources())
	require.NoError(t, err)
	return w
}

// TestK195_WriteNotConnectedOwnClient: with no Connect in between, a Write
// whose publish fails with ErrNotConnected clears its client and disconnects
// it.
func TestK195_WriteNotConnectedOwnClient(t *testing.T) {
	w := fvWriter(t)
	client := &fvClient{}
	w.client = client
	err := w.Write(t.Context(), service.NewMessage([]byte("x")))
	require.ErrorIs(t, err, service.ErrNotConnected)
	w.connMut.RLock()
	defer w.connMut.RUnlock()
	assert.Nil(t, w.client)
	assert.True(t, client.disconnected)
}

// TestK195_WriteNotConnectedRace: Writes that fail at the same time clear
// the client under the write lock. Under -race, a clear under the read lock
// is a reported race.
func TestK195_WriteNotConnectedRace(t *testing.T) {
	w := fvWriter(t)
	start := make(chan struct{})
	client := &fvClient{onPublish: func() { <-start }}
	w.client = client

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_ = w.Write(t.Context(), service.NewMessage([]byte("x")))
		})
	}
	close(start)
	wg.Wait()
	w.connMut.RLock()
	defer w.connMut.RUnlock()
	assert.Nil(t, w.client)
	assert.True(t, client.disconnected)
}
