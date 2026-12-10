// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package enterprise

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvWatermarks records the watermark writes of a reader. A write of a
// time in block waits until the test closes the channel.
type fvWatermarks struct {
	mu     sync.Mutex
	writes []time.Time
	block  map[time.Time]chan struct{}
}

func (w *fvWatermarks) update(_ context.Context, _ string, ts time.Time) error {
	w.mu.Lock()
	ch := w.block[ts]
	w.mu.Unlock()
	if ch != nil {
		<-ch
	}
	w.mu.Lock()
	w.writes = append(w.writes, ts)
	w.mu.Unlock()
	return nil
}

func (w *fvWatermarks) last() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.writes) == 0 {
		return time.Time{}
	}
	return w.writes[len(w.writes)-1]
}

// fvReader is a reader with no subscriber: the test reads resCh and records
// the watermark writes.
func fvReader(w *fvWatermarks) *spannerCDCReader {
	r := newSpannerCDCReader(spannerCDCInputConfig{}, service.BatchPolicy{Count: 1}, service.MockResources())
	r.updateWatermark = w.update
	return r
}

// fvEmit emits a batch of one message with the watermark ts and returns its
// ack func.
func fvEmit(t *testing.T, r *spannerCDCReader, b *spannerPartitionBatcher, ts time.Time) service.AckFunc {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := r.emit(t.Context(), b, "p", service.MessageBatch{service.NewMessage(nil)}, ts)
		done <- err
	}()
	m := <-r.resCh
	require.NoError(t, <-done)
	return m.ackFn
}

// TestFV_Finding_C340: two acks resolve the watermarks 10 and 20 in order,
// but each writes the watermark after its resolve with no lock. When the
// write of 10 is slow, the write of 20 lands first, and the stored watermark
// moves back to 10.
func TestFV_Finding_C340(t *testing.T) {
	t10, t20 := time.Unix(10, 0), time.Unix(20, 0)
	w := &fvWatermarks{block: map[time.Time]chan struct{}{t10: make(chan struct{})}}
	r := fvReader(w)
	b, _, err := r.batcher.forPartition("p")
	require.NoError(t, err)
	ack10 := fvEmit(t, r, b, t10)
	ack20 := fvEmit(t, r, b, t20)

	done10 := make(chan error, 1)
	go func() { done10 <- ack10(context.Background(), nil) }()
	// Wait until the write of 10 waits: its resolve is done.
	require.Eventually(t, func() bool { return b.cp.Pending() == 1 }, time.Second, time.Millisecond)
	done20 := make(chan error, 1)
	go func() { done20 <- ack20(context.Background(), nil) }()
	finished20 := false
	select {
	case err := <-done20:
		require.NoError(t, err)
		finished20 = true
	case <-time.After(200 * time.Millisecond):
	}
	close(w.block[t10])
	require.NoError(t, <-done10)
	if !finished20 {
		require.NoError(t, <-done20)
	}
	require.Equal(t, t20, w.last(), "the stored watermark moved back from 20 to 10")
}
