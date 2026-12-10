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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/ack"
)

// TestFV_Finding_C313: the partition batcher drops each ack that is done
// with no error. It kept each ack for the life of the partition, and each
// record scanned all of them: memory and CPU grow with the partition.
func TestFV_Finding_C313(t *testing.T) {
	ctx := t.Context()
	r, batcher, _ := newTestSpannerReader(t)
	t0 := time.Date(2026, 8, 6, 10, 0, 0, 0, time.UTC)
	for i := range 5000 {
		ack, err := r.emit(ctx, batcher, "p1", testBatch(), t0.Add(time.Duration(i)*time.Millisecond))
		require.NoError(t, err)
		batcher.AddAck(ack)
		require.NoError(t, ack.Ack(ctx, nil))
		require.NoError(t, batcher.AckError())
	}
	assert.LessOrEqual(t, len(batcher.acks), 1)
}

// fvAcks adds n acks that do nothing to a new batcher.
func fvAcks(n int) (*spannerPartitionBatcher, []*ack.Once) {
	b := &spannerPartitionBatcher{}
	acks := make([]*ack.Once, n)
	for i := range acks {
		acks[i] = ack.NewOnce(func(context.Context) error { return nil })
		b.AddAck(acks[i])
	}
	return b, acks
}

// TestC313_AckErrorKeepsFailedAck: a failed ack stays in the list, so
// AckError returns its error on each later call.
func TestC313_AckErrorKeepsFailedAck(t *testing.T) {
	ctx := t.Context()
	b, acks := fvAcks(3)
	errNack := errors.New("nack")
	require.NoError(t, acks[0].Ack(ctx, nil))
	require.NoError(t, acks[1].Ack(ctx, errNack))

	require.ErrorIs(t, b.AckError(), errNack)
	require.ErrorIs(t, b.AckError(), errNack)
	assert.Equal(t, acks[1:], b.acks)
}

// TestC313_WaitAcksAfterPrune: an ack still in flight is kept, so WaitAcks
// at the end of the partition waits for it.
func TestC313_WaitAcksAfterPrune(t *testing.T) {
	ctx := t.Context()
	b, acks := fvAcks(2)
	require.NoError(t, acks[0].Ack(ctx, nil))
	require.NoError(t, b.AckError())

	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, b.WaitAcks(short), context.DeadlineExceeded)

	require.NoError(t, acks[1].Ack(ctx, nil))
	require.NoError(t, b.WaitAcks(ctx))
}

// TestC313_AckErrorReturnsFirstError: with two failed acks AckError returns
// the error of the first one in list order.
func TestC313_AckErrorReturnsFirstError(t *testing.T) {
	ctx := t.Context()
	b, acks := fvAcks(2)
	err1, err2 := errors.New("first"), errors.New("second")
	require.NoError(t, acks[1].Ack(ctx, err2))
	require.NoError(t, acks[0].Ack(ctx, err1))

	require.Equal(t, err1, b.AckError())
	require.Equal(t, err1, b.AckError())
}
