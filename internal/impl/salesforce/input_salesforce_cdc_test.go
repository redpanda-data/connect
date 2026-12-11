// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package salesforce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/Jeffail/checkpoint"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/salesforce/salesforcegrpc"
	"github.com/redpanda-data/connect/v4/internal/impl/salesforce/salesforcehttp"
)

// TestHandleStreamErr locks in the stale-replay heuristic's scope: a bare
// gRPC InvalidArgument from the stream means Salesforce rejected the replay
// ID (recoverable: clear the checkpoint, resubscribe via the preset), but a
// terminal verdict from the subscription (undecodable payload, unfetchable
// schema) must NEVER clear the checkpoint - even when it wraps an
// InvalidArgument, that status describes the schema, not the replay ID.
func TestHandleStreamErr(t *testing.T) {
	newExecutor := func() *salesforceCDCInputExecutor {
		return &salesforceCDCInputExecutor{
			salesforceCDCInput: &salesforceCDCInput{
				logger: service.NewLoggerFromSlog(slog.Default()),
				mgr:    service.MockResources(),
				state:  executorState{Topics: TopicReplays{"/data/T__e": []byte{0x01}}},
			},
		}
	}

	for _, tc := range []struct {
		name           string
		err            error
		wantReset      bool
		wantCheckpoint bool
	}{
		{
			name:           "bare InvalidArgument is a stale replay ID: clear and resubscribe",
			err:            status.Error(codes.InvalidArgument, "replay id rejected"),
			wantReset:      true,
			wantCheckpoint: false,
		},
		{
			name:           "wrapped InvalidArgument from the stream still resets",
			err:            fmt.Errorf("topic stream: %w", status.Error(codes.InvalidArgument, "replay id rejected")),
			wantReset:      true,
			wantCheckpoint: false,
		},
		{
			name:           "terminal verdict wrapping InvalidArgument must not clear the checkpoint",
			err:            &salesforcegrpc.TerminalStreamError{Err: fmt.Errorf("fetching schema: %w", status.Error(codes.InvalidArgument, "malformed schema id"))},
			wantReset:      false,
			wantCheckpoint: true,
		},
		{
			name:           "terminal decode verdict is fatal, checkpoint intact",
			err:            &salesforcegrpc.TerminalStreamError{Err: errors.New("payload permanently undecodable")},
			wantReset:      false,
			wantCheckpoint: true,
		},
		{
			name:           "unrelated stream error is fatal without a reset",
			err:            status.Error(codes.Unavailable, "gone"),
			wantReset:      false,
			wantCheckpoint: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newExecutor()
			got := e.handleStreamErr(t.Context(), "/data/T__e", tc.err)
			require.Equal(t, tc.wantReset, got)
			_, ok := e.state.Topics["/data/T__e"]
			require.Equal(t, tc.wantCheckpoint, ok, "checkpoint presence mismatch")
		})
	}
}

// TestSnapshotMidPageAckKeepsPageCursor locks in that the durable snapshot
// cursor never moves past rows that were not delivered. The REST cursor only
// addresses whole pages, so acking a batch flushed in the middle of a page
// must persist the cursor that fetched that page; only the batch holding the
// page's last row may persist the next-page cursor. Otherwise a restart after
// the first ack resumes at the next page and drops the rest of this one.
func TestSnapshotMidPageAckKeepsPageCursor(t *testing.T) {
	const cacheName, cacheKey = "cp", "sf_state"

	slot := func(nextURL string) salesforcehttp.Cursor {
		return salesforcehttp.Cursor{
			Slots:      []salesforcehttp.ParallelSlot{{SObjectName: "Account", NextURL: nextURL}},
			NextAssign: 1,
		}
	}
	page1, page2, page3 := slot(""), slot("/query/01g-2000"), slot("/query/01g-4000")

	page := func(ids ...string) service.MessageBatch {
		b := make(service.MessageBatch, 0, len(ids))
		for _, id := range ids {
			b = append(b, service.NewMessage([]byte(id)))
		}
		return b
	}

	type step struct {
		rows        service.MessageBatch
		cursor      salesforcehttp.Cursor
		next        salesforcehttp.Cursor
		wantBatches [][]string
		// wantCursors[i] is the cursor persisted once wantBatches[i] is acked.
		wantCursors []salesforcehttp.Cursor
	}

	for _, tc := range []struct {
		name  string
		count int
		steps []step
	}{
		{
			name:  "one row per batch",
			count: 1,
			steps: []step{{
				rows:        page("a", "b", "c"),
				cursor:      page1,
				next:        page2,
				wantBatches: [][]string{{"a"}, {"b"}, {"c"}},
				wantCursors: []salesforcehttp.Cursor{page1, page1, page2},
			}},
		},
		{
			name:  "batch spans two pages",
			count: 2,
			steps: []step{
				{
					rows:        page("a", "b", "c"),
					cursor:      page1,
					next:        page2,
					wantBatches: [][]string{{"a", "b"}},
					wantCursors: []salesforcehttp.Cursor{page1},
				},
				{
					// "c" was left buffered from the first page: the batch that
					// carries it also holds the last row of the second page.
					rows:        page("d"),
					cursor:      page2,
					next:        page3,
					wantBatches: [][]string{{"c", "d"}},
					wantCursors: []salesforcehttp.Cursor{page3},
				},
			},
		},
		{
			name:  "leftover row flushed mid-page",
			count: 2,
			steps: []step{
				{
					rows:        page("a", "b", "c"),
					cursor:      page1,
					next:        page2,
					wantBatches: [][]string{{"a", "b"}},
					wantCursors: []salesforcehttp.Cursor{page1},
				},
				{
					// "c" from the first page goes out with "d" before the
					// second page is done, so acking it must persist the
					// second page's own cursor: page1 would redeliver the
					// whole first page and page3 would drop "e" and "f".
					rows:        page("d", "e", "f"),
					cursor:      page2,
					next:        page3,
					wantBatches: [][]string{{"c", "d"}, {"e", "f"}},
					wantCursors: []salesforcehttp.Cursor{page2, page3},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mgr := service.MockResources(service.MockResourcesOptAddCache(cacheName))
			e := &salesforceCDCInputExecutor{
				salesforceCDCInput: &salesforceCDCInput{
					conf: CDCInputConfig{Checkpoint: CheckpointConfig{
						Cache: cacheName, CacheKey: cacheKey, Limit: 1024,
					}},
					logger: service.NewLoggerFromSlog(slog.Default()),
					mgr:    mgr,
				},
				msgChan: make(chan asyncMessage),
			}
			batcher, err := service.BatchPolicy{Count: tc.count}.NewBatcher(mgr)
			require.NoError(t, err)
			t.Cleanup(func() { _ = batcher.Close(context.Background()) })
			cp := checkpoint.NewCapped[*executorState](1024)

			persisted := func() executorState {
				var raw []byte
				var getErr error
				require.NoError(t, mgr.AccessCache(ctx, cacheName, func(c service.Cache) {
					raw, getErr = c.Get(ctx, cacheKey)
				}))
				require.NoError(t, getErr)
				var st executorState
				require.NoError(t, json.Unmarshal(raw, &st))
				return st
			}

			for _, st := range tc.steps {
				emitErr := make(chan error, 1)
				go func() {
					emitErr <- e.emitSnapshotPage(ctx, batcher, cp, st.rows, st.cursor, st.next)
				}()

				for i, want := range st.wantBatches {
					var am asyncMessage
					select {
					case am = <-e.msgChan:
					case err := <-emitErr:
						t.Fatalf("page emitted before batch %d was delivered: %v", i, err)
					}

					got := make([]string, 0, len(am.msg))
					for _, m := range am.msg {
						b, err := m.AsBytes()
						require.NoError(t, err)
						got = append(got, string(b))
					}
					require.Equal(t, want, got)

					require.NoError(t, am.ackFn(ctx, nil))
					state := persisted()
					require.Equal(t, st.wantCursors[i], state.RestCursor,
						"cursor persisted after acking batch %v", want)
					require.False(t, state.SnapshotComplete)
				}
				require.NoError(t, <-emitErr)
			}
		})
	}
}

// TestLateAckFromReplacedExecutor covers a batch that is still in flight when
// its executor is replaced by a reconnect. Every executor shares the input's
// checkpoint state, so the late ack updates only its own topic's replay ID:
// it cannot erase topics or replay IDs its successor checkpointed.
func TestLateAckFromReplacedExecutor(t *testing.T) {
	const (
		cacheName = "checkpoints"
		cacheKey  = "salesforce_cdc"
		topicA    = "/data/AccountChangeEvent"
		topicB    = "/data/ContactChangeEvent"
	)

	newInput := func(t *testing.T) *salesforceCDCInput {
		t.Helper()
		return &salesforceCDCInput{
			conf: CDCInputConfig{
				Checkpoint: CheckpointConfig{Cache: cacheName, CacheKey: cacheKey, Limit: 16},
			},
			logger: service.NewLoggerFromSlog(slog.Default()),
			mgr:    service.MockResources(service.MockResourcesOptAddCache(cacheName)),
		}
	}

	// newExecutor installs an executor the way Connect does.
	newExecutor := func(t *testing.T, s *salesforceCDCInput) *salesforceCDCInputExecutor {
		t.Helper()
		e := &salesforceCDCInputExecutor{
			salesforceCDCInput: s,
			msgChan:            make(chan asyncMessage, 1),
		}
		require.NoError(t, s.ensureStateLoaded(t.Context()))
		s.executor.Swap(e)
		return e
	}

	// emit pushes one event through the executor's flush path and returns the
	// ack function the pipeline would receive for it.
	emit := func(t *testing.T, e *salesforceCDCInputExecutor, topic string, replayID byte) service.AckFunc {
		t.Helper()
		batcher, err := service.BatchPolicy{Count: 1}.NewBatcher(e.mgr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = batcher.Close(context.Background()) })
		batcher.Add(service.NewMessage([]byte("{}")))

		cp := checkpoint.NewCapped[[]byte](16)
		require.NoError(t, e.flushTopic(t.Context(), topic, batcher, cp, []byte{replayID}))
		return (<-e.msgChan).ackFn
	}

	persisted := func(t *testing.T, s *salesforceCDCInput) executorState {
		t.Helper()
		var (
			raw    []byte
			getErr error
		)
		require.NoError(t, s.mgr.AccessCache(t.Context(), cacheName, func(c service.Cache) {
			raw, getErr = c.Get(t.Context(), cacheKey)
		}))
		require.NoError(t, getErr)
		var state executorState
		require.NoError(t, json.Unmarshal(raw, &state))
		return state
	}

	t.Run("late ack from a replaced executor keeps its successor's other topics", func(t *testing.T) {
		s := newInput(t)

		// The first executor delivers a batch for topic A that stays in flight.
		old := newExecutor(t, s)
		lateAck := emit(t, old, topicA, 0x01)

		// A reconnect installs a new executor, which checkpoints topic B.
		cur := newExecutor(t, s)
		require.NoError(t, emit(t, cur, topicB, 0x07)(t.Context(), nil))

		require.NoError(t, lateAck(t.Context(), nil))

		require.Equal(t, TopicReplays{topicA: {0x01}, topicB: {0x07}}, persisted(t, s).Topics)
	})

	t.Run("late ack after the successor is closed keeps its successor's other topics", func(t *testing.T) {
		s := newInput(t)

		old := newExecutor(t, s)
		lateAck := emit(t, old, topicA, 0x01)

		cur := newExecutor(t, s)
		require.NoError(t, emit(t, cur, topicA, 0x05)(t.Context(), nil))
		require.NoError(t, emit(t, cur, topicB, 0x07)(t.Context(), nil))

		// Shutdown clears the active executor pointer while the replaced
		// executor's batch is still in flight. The late ack rewinds only its
		// own topic, to a replay ID that was really acked.
		s.executor.Store(nil)
		require.NoError(t, lateAck(t.Context(), nil))

		require.Equal(t, TopicReplays{topicA: {0x01}, topicB: {0x07}}, persisted(t, s).Topics)
	})

	t.Run("reconnect resumes from the in-memory state", func(t *testing.T) {
		s := newInput(t)

		old := newExecutor(t, s)
		require.NoError(t, emit(t, old, topicA, 0x03)(t.Context(), nil))

		// Something else overwrites the key; a reconnect must not reload it.
		require.NoError(t, s.mgr.AccessCache(t.Context(), cacheName, func(c service.Cache) {
			require.NoError(t, c.Set(t.Context(), cacheKey, []byte(`{}`), nil))
		}))
		cur := newExecutor(t, s)

		s.stateMu.Lock()
		defer s.stateMu.Unlock()
		require.Equal(t, TopicReplays{topicA: {0x03}}, cur.state.Topics)
	})

	t.Run("late snapshot ack does not reopen a completed snapshot", func(t *testing.T) {
		s := newInput(t)

		old := newExecutor(t, s)
		oldCP := checkpoint.NewCapped[*executorState](16)
		require.NoError(t, old.emitSnapshot(t.Context(), oldCP, service.MessageBatch{service.NewMessage([]byte("{}"))}, &executorState{
			RestCursor: salesforcehttp.Cursor{NextAssign: 1},
		}))
		lateAck := (<-old.msgChan).ackFn

		// The successor finishes the snapshot with an empty final page.
		cur := newExecutor(t, s)
		curCP := checkpoint.NewCapped[*executorState](16)
		require.NoError(t, cur.emitSnapshot(t.Context(), curCP, nil, &executorState{SnapshotComplete: true}))

		require.NoError(t, lateAck(t.Context(), nil))

		got := persisted(t, s)
		require.True(t, got.SnapshotComplete)
		require.Equal(t, salesforcehttp.Cursor{}, got.RestCursor)
	})
}
