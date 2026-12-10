// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestPlanStreamStart(t *testing.T) {
	token := func(data string) bson.Raw {
		b, err := bson.Marshal(bson.D{{Key: "_data", Value: data}})
		require.NoError(t, err)
		return b
	}
	majority := bson.Timestamp{T: 100, I: 7}
	afterMajority := bson.Timestamp{T: 100, I: 8}
	errNoToken := errors.New("no post-batch resume token")

	tests := []struct {
		name string
		// facts are the inputs, except capture.
		facts startFacts
		// captured is what the capture returns. With neither set, the
		// capture must not run.
		captured   bson.Raw
		captureErr error
		want       startPlan
		wantErr    error
	}{
		{
			name: "stored position resumes after it",
			facts: startFacts{
				stored:        token("stored"),
				majority:      majority,
				hasMajority:   true,
				readsSnapshot: true,
			},
			want: startPlan{
				from:         streamStart{after: token("stored")},
				snapshotTime: majority,
			},
		},
		{
			name: "stored position on mongos resumes after it",
			facts: startFacts{
				stored: token("stored"),
			},
			want: startPlan{
				from: streamStart{after: token("stored")},
			},
		},
		{
			name: "first start without snapshot starts after the majority optime",
			facts: startFacts{
				majority:    majority,
				hasMajority: true,
			},
			want: startPlan{
				from:          streamStart{at: &afterMajority},
				snapshotPhase: true,
				snapshotTime:  majority,
			},
		},
		{
			name:     "first start without snapshot on mongos stores the captured token",
			facts:    startFacts{},
			captured: token("captured"),
			want: startPlan{
				from:          streamStart{after: token("captured")},
				snapshotPhase: true,
				storeAtStart:  token("captured"),
			},
		},
		{
			name:       "first start on mongos fails without a captured token",
			facts:      startFacts{},
			captureErr: errNoToken,
			wantErr:    errNoToken,
		},
		{
			name: "stream_snapshot first start stores the captured token",
			facts: startFacts{
				majority:      majority,
				hasMajority:   true,
				readsSnapshot: true,
			},
			captured: token("captured"),
			want: startPlan{
				from:          streamStart{after: token("captured")},
				snapshotPhase: true,
				snapshotTime:  majority,
				storeAtStart:  token("captured"),
			},
		},
		{
			name: "stream_snapshot first start without a captured token starts after the majority optime",
			facts: startFacts{
				majority:      majority,
				hasMajority:   true,
				readsSnapshot: true,
			},
			captureErr: errNoToken,
			want: startPlan{
				from:          streamStart{at: &afterMajority},
				snapshotPhase: true,
				snapshotTime:  majority,
			},
		},
		{
			name: "stream_snapshot first start on mongos reads at the captured token time",
			facts: startFacts{
				readsSnapshot: true,
			},
			captured: hexToken(t, bson.Timestamp{T: 200, I: 3}, ""),
			want: startPlan{
				from:          streamStart{after: hexToken(t, bson.Timestamp{T: 200, I: 3}, "")},
				snapshotPhase: true,
				snapshotTime:  bson.Timestamp{T: 200, I: 3},
				storeAtStart:  hexToken(t, bson.Timestamp{T: 200, I: 3}, ""),
			},
		},
		{
			name: "stream_snapshot first start on mongos with an unreadable token time reads at zero",
			facts: startFacts{
				readsSnapshot: true,
			},
			captured: token("captured"),
			want: startPlan{
				from:          streamStart{after: token("captured")},
				snapshotPhase: true,
				storeAtStart:  token("captured"),
			},
		},
		{
			name: "incremental first start resumes after the captured token and stores nothing",
			facts: startFacts{
				majority:      majority,
				hasMajority:   true,
				readsSnapshot: true,
				incremental:   true,
			},
			captured: token("captured"),
			want: startPlan{
				from:         streamStart{after: token("captured")},
				snapshotTime: majority,
			},
		},
		{
			name: "incremental first start without a captured token starts after the majority optime",
			facts: startFacts{
				majority:      majority,
				hasMajority:   true,
				readsSnapshot: true,
				incremental:   true,
			},
			captureErr: errNoToken,
			want: startPlan{
				from:         streamStart{at: &afterMajority},
				snapshotTime: majority,
			},
		},
		{
			name: "incremental first start on mongos resumes after the captured token and stores nothing",
			facts: startFacts{
				readsSnapshot: true,
				incremental:   true,
			},
			captured: hexToken(t, bson.Timestamp{T: 200, I: 3}, ""),
			want: startPlan{
				from: streamStart{after: hexToken(t, bson.Timestamp{T: 200, I: 3}, "")},
			},
		},
		{
			name: "incremental first start on mongos fails without a captured token",
			facts: startFacts{
				readsSnapshot: true,
				incremental:   true,
			},
			captureErr: errNoToken,
			wantErr:    errNoToken,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			captures := 0
			capture := func() (bson.Raw, error) {
				captures++
				return tc.captured, tc.captureErr
			}
			got, err := planStreamStart(tc.facts, capture, nil)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			wantCaptures := 0
			if tc.captured != nil || tc.captureErr != nil {
				wantCaptures = 1
			}
			assert.Equal(t, wantCaptures, captures, "capture round trips")
		})
	}
}
