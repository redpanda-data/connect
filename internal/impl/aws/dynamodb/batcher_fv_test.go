// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package dynamodb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvRecord is a stream record with a sequence number and a creation time.
func fvRecord(seq, approx string) service.MessageBatch {
	m := service.NewMessage(nil)
	m.MetaSetMut("dynamodb_sequence_number", seq)
	m.MetaSetMut("dynamodb_approximate_creation_time", approx)
	return service.MessageBatch{m}
}

// TestFV_Finding_C380: advanceFrontier prunes the creation times of the
// sequences at or below the frontier with a string compare. A sequence with
// one more digit ("1000000000000000000000" after "999999999999999999999")
// sorts below the frontier, so its time is pruned while its batch is in
// flight, and the checkpoint of that batch is written with no creation time.
func TestFV_Finding_C380(t *testing.T) {
	b := NewRecordBatcher(100, 1, nil, nil, service.MockResources().Logger())
	b1 := b.AddMessages(fvRecord("999999999999999999999", "2026-01-01T00:00:01Z"), "s")
	b2 := b.AddMessages(fvRecord("1000000000000000000000", "2026-01-01T00:00:02Z"), "s")
	require.NoError(t, b.AckBatch(b1))
	require.NoError(t, b.AckBatch(b2))
	cp := b.PendingCheckpoints()["s"]
	require.Equal(t, "1000000000000000000000", cp.SequenceNumber)
	require.Equal(t, "2026-01-01T00:00:02Z", cp.ApproxCreationTime, "the creation time of the frontier was pruned")
}

// TestFV_Finding_C380_SeqLE checks the numeric order of sequence numbers of
// different lengths and that leading zeros do not change the order.
func TestFV_Finding_C380_SeqLE(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{a: "9", b: "10", want: true},
		{a: "10", b: "9", want: false},
		{a: "10", b: "10", want: true},
		{a: "10", b: "11", want: true},
		{a: "11", b: "10", want: false},
		{a: "010", b: "10", want: true},
		{a: "10", b: "010", want: true},
		{a: "0010", b: "9", want: false},
		{a: "9", b: "0010", want: true},
		{a: "", b: "1", want: true},
	}
	for _, tc := range cases {
		t.Run(tc.a+"_le_"+tc.b, func(t *testing.T) {
			require.Equal(t, tc.want, seqLE(tc.a, tc.b))
		})
	}
}

// TestFV_Finding_C380_PrunesShorterSeq: a sequence with fewer digits than
// the frontier is below it, so its creation time is pruned when the frontier
// passes it. The batches are acked out of order so the frontier moves from
// nothing to "10" in one step. The string compare kept "9" in that case.
func TestFV_Finding_C380_PrunesShorterSeq(t *testing.T) {
	b := NewRecordBatcher(100, 1, nil, nil, service.MockResources().Logger())
	b1 := b.AddMessages(fvRecord("9", "2026-01-01T00:00:01Z"), "s")
	b2 := b.AddMessages(fvRecord("10", "2026-01-01T00:00:02Z"), "s")
	require.NoError(t, b.AckBatch(b2))
	require.NoError(t, b.AckBatch(b1))
	require.Equal(t, "10", b.PendingCheckpoints()["s"].SequenceNumber)
	require.Empty(t, b.shards["s"].seqTimes)
}
