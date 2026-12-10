// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"testing"

	"github.com/Jeffail/shutdown"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFV_Finding_C107 acknowledges two positions in the order that two
// concurrent acknowledgements of the input can reach AckLSN: the input
// resolves the checkpoint and calls AckLSN in two steps
// (input_pg_stream.go, ackFn), so the ack that resolved the higher position
// can call AckLSN first. The acknowledged position must not move backwards,
// or the next standby status update confirms less than before and a
// restart replays rows that were acknowledged.
func TestFV_Finding_C107(t *testing.T) {
	s := &Stream{shutSig: shutdown.NewSignaller()}
	require.NoError(t, s.AckLSN(t.Context(), LSN(0x20).String()))
	require.NoError(t, s.AckLSN(t.Context(), LSN(0x10).String()))
	assert.Equal(t, LSN(0x20), s.getAckedLSN())
}
