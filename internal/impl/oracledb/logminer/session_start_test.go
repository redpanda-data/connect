// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSessionStartPastPosition runs miningCycle against rows whose LOB redo
// completes after their DML record (see scriptRow.lobCompleteAt). LogMiner
// stamps such a row with its own SCN only if the session starts at or below
// it, so a session that started at the position would hand the row back at an
// SCN the query's lower bound drops.
func TestSessionStartPastPosition(t *testing.T) {
	const (
		s = uint64(1100) // SCN of the row's DML record
		r = uint64(1160) // SCN where its LOB redo completes
		c = uint64(1200) // COMMIT
	)
	tests := []struct {
		name string
		// position is where the first window ends.
		position uint64
		// started adds a START record before the row, so the open
		// transaction is replayed from it in the next window.
		started bool
	}{
		{name: "position is the DML record", position: s},
		{name: "position between the record and the LOB redo", position: 1130},
		{name: "position one below the LOB redo", position: r - 1},
		{name: "replayed, position is the DML record", position: s, started: true},
		{name: "replayed, position between", position: 1130, started: true},
	}
	for _, opts := range rigVariants() {
		for _, test := range tests {
			t.Run(opts.name()+"/"+test.name, func(t *testing.T) {
				rig := opts.newRig(t)
				if test.started {
					rig.script(rowStart(1050, xidT))
				}
				rig.script(rowInsert(s, xidT, "A").lobCompleteAt(r), rowCommit(c, xidT))

				rig.mustCycle(test.position)
				assert.Empty(t, rig.ids(), "the row is withheld while the session ends below its LOB redo")
				rig.mustCycle(1300)

				assert.Equal(t, []any{"A"}, rig.ids(), "the row is delivered once")
				next := rig.calls[len(rig.calls)-1]
				if test.started {
					assert.True(t, next.filtered, "the open transaction is replayed")
					assert.Equal(t, uint64(1049), next.sessionStart, "a replay starts the session before the row")
					assert.Contains(t, next.servedSCNs(), s, "the row comes back with its own SCN")
				} else {
					assert.False(t, next.filtered)
					assert.Equal(t, test.position+1, next.sessionStart, "the session starts past the position")
					assert.Contains(t, next.servedSCNs(), r, "the row comes back above the position, at its LOB redo")
				}
			})
		}
	}
}

// TestSessionStartPastPositionWithoutLOB checks that a row without LOB redo
// is delivered once whichever window ends on it.
func TestSessionStartPastPositionWithoutLOB(t *testing.T) {
	for _, opts := range rigVariants() {
		for _, position := range []uint64{1099, 1100, 1130} {
			t.Run(fmt.Sprintf("%s/position=%d", opts.name(), position), func(t *testing.T) {
				rig := opts.newRig(t)
				rig.script(rowInsert(1100, xidT, "A"), rowCommit(1200, xidT))

				rig.mustCycle(position)
				rig.mustCycle(1300)

				require.Equal(t, []any{"A"}, rig.ids())
			})
		}
	}
}
