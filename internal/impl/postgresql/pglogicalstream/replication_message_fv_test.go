// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fvParse runs Parse and gives a panic as an error.
func fvParse(data []byte) (m Message, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return Parse(data)
}

// TestFV_Finding_C106 decodes pgoutput frames that are shorter than their
// fields say. Parse must give an error, not a panic: a panic in the reader
// goroutine stops the process. The server, or a man in the middle on a
// connection without verified TLS, sends these bytes.
func TestFV_Finding_C106(t *testing.T) {
	for _, frame := range []string{
		"",                                   // no message type
		"49000000014e00026e",                 // insert: two columns, one present
		"49000000014e000174",                 // insert: text column with no length
		"49000000014e00017400ffffff61",       // insert: text column longer than the frame
		"55000000014e00",                     // update: half a tuple column count
		"55000000014b0000",                   // update: old key tuple, no new tuple
		"4400000001",                         // delete: no tuple type
		"520000000100006400",                 // relation: no column count
		"5200000001730074006400020061006100", // relation: two columns, one short
		"54010000000000000001",               // truncate: relation count beyond the frame
		"4d000000000000000001700000000a",     // message: no NUL after the prefix
		"4d00000000000000000170000000ffff",   // message: content longer than the frame
	} {
		t.Run(frame, func(t *testing.T) {
			data, err := hex.DecodeString(frame)
			require.NoError(t, err)
			_, err = fvParse(data)
			if assert.Error(t, err) {
				assert.NotContains(t, err.Error(), "panic")
			}
		})
	}
}

// fvParseHex runs fvParse on a frame given as hex.
func fvParseHex(t *testing.T, frame string) (Message, error) {
	t.Helper()
	data, err := hex.DecodeString(frame)
	require.NoError(t, err)
	return fvParse(data)
}

// TestC106_UpdateOldTupleThenNotN: after the old tuple of an update, the
// next byte must be 'N'. Any other byte is an invalid tuple type, not a new
// tuple.
func TestC106_UpdateOldTupleThenNotN(t *testing.T) {
	_, err := fvParseHex(t, "55000000014b0000580000")
	assert.ErrorContains(t, err, "UpdateMessage.NewTupleType invalid tuple type")
}

// TestC106_RelationNoColumnFlags: a relation that says it has one column and
// ends there gives a length error, not a panic.
func TestC106_RelationNoColumnFlags(t *testing.T) {
	_, err := fvParseHex(t, "5200000001006400640001")
	if assert.ErrorContains(t, err, "RelationMessage must have") {
		assert.NotContains(t, err.Error(), "panic")
	}
}

// TestC106_MinimalValidFrames: the smallest valid frames have exactly the
// bytes that the bound checks ask for, and still decode.
func TestC106_MinimalValidFrames(t *testing.T) {
	m, err := fvParseHex(t, "55000000014b00004e0000")
	require.NoError(t, err)
	upd := m.(*UpdateMessage)
	assert.Equal(t, uint32(1), upd.RelationID)
	assert.Equal(t, UpdateMessageTupleTypeKey, upd.OldTupleType)
	assert.Empty(t, upd.OldTuple.Columns)
	assert.Empty(t, upd.NewTuple.Columns)

	m, err = fvParseHex(t, "44000000014b0000")
	require.NoError(t, err)
	del := m.(*DeleteMessage)
	assert.Equal(t, uint32(1), del.RelationID)
	assert.Empty(t, del.OldTuple.Columns)

	m, err = fvParseHex(t, "54000000010000000007")
	require.NoError(t, err)
	assert.Equal(t, []uint32{7}, m.(*TruncateMessage).RelationIDs)

	m, err = fvParseHex(t, "4d0000000000000000010000000000")
	require.NoError(t, err)
	msg := m.(*LogicalDecodingMessage)
	assert.Equal(t, LSN(1), msg.LSN)
	assert.Empty(t, msg.Prefix)
	assert.Empty(t, msg.Content)

	// One text column whose data ends the frame.
	m, err = fvParseHex(t, "49000000014e0001740000000161")
	require.NoError(t, err)
	assert.Equal(t, []byte("a"), m.(*InsertMessage).Tuple.Columns[0].Data)
}
