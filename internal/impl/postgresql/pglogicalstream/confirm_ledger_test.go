// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const ledgerStart LSN = 0x100

func TestConfirmLedgerSendsNothingBeforeAnAck(t *testing.T) {
	l := newConfirmLedger(ledgerStart)

	assert.Empty(t, confirmNow(t, l, ledgerStart, false))
}

func TestConfirmLedgerForcedUpdateRepeatsTheConfirmedPosition(t *testing.T) {
	l := newConfirmLedger(ledgerStart)

	assert.Equal(t, []LSN{ledgerStart}, confirmNow(t, l, ledgerStart, true))
}

func TestConfirmLedgerConfirmsTheAckedStamp(t *testing.T) {
	l := newConfirmLedger(ledgerStart)
	l.handedOver(true, 0x150, 0x150)

	assert.Equal(t, []LSN{0x150}, confirmNow(t, l, 0x150, false))
	assert.Empty(t, confirmNow(t, l, 0x150, false), "the position is already confirmed")
}

// TestConfirmLedgerAdvancesOverCommitsThatEmittedNothing: the consumer acked
// the last batch it got, and the reader then passed a commit with no rows
// (an untracked table, a heartbeat). Nothing is left to acknowledge below
// that commit, so it is confirmed.
func TestConfirmLedgerAdvancesOverCommitsThatEmittedNothing(t *testing.T) {
	l := newConfirmLedger(ledgerStart)
	l.handedOver(true, 0x150, 0x150)
	l.handedOver(false, 0x150, 0x200)

	assert.Equal(t, []LSN{0x200}, confirmNow(t, l, 0x150, false))
}

// TestConfirmLedgerForcedUpdateCanGoBack records today's behavior: the ledger
// confirmed a commit with no rows, and a new batch was then handed over. The
// acknowledged stamp is no longer the last hand-over, so a forced update
// sends the stamp, which is below the confirmed commit.
func TestConfirmLedgerForcedUpdateCanGoBack(t *testing.T) {
	l := newConfirmLedger(ledgerStart)
	l.handedOver(true, 0x150, 0x150)
	l.handedOver(false, 0x150, 0x200)
	assert.Equal(t, []LSN{0x200}, confirmNow(t, l, 0x150, false))

	l.handedOver(true, 0x250, 0x250)

	assert.Equal(t, []LSN{0x150}, confirmNow(t, l, 0x150, true))
}

// TestConfirmLedgerKeepsAnEqualStampOfABatchInsideATransaction: a stamp is
// the WALStart of a change, so two batches can end on the same stamp. Here the
// first batch ends on a commit at 0x150, and the second batch ends on the
// first row of the next transaction, which starts at 0x150 too. The rest of
// that transaction is not acknowledged, so the ledger must not confirm past
// 0x150 until its commit is acknowledged.
func TestConfirmLedgerKeepsAnEqualStampOfABatchInsideATransaction(t *testing.T) {
	l := newConfirmLedger(ledgerStart)
	l.handedOver(true, 0x150, 0x150)
	assert.Equal(t, []LSN{0x150}, confirmNow(t, l, 0x150, false))

	l.handedOver(true, 0x150, 0x150)
	assert.Empty(t, confirmNow(t, l, 0x150, false), "the second batch is not acknowledged")

	l.handedOver(true, 0x200, 0x200)
	assert.Empty(t, confirmNow(t, l, 0x150, false), "the rest of the transaction is not acknowledged")
	assert.Equal(t, []LSN{0x200}, confirmNow(t, l, 0x200, false))
}

// TestConfirmLedgerConfirmsAnOlderStampAsItIs: the consumer acked a batch
// that is not the last one it got. The commits after that batch hold rows
// that are not acknowledged, so the ledger confirms only the stamp.
func TestConfirmLedgerConfirmsAnOlderStampAsItIs(t *testing.T) {
	l := newConfirmLedger(ledgerStart)
	l.handedOver(true, 0x150, 0x150)
	l.handedOver(true, 0x250, 0x250)
	l.handedOver(false, 0x250, 0x300)

	assert.Equal(t, []LSN{0x150}, confirmNow(t, l, 0x150, false))
}

func TestConfirmLedgerRetriesAFailedSend(t *testing.T) {
	l := newConfirmLedger(ledgerStart)
	l.handedOver(true, 0x150, 0x150)

	errSend := errors.New("connection closed")
	sent, err := l.confirm(0x150, false, func(StandbyStatusUpdate) error { return errSend })
	require.ErrorIs(t, err, errSend)
	assert.False(t, sent)

	assert.Equal(t, []LSN{0x150}, confirmNow(t, l, 0x150, false), "the failed position is sent again")
}

// confirmNow calls confirm with acked and force, and returns the write
// positions of the status updates that it sent.
func confirmNow(t *testing.T, l *confirmLedger, acked LSN, force bool) []LSN {
	t.Helper()
	var positions []LSN
	sent, err := l.confirm(acked, force, func(u StandbyStatusUpdate) error {
		assert.True(t, u.ReplyRequested, "a status update asks for a reply")
		positions = append(positions, u.WALWritePosition)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, len(positions) > 0, sent)
	return positions
}
