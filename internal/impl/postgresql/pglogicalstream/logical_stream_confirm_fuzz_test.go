// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

// FuzzConfirmedLSN checks the flush positions that the stream confirms to
// Postgres, against two properties:
//
//   - No loss: a restart never skips a row that the pipeline did not
//     acknowledge. Postgres restarts decoding at the confirmed position, and
//     skips each transaction whose commit record starts below it.
//   - No going back: a confirmed position is never below an earlier one.
//     Postgres minors from before May 2025 move the slot back, so a restart
//     replays rows that were acknowledged. Later minors ignore the lower
//     position, so the slot does not advance until a higher one comes.
//
// Each run plays one walScenario and one ackSchedule:
//
//  1. The WAL input becomes a model WAL: up to 3 concurrent transactions
//     write rows and commit, in any interleave. A row can hold a TOAST value,
//     which the WAL stores out of line, so its pgoutput payload is much longer
//     than its WAL record. A transaction can also write to a table that the
//     publication does not hold. Two flags pick how the stream sees it: as
//     Postgres 13 and 14 do, pgoutput can send a transaction with no rows as
//     an empty begin and commit, and the stream can emit transaction markers.
//  2. The WAL becomes the frames that pgoutput sends: one transaction at a
//     time, in commit order, each frame with the WALStart that Postgres gives
//     it.
//  3. The real streamMessages reads the frames from a fake walsender, with a
//     small row cap, so some batches end inside a transaction.
//  4. The schedule input acknowledges the batches as the input does: the
//     pipeline acknowledges batches in any order, a checkpoint tracker
//     resolves them in order, and the resolved positions reach AckLSN in any
//     order, because the acknowledgements run concurrently. After each
//     AckLSN, the walsender asks for a status update and records the
//     confirmed position.
//
// The record sizes of the model WAL are approximate. The checks do not need
// exact sizes: they need the LSNs that Postgres puts on the frames, and
// records that follow each other with no gap.
//
// The model has no heartbeat. A commit that emitted nothing comes from an
// empty transaction, see walScenario.emptyTxns.
//
// CI runs only the seeds. To fuzz:
//
//	go test ./internal/impl/postgresql/pglogicalstream/ -run '^$' -fuzz FuzzConfirmedLSN -fuzztime 2m
func FuzzConfirmedLSN(f *testing.F) {
	// Two transactions commit one after the other, and the pipeline
	// acknowledges the row of the first. The commit record of the second
	// starts at the end LSN of the first, so a confirmed position past that
	// end LSN skips the second transaction.
	f.Add(
		walSeed{rowCap: 1, steps: []seedStep{smallRow(0), smallRow(1), commit(0), commit(1)}}.bytes(),
		ackSchedule{ackBatch(0), callAckLSN(0)}.bytes(),
	)
	// The batch ends after a TOAST row, and the pipeline acknowledges it. The
	// payload of that row is longer than the WAL up to its commit, so a stamp
	// of WALStart plus payload length skips the transaction, and the small
	// row after the TOAST row is lost.
	f.Add(
		walSeed{rowCap: 1, steps: []seedStep{toastRow(0), smallRow(0), commit(0)}}.bytes(),
		ackSchedule{ackBatch(0), callAckLSN(0)}.bytes(),
	)
	// Two transactions, one batch each. Both batches resolve, and their
	// positions reach AckLSN in the reverse order. The second AckLSN has the
	// lower position.
	f.Add(
		walSeed{rowCap: 1, steps: []seedStep{smallRow(0), commit(0), smallRow(1), commit(1)}}.bytes(),
		ackSchedule{ackBatch(0), ackBatch(0), callAckLSN(1), callAckLSN(0)}.bytes(),
	)
	// The positions reach AckLSN in order, but the second one is lower. The
	// first transaction commits while the second one is open, and the batch
	// of the second transaction ends after its first row. The first batch is
	// stamped with the end LSN of the first transaction, and the second batch
	// with the LSN of its row, which comes before that end LSN in the WAL.
	f.Add(
		walSeed{rowCap: 1, steps: []seedStep{smallRow(0), smallRow(1), commit(0), smallRow(1), commit(1)}}.bytes(),
		ackSchedule{ackBatch(0), callAckLSN(0), ackBatch(0), callAckLSN(0)}.bytes(),
	)
	// Three interleaved transactions, writes to an unpublished table, and
	// acknowledgements out of order.
	f.Add(
		walSeed{rowCap: 2, steps: []seedStep{
			smallRow(0), smallRow(1), smallRow(2),
			unpublishedWrite(0), toastRow(1), unpublishedWrite(2),
			smallRow(0), commit(1), commit(2), commit(0),
		}}.bytes(),
		ackSchedule{ackBatch(1), ackBatch(0), callAckLSN(1), ackBatch(0), callAckLSN(0), callAckLSN(0)}.bytes(),
	)
	// Empty transactions before and after a transaction with a row. The
	// stream confirms the first empty commit before the row is handed over,
	// so the next status update must not go back to the start. Once the row
	// is acknowledged, the stream confirms the last empty commit, for which no
	// row was acknowledged.
	f.Add(
		walSeed{rowCap: 1, emptyTxns: true, steps: []seedStep{
			unpublishedWrite(0), commit(0), smallRow(1), commit(1), unpublishedWrite(2), commit(2),
		}}.bytes(),
		ackSchedule{ackBatch(0), callAckLSN(0)}.bytes(),
	)
	// Transaction markers with a row cap of 1: batches end on a begin, whose
	// stamp is that of the first row after it.
	f.Add(
		walSeed{rowCap: 1, txnMarkers: true, emptyTxns: true, steps: []seedStep{
			smallRow(0), smallRow(0), commit(0), unpublishedWrite(1), commit(1), smallRow(2), commit(2),
		}}.bytes(),
		ackSchedule{ackBatch(0), ackBatch(0), callAckLSN(1), ackBatch(0), callAckLSN(0), ackBatch(0), callAckLSN(0)}.bytes(),
	)

	f.Fuzz(func(t *testing.T, wal, schedule []byte) {
		sc := decodeWALScenario(wal)
		run := playScenario(t, sc, decodeAckSchedule(schedule))
		requireCommitOrder(t, sc, run.delivered)
		for i, p := range run.polls {
			requireNoLoss(t, sc, p)
			if i > 0 {
				requireNoGoingBack(t, sc, run.polls[i-1], p)
			}
		}
	})
}

// ---------------------------------------------------------------------------
// The scenario.

// walScenario is the WAL that FuzzConfirmedLSN plays: the committed
// transactions of a model WAL, and the row cap of the stream batch.
type walScenario struct {
	// startLSN is the LSN of the first record of the WAL. The stream starts
	// from it.
	startLSN LSN
	// txns holds the committed transactions that pgoutput sends, in commit
	// order. A transaction that writes only to an unpublished table is in it
	// only when emptyTxns is set.
	txns []walTxn
	// rowCap is the row cap of the stream batch.
	rowCap int
	// emptyTxns makes pgoutput send a transaction with no rows as a begin and
	// a commit, as Postgres 13 and 14 do. Postgres 15 and later send nothing
	// for it. Without markers, its commit emits nothing, so it is the commit
	// that the stream confirms with no row acknowledged for it.
	emptyTxns bool
	// txnMarkers makes the stream emit the begin and commit of each
	// transaction as messages, so a batch can end on a marker.
	txnMarkers bool
}

// walTxn is one committed transaction of the model WAL.
type walTxn struct {
	xid uint32
	// firstLSN is the start of the first record of the transaction. pgoutput
	// stamps the begin frame with it.
	firstLSN LSN
	rows     []walRow
	// commitLSN is the start of the commit record. It decides if a restart
	// skips the transaction, see skippedOnRestartFrom.
	commitLSN LSN
	// endLSN is the end of the commit record. pgoutput stamps the commit
	// frame with it.
	endLSN LSN
}

// skippedOnRestartFrom reports if Postgres skips the transaction when it
// restarts decoding at the confirmed flush position. Postgres moves the
// start of decoding up to the confirmed position (CreateDecodingContext in
// logical.c), and skips a transaction whose commit record starts below it
// (DecodeTXNNeedSkip in decode.c, which calls SnapBuildXactNeedsSkip in
// snapbuild.c with the start of the commit record).
func (txn walTxn) skippedOnRestartFrom(confirmed LSN) bool {
	return txn.commitLSN < confirmed
}

// walRow is one insert into the published table.
type walRow struct {
	id int64
	// lsn is the start of the heap insert record. pgoutput stamps the insert
	// frame with it.
	lsn   LSN
	value string
}

// insertPayload is the pgoutput insert message of the row.
func (r walRow) insertPayload() []byte {
	return encodeInsert(walRelationID, []string{strconv.FormatInt(r.id, 10), r.value})
}

// messageCount is the number of messages that the stream emits: the rows,
// and with markers a begin and a commit per transaction.
func (sc walScenario) messageCount() int {
	n := 0
	for _, txn := range sc.txns {
		n += len(txn.rows)
		if sc.txnMarkers {
			n += 2
		}
	}
	return n
}

// unrequestedUpdates is the number of status updates that the stream sends
// while it reads the frames, before the test asks for one. An empty commit
// before the first batch with rows raises the position that the stream can
// confirm with nothing acknowledged (see confirmLedger), and the stream sends
// it at the top of its loop. With markers, an empty transaction emits
// messages, so it is a batch with rows.
func (sc walScenario) unrequestedUpdates() int {
	if sc.txnMarkers {
		return 0
	}
	n := 0
	for _, txn := range sc.txns {
		if len(txn.rows) > 0 {
			break
		}
		n++
	}
	return n
}

// String prints the scenario in a failure message.
func (sc walScenario) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "row cap %d, empty transactions %t, markers %t\n", sc.rowCap, sc.emptyTxns, sc.txnMarkers)
	for _, txn := range sc.txns {
		fmt.Fprintf(&b, "  xid %d: first %s, commit %s, end %s, rows",
			txn.xid, txn.firstLSN, txn.commitLSN, txn.endLSN)
		for _, r := range txn.rows {
			fmt.Fprintf(&b, " %d@%s (%d B payload)", r.id, r.lsn, len(r.insertPayload()))
		}
		b.WriteString("\n")
	}
	return b.String()
}

// ---------------------------------------------------------------------------
// The WAL input.

const (
	// walScenarioTxns is the number of transactions that can be open at the
	// same time.
	walScenarioTxns = 3
	// walScenarioMaxSteps caps the steps read from one input.
	walScenarioMaxSteps = 64
	// rowCapChoices is the number of row caps: 1 to rowCapChoices.
	rowCapChoices = 4

	// smallValueLenChoices is the number of value lengths of a small row: 0
	// to smallValueLenChoices-1 bytes.
	smallValueLenChoices = 64
	// toastValueMinLen is the shortest TOAST value. Postgres moves a value
	// out of line when the row passes about 2 KB (TOAST_TUPLE_THRESHOLD).
	toastValueMinLen = 2000
	// toastValueLenStep and toastValueLenChoices give the other TOAST value
	// lengths: toastValueMinLen plus a multiple of toastValueLenStep.
	toastValueLenStep    = 32
	toastValueLenChoices = 64
)

// stepKind is what one step of a scenario writes to the WAL.
type stepKind int

const (
	// stepSmallRow writes a row whose value is in the heap insert record.
	stepSmallRow stepKind = iota
	// stepToastRow writes a row whose value is in TOAST chunk records.
	stepToastRow
	// stepUnpublishedWrite writes to a table that the publication does not
	// hold: a WAL record with no frame.
	stepUnpublishedWrite
	// stepCommit commits a transaction, if it is open.
	stepCommit
	stepKinds
)

// decodeWALScenario reads a scenario from the WAL input. Each byte is one
// choice, taken modulo the number of options, so every input is a valid
// scenario. Once the input is used up, every choice is 0.
//
// The layout is: the row cap, the flags (bit 0 emptyTxns, bit 1 txnMarkers),
// then the steps. A step byte b picks the
// transaction b%walScenarioTxns and the kind (b/walScenarioTxns)%stepKinds.
// A row step reads one more byte, the length of its value. At the end, every
// open transaction commits. walSeed writes this layout, so the seeds and
// this function must change together.
func decodeWALScenario(input []byte) walScenario {
	in := fuzzBytes(input)
	rowCap := 1 + in.next(rowCapChoices)
	flags := in.next(4)
	emptyTxns, txnMarkers := flags&1 != 0, flags&2 != 0

	w := newWALWriter(LSN(0x1000000))
	for step := 0; step < walScenarioMaxSteps && !in.done(); step++ {
		b := in.next(256)
		txn := b % walScenarioTxns
		switch stepKind((b / walScenarioTxns) % int(stepKinds)) {
		case stepSmallRow:
			w.smallRow(txn, in.next(smallValueLenChoices))
		case stepToastRow:
			w.toastRow(txn, toastValueMinLen+toastValueLenStep*in.next(toastValueLenChoices))
		case stepUnpublishedWrite:
			w.unpublishedWrite(txn)
		case stepCommit:
			w.commit(txn)
		}
	}
	w.commitAll()
	txns := w.committed
	if !emptyTxns {
		txns = slices.DeleteFunc(txns, func(txn walTxn) bool { return len(txn.rows) == 0 })
	}
	return walScenario{
		startLSN:   w.startLSN,
		txns:       txns,
		rowCap:     rowCap,
		emptyTxns:  emptyTxns,
		txnMarkers: txnMarkers,
	}
}

// walSeed is a WAL input written as the scenario it decodes to, so that a
// seed reads as its history.
type walSeed struct {
	rowCap     int
	emptyTxns  bool
	txnMarkers bool
	steps      []seedStep
}

// seedStep is the bytes of one step, in the layout of decodeWALScenario.
type seedStep []byte

// seedValueLen is the value length of a small row in a seed. A TOAST row in a
// seed has the value length byte 0, so its value is toastValueMinLen bytes.
const seedValueLen = 5

func (s walSeed) bytes() []byte {
	var flags byte
	if s.emptyTxns {
		flags |= 1
	}
	if s.txnMarkers {
		flags |= 2
	}
	out := []byte{byte(s.rowCap - 1), flags}
	for _, st := range s.steps {
		out = append(out, st...)
	}
	return out
}

func stepByte(kind stepKind, txn int) byte {
	return byte(int(kind)*walScenarioTxns + txn)
}

func smallRow(txn int) seedStep {
	return seedStep{stepByte(stepSmallRow, txn), seedValueLen}
}

func toastRow(txn int) seedStep {
	return seedStep{stepByte(stepToastRow, txn), 0}
}

func unpublishedWrite(txn int) seedStep {
	return seedStep{stepByte(stepUnpublishedWrite, txn)}
}

func commit(txn int) seedStep {
	return seedStep{stepByte(stepCommit, txn)}
}

// ---------------------------------------------------------------------------
// The WAL model.

// Record sizes of the model WAL, in bytes.
const (
	// walHeapInsertBase is the size of a heap insert record without its
	// tuple data: the record header, the block reference and the heap
	// header.
	walHeapInsertBase = 64
	// walInt8Size is the size of the int8 id column in the tuple data.
	walInt8Size = 8
	// walToastPointerSize is the size of an out-of-line TOAST pointer in the
	// tuple data.
	walToastPointerSize = 18
	// walToastChunkOverhead is what the TOAST chunk records of one value add
	// to the value bytes.
	walToastChunkOverhead = 64
	// walUnpublishedTupleSize is the tuple data of a write to the
	// unpublished table.
	walUnpublishedTupleSize = 16
	// walCommitSize is the size of a commit record with no subtransactions
	// and no invalidations.
	walCommitSize = 40
)

// walWriter appends records to a model WAL and keeps the transactions that
// are open. Each record starts where the last one ends, because Postgres
// aligns each record to 8 bytes (MAXALIGN) and leaves no gap.
type walWriter struct {
	startLSN LSN
	// nextLSN is where the next record starts.
	nextLSN LSN
	// open holds the open transaction of each index, nil if none.
	open [walScenarioTxns]*walTxn
	// committed holds the committed transactions, in commit order.
	committed []walTxn
	nextXid   uint32
	nextRowID int64
}

func newWALWriter(start LSN) *walWriter {
	return &walWriter{startLSN: start, nextLSN: start, nextXid: 1000, nextRowID: 1}
}

func (w *walWriter) smallRow(txn, valueLen int) {
	value := strings.Repeat("s", valueLen)
	w.addRow(txn, w.appendRecord(txn, walHeapInsertBase+walInt8Size+valueLen), value)
}

// toastRow writes the TOAST chunk records of the value first, then the heap
// insert record that points to them. The row LSN is that of the heap insert.
func (w *walWriter) toastRow(txn, valueLen int) {
	value := strings.Repeat("t", valueLen)
	w.appendRecord(txn, walToastChunkOverhead+valueLen)
	w.addRow(txn, w.appendRecord(txn, walHeapInsertBase+walInt8Size+walToastPointerSize), value)
}

func (w *walWriter) unpublishedWrite(txn int) {
	w.appendRecord(txn, walHeapInsertBase+walUnpublishedTupleSize)
}

func (w *walWriter) commit(txn int) {
	t := w.open[txn]
	if t == nil {
		return
	}
	t.commitLSN = w.nextLSN
	w.nextLSN += align8(walCommitSize)
	t.endLSN = w.nextLSN
	w.committed = append(w.committed, *t)
	w.open[txn] = nil
}

// commitAll commits the open transactions, in the order of their index.
func (w *walWriter) commitAll() {
	for txn := range w.open {
		w.commit(txn)
	}
}

// appendRecord appends a record of the transaction, which it begins if it is
// not open, and returns the start of the record.
func (w *walWriter) appendRecord(txn, size int) LSN {
	if w.open[txn] == nil {
		w.open[txn] = &walTxn{xid: w.nextXid, firstLSN: w.nextLSN}
		w.nextXid++
	}
	start := w.nextLSN
	w.nextLSN += align8(size)
	return start
}

func (w *walWriter) addRow(txn int, lsn LSN, value string) {
	w.open[txn].rows = append(w.open[txn].rows, walRow{id: w.nextRowID, lsn: lsn, value: value})
	w.nextRowID++
}

func align8(n int) LSN {
	return LSN((n + 7) &^ 7)
}

// ---------------------------------------------------------------------------
// The frames.

const walRelationID = uint32(16385)

// frames encodes the XLogData frames that pgoutput sends for the scenario.
// Each frame carries the WALStart that Postgres gives it (ctx->write_location
// in logical.c): the first LSN of the transaction for a begin, the change LSN
// for an insert, and the end LSN of the transaction for a commit.
func (sc walScenario) frames() [][]byte {
	var (
		out          [][]byte
		relationSent bool
	)
	for _, txn := range sc.txns {
		out = append(out, encodeXLogData(txn.firstLSN, encodeBegin(txn.commitLSN, txn.xid)))
		for _, r := range txn.rows {
			if !relationSent {
				// pgoutput sends the relation in the change callback of the
				// first row, at the same write location.
				out = append(out, encodeXLogData(r.lsn, encodeRelation(walRelationID, "public", "t",
					[]string{"id", "value"}, []uint32{20 /* int8 */, 25 /* text */})))
				relationSent = true
			}
			out = append(out, encodeXLogData(r.lsn, r.insertPayload()))
		}
		out = append(out, encodeXLogData(txn.endLSN, encodeCommit(txn.commitLSN, txn.endLSN)))
	}
	return out
}

// ---------------------------------------------------------------------------
// The acknowledgements.

// ackSchedule is the order in which the pipeline acknowledges the batches of
// the stream, and in which the resolved positions reach AckLSN.
type ackSchedule []ackOp

// ackOp is one step of an ackSchedule. choice picks among the candidates of
// the step, modulo their number; a step with no candidate does nothing.
type ackOp struct {
	kind   ackOpKind
	choice int
}

type ackOpKind int

const (
	// opAckBatch makes the pipeline acknowledge one of the batches that it
	// did not acknowledge yet. The checkpoint tracker then resolves the
	// highest position that it can, which queues one AckLSN call, as the ack
	// function of the input does.
	opAckBatch ackOpKind = iota
	// opCallAckLSN makes one of the queued AckLSN calls, and asks for a
	// status update.
	opCallAckLSN
	ackOpKinds
)

// ackScheduleMaxOps caps the steps read from one schedule input.
const ackScheduleMaxOps = 64

// decodeAckSchedule reads a schedule from the schedule input: two bytes per
// step, the kind (modulo ackOpKinds) and the choice. ackSchedule.bytes
// writes this layout.
func decodeAckSchedule(input []byte) ackSchedule {
	in := fuzzBytes(input)
	var s ackSchedule
	for len(s) < ackScheduleMaxOps && !in.done() {
		s = append(s, ackOp{kind: ackOpKind(in.next(int(ackOpKinds))), choice: in.next(256)})
	}
	return s
}

func (s ackSchedule) bytes() []byte {
	var out []byte
	for _, op := range s {
		out = append(out, byte(op.kind), byte(op.choice))
	}
	return out
}

// ackBatch acknowledges the i-th batch of those not acknowledged yet.
func ackBatch(i int) ackOp {
	return ackOp{kind: opAckBatch, choice: i}
}

// callAckLSN makes the i-th of the queued AckLSN calls.
func callAckLSN(i int) ackOp {
	return ackOp{kind: opCallAckLSN, choice: i}
}

// resolvedPosition is a position that the checkpoint tracker resolves: the
// AckLSN stamp of the last message of a batch, and the number of rows (not
// markers) up to and including that message.
type resolvedPosition struct {
	lsn  string
	rows int
}

// pipeline acknowledges the batches of the stream as the input does: it
// tracks each batch in a checkpoint tracker (the same library as the input,
// see checkpointTracker in input_pg_stream.go), acknowledges batches in any
// order, and queues the position that each acknowledgement resolves.
type pipeline struct {
	// unacked holds the resolve function of each batch that the pipeline
	// did not acknowledge yet, in stream order.
	unacked []func() *resolvedPosition
	// queued holds the resolved positions whose AckLSN call is not made yet.
	queued []resolvedPosition
}

func newPipeline(ctx context.Context, t *testing.T, batches [][]StreamMessage) *pipeline {
	t.Helper()
	tracker := checkpoint.NewCapped[resolvedPosition](math.MaxInt64)
	p := &pipeline{}
	rows := 0
	for _, batch := range batches {
		for _, m := range batch {
			if !isTxnMarker(m) {
				rows++
			}
		}
		last := batch[len(batch)-1]
		require.NotNil(t, last.AckLSN)
		resolve, err := tracker.Track(ctx, resolvedPosition{lsn: *last.AckLSN, rows: rows}, int64(len(batch)))
		require.NoError(t, err)
		p.unacked = append(p.unacked, resolve)
	}
	return p
}

func (p *pipeline) ackBatch(choice int) {
	resolve, ok := takeAt(&p.unacked, choice)
	if !ok {
		return
	}
	if pos := resolve(); pos != nil {
		p.queued = append(p.queued, *pos)
	}
}

// takeAt removes the element at choice, modulo the length of s, and returns
// it. It returns false if s is empty.
func takeAt[T any](s *[]T, choice int) (T, bool) {
	if len(*s) == 0 {
		var zero T
		return zero, false
	}
	i := choice % len(*s)
	v := (*s)[i]
	*s = slices.Delete(*s, i, i+1)
	return v, true
}

// ---------------------------------------------------------------------------
// The run.

// streamRun is what one play of a scenario observed.
type streamRun struct {
	// delivered holds the row ids in the order that the stream emitted them.
	delivered []int64
	// polls holds the status updates that the stream sent while it read the
	// frames, then the one before the first AckLSN call, then one per AckLSN
	// call, in order.
	polls []statusPoll
}

// statusPoll is the status update that the stream sent after one AckLSN
// call.
type statusPoll struct {
	// confirmed is the flush position of the status update.
	confirmed LSN
	// ackedRows is the number of rows, in stream order, that the AckLSN calls
	// made so far cover: the rows of the highest position that reached
	// AckLSN.
	ackedRows int
}

// playScenario plays the scenario against the real streamMessages: it
// receives every row, plays the schedule, and stops the stream.
func playScenario(t *testing.T, sc walScenario, schedule ackSchedule) streamRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	fs := startFuzzStream(ctx, t, sc)
	batches := fs.receiveBatches(ctx, sc.messageCount())

	var (
		run       = streamRun{delivered: rowIDs(t, batches)}
		pipe      = newPipeline(ctx, t, batches)
		ackedRows int
	)
	for range sc.unrequestedUpdates() {
		run.polls = append(run.polls, statusPoll{confirmed: fs.nextStatusUpdate(ctx)})
	}
	// The stream can hand over the last batch before it checks its position
	// at the top of its loop. The first poll waits for that check, so that an
	// AckLSN call cannot reach it. It also confirms the start position, the
	// first position that the later polls must not go below.
	run.polls = append(run.polls, statusPoll{confirmed: fs.requestStatusUpdate(ctx)})
	for _, op := range schedule {
		switch op.kind {
		case opAckBatch:
			pipe.ackBatch(op.choice)
		case opCallAckLSN:
			pos, ok := takeAt(&pipe.queued, op.choice)
			if !ok {
				continue
			}
			require.NoError(t, fs.s.AckLSN(ctx, pos.lsn))
			ackedRows = max(ackedRows, pos.rows)
			run.polls = append(run.polls, statusPoll{
				confirmed: fs.requestStatusUpdate(ctx),
				ackedRows: ackedRows,
			})
		}
	}

	fs.stop(ctx)
	fs.requireNoUnrequestedUpdate(ctx)
	return run
}

// fuzzStream is one run of the real streamMessages against a
// recordingWalSender. Its methods fail t when the stream or the walsender
// does not answer before their ctx ends.
type fuzzStream struct {
	t   *testing.T
	s   *Stream
	srv *recordingWalSender
	// done receives what streamMessages returns.
	done chan error
}

func startFuzzStream(ctx context.Context, t *testing.T, sc walScenario) *fuzzStream {
	t.Helper()
	srv := newRecordingWalSender(t, sc.frames())
	cfg, err := pgconn.ParseConfig("postgres://fuzz@127.0.0.1/fuzz?sslmode=disable")
	require.NoError(t, err)
	cfg.DialFunc = srv.dial

	s := startTestStream(ctx, t, cfg, "fuzz", sc.startLSN)
	// The stream starts acknowledged at its start position, as NewPgStream
	// sets it.
	s.acked.raise(sc.startLSN)
	// Long enough that no timer sends a status update: the stream sends one
	// only when the walsender asks for it.
	s.standbyMessageTimeout = time.Hour
	s.streamMaxRows = sc.rowCap
	s.includeTxnMarkers = sc.txnMarkers

	fs := &fuzzStream{t: t, s: s, srv: srv, done: make(chan error, 1)}
	go func() { fs.done <- s.streamMessages(sc.startLSN) }()
	return fs
}

func (fs *fuzzStream) receiveBatches(ctx context.Context, wantRows int) [][]StreamMessage {
	fs.t.Helper()
	var (
		batches [][]StreamMessage
		rows    int
	)
	for rows < wantRows {
		select {
		case batch := <-fs.s.messages:
			batches = append(batches, batch)
			rows += len(batch)
		case err := <-fs.done:
			fs.t.Fatalf("streamMessages exited after %d of %d rows: %v", rows, wantRows, err)
		case <-ctx.Done():
			fs.t.Fatalf("timed out after %d of %d rows", rows, wantRows)
		}
	}
	return batches
}

// requestStatusUpdate has the walsender send a keepalive that asks for a
// reply, and returns the flush position of the status update that the stream
// sends for it.
func (fs *fuzzStream) requestStatusUpdate(ctx context.Context) LSN {
	fs.t.Helper()
	select {
	case <-fs.srv.framesSent:
		require.NoError(fs.t, fs.srv.sendErr)
	case <-ctx.Done():
		fs.t.Fatal("timed out waiting for the frames to go out")
	}
	fs.srv.backend.Send(&pgproto3.CopyData{Data: replyRequestedKeepalive()})
	require.NoError(fs.t, fs.srv.backend.Flush())
	return fs.nextStatusUpdate(ctx)
}

// nextStatusUpdate returns the flush position of the next status update that
// the walsender receives.
func (fs *fuzzStream) nextStatusUpdate(ctx context.Context) LSN {
	fs.t.Helper()
	select {
	case flush := <-fs.srv.updates:
		return flush
	case err := <-fs.done:
		fs.t.Fatalf("streamMessages exited before it sent a status update: %v", err)
	case <-ctx.Done():
		fs.t.Fatal("timed out waiting for a status update")
	}
	return 0
}

// stop stops the stream and closes the connection.
func (fs *fuzzStream) stop(ctx context.Context) {
	fs.t.Helper()
	fs.s.shutSig.TriggerSoftStop()
	select {
	// The stop cancels the blocked receive, so streamMessages can return that
	// error. The checks read what the walsender received, not this error.
	case <-fs.done: //nolint:errcheck // see above
	case <-ctx.Done():
		fs.t.Fatal("timed out waiting for streamMessages to stop")
	}
	require.NoError(fs.t, fs.s.pgConn.Close(ctx))
}

// requireNoUnrequestedUpdate waits until the client has closed the
// connection, and checks that the stream sent no status update that the test
// did not ask for.
func (fs *fuzzStream) requireNoUnrequestedUpdate(ctx context.Context) {
	fs.t.Helper()
	select {
	case <-fs.srv.done:
	case <-ctx.Done():
		fs.t.Fatal("timed out waiting for the fake walsender")
	}
	select {
	case flush := <-fs.srv.updates:
		fs.t.Fatalf("the stream sent a status update (flush %s) that the test did not ask for, "+
			"so the test cannot pair status updates with AckLSN calls", flush)
	default:
	}
}

// rowIDs gives the ids of the rows in the batches, in order. It skips the
// transaction markers.
func rowIDs(t *testing.T, batches [][]StreamMessage) []int64 {
	t.Helper()
	var ids []int64
	for _, batch := range batches {
		for _, m := range batch {
			if isTxnMarker(m) {
				continue
			}
			data, ok := m.Data.(map[string]any)
			require.True(t, ok, "row data is %T", m.Data)
			id, ok := data["id"].(int64)
			require.True(t, ok, "row id is %T", data["id"])
			ids = append(ids, id)
		}
	}
	return ids
}

func isTxnMarker(m StreamMessage) bool {
	return m.Operation == BeginOpType || m.Operation == CommitOpType
}

// ---------------------------------------------------------------------------
// The checks.

// requireCommitOrder checks that the stream emitted every row once, in
// commit order. Row i is then the same row in the scenario and in the run.
func requireCommitOrder(t *testing.T, sc walScenario, delivered []int64) {
	t.Helper()
	var want []int64
	for _, txn := range sc.txns {
		for _, r := range txn.rows {
			want = append(want, r.id)
		}
	}
	require.Equal(t, want, delivered, "rows must come in commit order")
}

// requireNoLoss checks that a restart from the confirmed position of the
// poll decodes again each row that the AckLSN calls do not cover.
func requireNoLoss(t *testing.T, sc walScenario, p statusPoll) {
	t.Helper()
	row := 0
	for _, txn := range sc.txns {
		for _, r := range txn.rows {
			row++
			if row > p.ackedRows && txn.skippedOnRestartFrom(p.confirmed) {
				t.Fatalf("a restart from confirmed position %s skips transaction %d "+
					"(commit record at %s), but its row %d was not acknowledged "+
					"(%d rows acknowledged)\n%s",
					p.confirmed, txn.xid, txn.commitLSN, r.id, p.ackedRows, sc)
			}
		}
	}
}

// requireNoGoingBack checks that the confirmed position of a poll is not
// below that of the poll before it.
func requireNoGoingBack(t *testing.T, sc walScenario, before, after statusPoll) {
	t.Helper()
	if after.confirmed < before.confirmed {
		t.Fatalf("the confirmed position goes back from %s (%d rows acknowledged) "+
			"to %s (%d rows acknowledged)\n%s",
			before.confirmed, before.ackedRows, after.confirmed, after.ackedRows, sc)
	}
}

// ---------------------------------------------------------------------------
// The fake walsender.

// recordingWalSender is a fake walsender. It sends a fixed list of frames,
// sends a keepalive that asks for a reply when the test asks for a status
// update, and passes on the flush position of each status update that it
// receives. It talks over net.Pipe, because a TCP connection per fuzz run
// uses up the local ports.
//
// The test pairs each status update with the keepalive before it. That is
// right only if the stream sends a status update for nothing else. After the
// frames are read, a position changes only on AckLSN, and the test asks for a
// status update after each AckLSN call. While the stream reads, it sends the
// number of updates that walScenario.unrequestedUpdates gives, and the test
// reads them first. requireNoUnrequestedUpdate checks that no other comes.
type recordingWalSender struct {
	// client is the end of the pipe that pgconn dials first.
	client net.Conn
	dialed atomic.Bool
	// backend is the server end of the replication connection. It is set
	// before framesSent closes.
	backend *pgproto3.Backend
	// framesSent closes when the handshake is over and every frame is sent.
	// sendErr holds the error of either, and is safe to read once framesSent
	// is closed.
	framesSent chan struct{}
	sendErr    error
	// updates receives the flush position of each status update.
	updates chan LSN
	// done closes when the client has closed the connection.
	done chan struct{}
}

func newRecordingWalSender(t *testing.T, frames [][]byte) *recordingWalSender {
	t.Helper()
	client, conn := net.Pipe()
	srv := &recordingWalSender{
		client:     client,
		framesSent: make(chan struct{}),
		updates:    make(chan LSN, 2*ackScheduleMaxOps),
		done:       make(chan struct{}),
	}
	go srv.serve(conn, frames)
	t.Cleanup(func() { _ = client.Close(); _ = conn.Close() })
	return srv
}

// dial gives pgconn the client end of the pipe. The stream dials once: pgconn
// cancels a receive with a deadline, not with a new connection. So a second
// dial is an unplanned reconnect, and it fails.
func (srv *recordingWalSender) dial(context.Context, string, string) (net.Conn, error) {
	if !srv.dialed.CompareAndSwap(false, true) {
		return nil, errors.New("the fake walsender accepts one connection")
	}
	return srv.client, nil
}

func (srv *recordingWalSender) serve(conn net.Conn, frames [][]byte) {
	defer close(srv.done)
	defer conn.Close()
	be, err := acceptReplication(conn)
	if err != nil {
		srv.sendErr = err
		close(srv.framesSent)
		return
	}
	srv.backend = be

	// Read in a goroutine of its own: net.Pipe writes wait for a reader, so a
	// status update that the stream sends while frames go out must not wait
	// for the frames to end.
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		srv.readStatusUpdates(be)
	}()
	srv.sendErr = sendFrames(be, frames)
	close(srv.framesSent)
	<-readDone
}

// readStatusUpdates passes on each status update until the client closes
// the connection.
func (srv *recordingWalSender) readStatusUpdates(be *pgproto3.Backend) {
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		switch msg := msg.(type) {
		case *pgproto3.CopyData:
			if flush, ok := standbyFlushPosition(msg.Data); ok {
				srv.updates <- flush
			}
		case *pgproto3.Terminate:
			return
		}
	}
}

// replyRequestedKeepalive is a primary keepalive message that asks for a
// reply: 'k', the server WAL end, the server time and the reply flag.
func replyRequestedKeepalive() []byte {
	buf := []byte{PrimaryKeepaliveMessageByteID}
	buf = binary.BigEndian.AppendUint64(buf, 0)
	buf = binary.BigEndian.AppendUint64(buf, uint64(timeToPgTime(time.Now())))
	return append(buf, 1)
}

// standbyFlushPosition reads the flush position of a standby status update:
// 'r', then the write, flush and apply positions, the client time and the
// reply flag.
func standbyFlushPosition(data []byte) (LSN, bool) {
	if len(data) < 17 || data[0] != StandbyStatusUpdateByteID {
		return 0, false
	}
	return LSN(binary.BigEndian.Uint64(data[9:17])), true
}

// ---------------------------------------------------------------------------

// fuzzBytes hands out the choices of a fuzz input, one byte each. Once the
// input is used up, every choice is 0.
type fuzzBytes []byte

func (b *fuzzBytes) next(n int) int {
	if len(*b) == 0 {
		return 0
	}
	v := int((*b)[0]) % n
	*b = (*b)[1:]
	return v
}

func (b *fuzzBytes) done() bool {
	return len(*b) == 0
}
