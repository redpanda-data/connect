// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	// warmUp is how long the load runs before the measurement starts.
	warmUp = 3 * time.Second
	// tail is how long the load goes on after the scenario, so that the cost
	// of the end of a held transaction shows in the latency.
	tail = 12 * time.Second
	// drainTimeout is how long to wait for the last rows. A row that has not
	// arrived by then is counted as lost.
	drainTimeout = 4 * time.Minute
	// settle is how long to go on after the last row, so that duplicates can
	// arrive and the benchmark processor logs its sample of the last second.
	settle = 2 * time.Second

	// commitEvery is the pace of the single-row commits that sample the latency.
	commitEvery = 10 * time.Millisecond
	// redoPerStatementMB is about how much redo one statement of writeRedo writes.
	redoPerStatementMB = 0.5
	// truncateEvery keeps the table of writeRedo under about 200 MB.
	truncateEvery = 400
)

// scenario runs for about hold, on top of the single-row commits and the redo
// that every scenario writes.
type scenario func(ctx context.Context, l *load, hold time.Duration) error

var scenarios = map[string]scenario{
	"stream-steady": func(ctx context.Context, _ *load, hold time.Duration) error {
		return sleep(ctx, hold)
	},
	"stream-held-commit": func(ctx context.Context, l *load, hold time.Duration) error {
		tx, ids, err := l.holdTransaction(ctx, hold)
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("held transaction: %w", err)
		}
		l.led.commit(held, ids...)
		return nil
	},
	"stream-held-rollback": func(ctx context.Context, l *load, hold time.Duration) error {
		tx, _, err := l.holdTransaction(ctx, hold)
		if err != nil {
			return err
		}
		return tx.Rollback()
	},
}

// load writes to Oracle and records each committed row in the ledger.
//
// Its statements do not take the context: a COMMIT that is cancelled may or
// may not have happened, and the ledger could then not say what to expect.
type load struct {
	db *sql.DB
	// root is the root container, which has the redo statistics.
	root     *sql.DB
	led      *ledger
	redoMBps float64
}

// run writes the load around the scenario, and returns the redo position at the
// start and at the end of the measured period.
func (l *load) run(ctx context.Context, scenario scenario, hold time.Duration) (before, after redoPosition, err error) {
	ctx, stopWriters := context.WithCancel(ctx)
	defer stopWriters()
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return l.commitRows(ctx) })
	g.Go(func() error { return l.writeRedo(ctx) })
	g.Go(func() error {
		defer stopWriters()
		if err := sleep(ctx, warmUp); err != nil {
			return err
		}
		if before, err = readRedoPosition(ctx, l.root); err != nil {
			return err
		}
		if err := scenario(ctx, l, hold); err != nil {
			return err
		}
		if err := sleep(ctx, tail); err != nil {
			return err
		}
		after, err = readRedoPosition(ctx, l.root)
		return err
	})
	err = g.Wait()
	return before, after, err
}

// commitRows commits one captured row at a time until ctx is done.
func (l *load) commitRows(ctx context.Context) error {
	t := time.NewTicker(commitEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		id := l.led.newID()
		if _, err := l.db.Exec(insertRow, id, padFor(id)); err != nil {
			return fmt.Errorf("committing a row: %w", err)
		}
		l.led.commit(single, id)
	}
}

const insertRow = "INSERT INTO BENCH_ROWS (ID, PAD) VALUES (:1, :2)"

// writeRedo writes redo from a table that is not captured, until ctx is done.
// Oracle has to be busy for the cost of reading redo again to show.
func (l *load) writeRedo(ctx context.Context) error {
	if l.redoMBps <= 0 {
		return nil
	}
	t := time.NewTicker(time.Duration(redoPerStatementMB / l.redoMBps * float64(time.Second)))
	defer t.Stop()
	for i := 1; ; i++ {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		q := "INSERT INTO BENCH_NOISE SELECT RPAD('n', 2000, 'n') FROM DUAL CONNECT BY LEVEL <= 230"
		if i%truncateEvery == 0 {
			q = "TRUNCATE TABLE BENCH_NOISE REUSE STORAGE"
		}
		if _, err := l.db.Exec(q); err != nil {
			return fmt.Errorf("writing redo: %w", err)
		}
	}
}

// holdTransaction keeps a transaction open for hold, with one captured row at
// its start and one at its end. The caller ends it.
func (l *load) holdTransaction(ctx context.Context, hold time.Duration) (tx *sql.Tx, ids []int64, err error) {
	tx, err = l.db.Begin()
	if err != nil {
		return nil, nil, err
	}
	insert := func() error {
		id := l.led.newID()
		ids = append(ids, id)
		_, err := tx.Exec(insertRow, id, padFor(id))
		return err
	}
	err = insert()
	if err == nil {
		err = sleep(ctx, hold)
	}
	if err == nil {
		err = insert()
	}
	if err != nil {
		_ = tx.Rollback()
		return nil, nil, fmt.Errorf("held transaction: %w", err)
	}
	return tx, ids, nil
}

// drain waits until every committed row has arrived, or until drainTimeout. It
// commits to a table that is not captured, because the connector waits for
// min_scn_window_size SCNs before it reads the last ones.
func (l *load) drain(ctx context.Context) error {
	end := time.Now().Add(drainTimeout)
	for arrived := false; time.Now().Before(end); {
		if !arrived && l.led.pending() == 0 {
			arrived = true
			end = time.Now().Add(settle)
		}
		if err := sleep(ctx, 3*time.Millisecond); err != nil {
			return err
		}
		if _, err := l.db.Exec("INSERT INTO BENCH_NOISE VALUES ('drain')"); err != nil {
			return fmt.Errorf("draining: %w", err)
		}
	}
	return nil
}
