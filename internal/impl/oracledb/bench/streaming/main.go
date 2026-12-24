// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

// Command streaming runs one streaming scenario of oracledb_cdc against a
// Redpanda Connect binary. It writes the load, receives the rows that the
// binary publishes, and writes metrics.json, which the bench helper puts into
// the result document.
//
// The binary is a black box: it can be any version. All times come from the
// clock of this process.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "github.com/sijms/go-ora/v2"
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
)

type options struct {
	scenario string
	bin      string
	config   string
	out      string
	hold     time.Duration
	redoMBps float64
}

func main() {
	var o options
	flag.StringVar(&o.scenario, "scenario", "stream-steady", "stream-steady, stream-held-commit or stream-held-rollback")
	flag.StringVar(&o.bin, "bin", os.Getenv("BENCH_CONNECT_BIN"), "Redpanda Connect binary under test")
	flag.StringVar(&o.config, "config", "benchmark_config_streaming.yaml", "pipeline config")
	flag.StringVar(&o.out, "out", os.Getenv("BENCH_OUT_DIR"), "directory for metrics.json and connect.log")
	flag.DurationVar(&o.hold, "hold", 45*time.Second, "length of the scenario, and of the held transaction")
	flag.Float64Var(&o.redoMBps, "redo", 40, "target MB/s of redo from a table that is not captured")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, o options) error {
	scenario, ok := scenarios[o.scenario]
	if !ok {
		return fmt.Errorf("unknown scenario %q", o.scenario)
	}
	// The PDB takes the load. The root container has the redo statistics.
	pdb, err := sql.Open("oracle", os.Getenv("BENCH_ORACLE_PDB_DSN"))
	if err != nil {
		return err
	}
	defer pdb.Close()
	root, err := sql.Open("oracle", os.Getenv("BENCH_ORACLE_DSN"))
	if err != nil {
		return err
	}
	defer root.Close()

	led := newLedger()
	conn, err := startConnect(ctx, o, led)
	if err != nil {
		return err
	}
	defer conn.kill()

	loadCtx, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	l := &load{db: pdb, led: led, redoMBps: o.redoMBps}
	g, gctx := errgroup.WithContext(loadCtx)
	g.Go(func() error { return l.commitRows(gctx) })
	g.Go(func() error { return l.writeRedo(gctx) })
	if err := sleep(gctx, warmUp); err != nil {
		return errors.Join(err, g.Wait())
	}

	before, err := readRedoPosition(ctx, root)
	if err != nil {
		return err
	}
	if err := scenario(gctx, l, o.hold); err != nil {
		return errors.Join(err, g.Wait())
	}
	if err := sleep(gctx, tail); err != nil {
		return errors.Join(err, g.Wait())
	}
	after, err := readRedoPosition(ctx, root)
	if err != nil {
		return err
	}
	stopLoad()
	if err := g.Wait(); err != nil {
		return err
	}

	if err := l.drain(ctx, drainTimeout); err != nil {
		return err
	}
	if err := conn.stop(); err != nil {
		return err
	}

	m := led.report(before.at, after.at)
	m.Performance.Load.RedoMBPerSec = float64(after.redoBytes-before.redoBytes) / 1e6 / after.at.Sub(before.at).Seconds()
	m.Performance.Mining = conn.mining(before, after)
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(o.out, "metrics.json"), raw, 0o644)
}

// redoPosition is how much redo the database had written at a moment, and the
// SCN at that moment. Two of them convert a range of SCNs to MB of redo.
type redoPosition struct {
	at        time.Time
	scn       uint64
	redoBytes int64
}

func readRedoPosition(ctx context.Context, db *sql.DB) (redoPosition, error) {
	p := redoPosition{at: time.Now()}
	err := db.QueryRowContext(ctx, `SELECT CURRENT_SCN, (SELECT VALUE FROM V$SYSSTAT WHERE NAME = 'redo size')
FROM V$DATABASE`).Scan(&p.scn, &p.redoBytes)
	if err != nil {
		return p, fmt.Errorf("reading the redo position: %w", err)
	}
	return p, nil
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
