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
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "github.com/sijms/go-ora/v2"
)

func main() {
	name := flag.String("scenario", "", "stream-steady, stream-held-commit or stream-held-rollback")
	hold := flag.Duration("hold", 0, "length of the scenario, and of the held transaction")
	redoMBps := flag.Float64("redo", 0, "target MB/s of redo from a table that is not captured")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *name, *hold, *redoMBps); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, name string, hold time.Duration, redoMBps float64) error {
	scenario, ok := scenarios[name]
	if !ok {
		return fmt.Errorf("unknown scenario %q", name)
	}
	outDir := os.Getenv("BENCH_OUT_DIR")
	metricsPath := filepath.Join(outDir, "metrics.json")
	// The bench helper warns about an empty file. Without it, a run that is
	// stopped at its maximum duration looks complete.
	if err := os.WriteFile(metricsPath, nil, 0o644); err != nil {
		return err
	}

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
	conn, err := startConnect(ctx, outDir, led)
	if err != nil {
		return err
	}
	defer conn.kill()

	l := &load{db: pdb, root: root, led: led, redoMBps: redoMBps}
	before, after, err := l.run(ctx, scenario, hold)
	if err != nil {
		return err
	}
	if err := l.drain(ctx); err != nil {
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
	return os.WriteFile(metricsPath, raw, 0o644)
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
