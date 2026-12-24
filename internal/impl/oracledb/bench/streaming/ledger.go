// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// padBytes is the size of the PAD column of a row.
const padBytes = 200

// group says which latency a row belongs to.
type group int

const (
	single group = iota // one of the single-row commits
	held                // a row of the held transaction
)

// row is what is known of one captured row.
type row struct {
	group group
	// committed is when COMMIT returned. It is zero for a row that was not
	// committed.
	committed time.Time
	// arrived is when the first delivery came.
	arrived    time.Time
	deliveries int
	// wrong is set when a delivery is not an insert with the content that was
	// written.
	wrong bool
}

// ledger matches the rows that were committed with the ones that arrived.
type ledger struct {
	lastID atomic.Int64

	mu         sync.Mutex
	rows       map[int64]*row
	unreadable int
}

func newLedger() *ledger {
	return &ledger{rows: map[int64]*row{}}
}

func (l *ledger) newID() int64 { return l.lastID.Add(1) }

// padFor returns the PAD of a row. It is derived from the ID, so a delivery
// with wrong content is found.
func padFor(id int64) string {
	s := strconv.FormatInt(id, 10)
	return s + strings.Repeat("x", padBytes-len(s))
}

// row returns the record of a row, which a commit or a delivery can create: a
// row can arrive before its COMMIT returns. The caller holds mu.
func (l *ledger) row(id int64) *row {
	r, ok := l.rows[id]
	if !ok {
		r = &row{}
		l.rows[id] = r
	}
	return r
}

// commit records the rows of a transaction whose COMMIT has just returned.
func (l *ledger) commit(g group, ids ...int64) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		r := l.row(id)
		r.group, r.committed = g, now
	}
}

// deliver records one line of the output, see benchmark_config_streaming.yaml.
func (l *ledger) deliver(at time.Time, line []byte) {
	var m struct {
		ID  string `json:"id"`
		Pad string `json:"pad"`
		Op  string `json:"op"`
	}
	err := json.Unmarshal(line, &m)
	var id int64
	if err == nil {
		id, err = strconv.ParseInt(m.ID, 10, 64)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.unreadable++
		return
	}
	r := l.row(id)
	if r.deliveries == 0 {
		r.arrived = at
	}
	r.deliveries++
	r.wrong = r.wrong || m.Op != "insert" || m.Pad != padFor(id)
}

// pending returns how many committed rows have not arrived.
func (l *ledger) pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.rows {
		if !r.committed.IsZero() && r.deliveries == 0 {
			n++
		}
	}
	return n
}

// metrics is what a run measured. It is the metrics field of result.json.
type metrics struct {
	Performance performance `json:"performance"`
	Correctness correctness `json:"correctness"`
}

type performance struct {
	// Latency is the time from COMMIT to the arrival of a row, for the
	// single-row commits of the measured period.
	Latency latency `json:"latency_seconds"`
	// HeldLatency is the same for the rows of the held transaction.
	HeldLatency latency `json:"held_latency_seconds,omitzero"`
	// Series is the p99 of Latency for each 5 seconds of the run.
	Series []float64   `json:"latency_p99_per_5s"`
	Load   loadStats   `json:"load"`
	Mining miningStats `json:"mining"`
}

type latency struct {
	Rows int     `json:"rows"`
	P50  float64 `json:"p50"`
	P99  float64 `json:"p99"`
	Max  float64 `json:"max"`
}

// loadStats is what the load reached. Two runs compare only if these agree.
type loadStats struct {
	RowsPerSec   float64 `json:"rows_per_sec"`
	RedoMBPerSec float64 `json:"redo_mb_per_sec"`
}

// correctness counts rows of the whole run, warm-up included.
type correctness struct {
	Committed int `json:"committed"`
	Delivered int `json:"delivered"`
	// Lost rows were committed and never arrived.
	Lost int `json:"lost"`
	// Wrong rows arrived with other content than was written, or not as an
	// insert.
	Wrong int `json:"wrong"`
	// NotCommitted rows arrived but their transaction was rolled back.
	NotCommitted int `json:"not_committed"`
	// Duplicates are the extra deliveries of rows that arrived more than once.
	Duplicates int `json:"duplicates"`
	// Unreadable messages do not have a row ID.
	Unreadable int `json:"unreadable"`
}

// report compares commits and deliveries. The latency covers the rows that
// were committed between from and to.
func (l *ledger) report(from, to time.Time) metrics {
	const seriesStep = 5 * time.Second
	l.mu.Lock()
	defer l.mu.Unlock()
	var (
		perf   performance
		corr   = correctness{Unreadable: l.unreadable}
		times  = map[group][]float64{}
		series = map[int][]float64{}
		// written is the single rows of the period, lost ones too.
		written int
	)
	for _, r := range l.rows {
		corr.Duplicates += max(r.deliveries-1, 0)
		if r.wrong {
			corr.Wrong++
		}
		if r.committed.IsZero() {
			corr.NotCommitted++
			continue
		}
		corr.Committed++
		measured := !r.committed.Before(from) && !r.committed.After(to)
		if measured && r.group == single {
			written++
		}
		if r.deliveries == 0 {
			corr.Lost++
			continue
		}
		corr.Delivered++
		if !measured {
			continue
		}
		seconds := r.arrived.Sub(r.committed).Seconds()
		times[r.group] = append(times[r.group], seconds)
		if r.group == single {
			i := int(r.committed.Sub(from) / seriesStep)
			series[i] = append(series[i], seconds)
		}
	}

	perf.Latency = latencyOf(times[single])
	perf.HeldLatency = latencyOf(times[held])
	for i := range int(to.Sub(from)/seriesStep) + 1 {
		perf.Series = append(perf.Series, latencyOf(series[i]).P99)
	}
	perf.Load.RowsPerSec = float64(written) / to.Sub(from).Seconds()
	return metrics{Performance: perf, Correctness: corr}
}

func latencyOf(seconds []float64) latency {
	if len(seconds) == 0 {
		return latency{}
	}
	slices.Sort(seconds)
	at := func(p float64) float64 { return seconds[min(int(p*float64(len(seconds))), len(seconds)-1)] }
	return latency{Rows: len(seconds), P50: at(0.5), P99: at(0.99), Max: seconds[len(seconds)-1]}
}
