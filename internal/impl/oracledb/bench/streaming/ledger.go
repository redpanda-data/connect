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
	"time"
)

const (
	groupSingle = "single"
	groupHeld   = "held"
	// padBytes is the size of the PAD column of a row.
	padBytes = 200
)

// row is one captured row. Its PAD is derived from its ID, so a delivery with
// wrong content is found.
type row struct {
	id    int64
	pad   string
	group string
}

type commit struct {
	row
	at time.Time // when COMMIT returned
}

type delivery struct {
	at time.Time
	ok bool // an insert with the content that was written
}

// ledger matches the rows that were committed with the ones that arrived.
type ledger struct {
	mu         sync.Mutex
	lastID     int64
	commits    map[int64]commit
	deliveries map[int64][]delivery
	// undelivered is how many commits have no delivery yet.
	undelivered int
	unreadable  int
}

func newLedger() *ledger {
	return &ledger{commits: map[int64]commit{}, deliveries: map[int64][]delivery{}}
}

func padFor(id int64) string {
	s := strconv.FormatInt(id, 10)
	return s + strings.Repeat("x", padBytes-len(s))
}

func (l *ledger) newRow(group string) row {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lastID++
	return row{id: l.lastID, pad: padFor(l.lastID), group: group}
}

// commit records rows of one transaction whose COMMIT has just returned.
func (l *ledger) commit(rows ...row) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range rows {
		l.commits[r.id] = commit{row: r, at: now}
		if len(l.deliveries[r.id]) == 0 {
			l.undelivered++
		}
	}
}

// deliver records one line of the output, see benchmark_config.yaml.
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
	if _, ok := l.commits[id]; ok && len(l.deliveries[id]) == 0 {
		l.undelivered--
	}
	l.deliveries[id] = append(l.deliveries[id], delivery{at: at, ok: m.Op == "insert" && m.Pad == padFor(id)})
}

// pending returns how many committed rows have not arrived.
func (l *ledger) pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.undelivered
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
	HeldLatency *latency `json:"held_latency_seconds,omitempty"`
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
		perf         performance
		single, held []float64
		series       = map[int][]float64{}
	)
	corr := correctness{Committed: len(l.commits), Unreadable: l.unreadable}
	for id, c := range l.commits {
		d := l.deliveries[id]
		if len(d) == 0 {
			corr.Lost++
			continue
		}
		corr.Delivered++
		if c.at.Before(from) || c.at.After(to) {
			continue
		}
		seconds := d[0].at.Sub(c.at).Seconds()
		if c.group == groupHeld {
			held = append(held, seconds)
			continue
		}
		single = append(single, seconds)
		i := int(c.at.Sub(from) / seriesStep)
		series[i] = append(series[i], seconds)
	}
	for id, d := range l.deliveries {
		corr.Duplicates += len(d) - 1
		if _, ok := l.commits[id]; !ok {
			corr.NotCommitted++
		}
		if slices.ContainsFunc(d, func(d delivery) bool { return !d.ok }) {
			corr.Wrong++
		}
	}

	perf.Latency = latencyOf(single)
	if len(held) > 0 {
		h := latencyOf(held)
		perf.HeldLatency = &h
	}
	for i := range int(to.Sub(from)/seriesStep) + 1 {
		perf.Series = append(perf.Series, latencyOf(series[i]).P99)
	}
	perf.Load.RowsPerSec = float64(len(single)) / to.Sub(from).Seconds()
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
