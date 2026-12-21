// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"database/sql"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

const scnLagGauge = "oracledb_cdc_scn_lag"

func TestSCNLag(t *testing.T) {
	tests := []struct {
		name    string
		readSCN uint64
		dbSCN   uint64
		want    int64
	}{
		{name: "reader behind", readSCN: 1000, dbSCN: 1500, want: 500},
		{name: "reader at the database SCN", readSCN: 1000, dbSCN: 1000, want: 0},
		{name: "reader ahead is not negative", readSCN: 1500, dbSCN: 1000, want: 0},
		{name: "reader one behind", readSCN: 999, dbSCN: 1000, want: 1},
		{name: "database SCN of zero", readSCN: 1000, dbSCN: 0, want: 0},
		{name: "large values", readSCN: 9_000_000_000_000_000, dbSCN: 9_000_000_000_123_456, want: 123_456},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, scnLag(test.readSCN, test.dbSCN))
		})
	}
}

func TestSCNLagParts(t *testing.T) {
	tests := []struct {
		name          string
		readSCN       uint64
		tipSCN        uint64
		dbSCN         uint64
		wantWritten   int64
		wantUnwritten int64
	}{
		{name: "no cap", readSCN: 1000, tipSCN: 1500, dbSCN: 1500, wantWritten: 500, wantUnwritten: 0},
		{name: "capped tip", readSCN: 1000, tipSCN: 1400, dbSCN: 1500, wantWritten: 400, wantUnwritten: 100},
		{name: "reader at the tip", readSCN: 1400, tipSCN: 1400, dbSCN: 1500, wantWritten: 0, wantUnwritten: 100},
		{name: "fully caught up", readSCN: 1500, tipSCN: 1500, dbSCN: 1500, wantWritten: 0, wantUnwritten: 0},
		{name: "tip of zero", readSCN: 1000, tipSCN: 0, dbSCN: 1500, wantWritten: 0, wantUnwritten: 1500},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			written, unwritten := scnLagParts(test.readSCN, test.tipSCN, test.dbSCN)
			assert.Equal(t, test.wantWritten, written)
			assert.Equal(t, test.wantUnwritten, unwritten)
			if test.tipSCN >= test.readSCN && test.dbSCN >= test.tipSCN {
				assert.Equal(t, int64(test.dbSCN-test.readSCN), written+unwritten, "the parts sum to the total lag")
			}
		})
	}
}

// newLagMiner builds a miner over the fake database whose metrics are
// readable through the returned recorder.
func newLagMiner(t *testing.T, cfg *Config) (*LogMiner, *sql.Conn, *fakeConn, *servicetest.MetricsRecorder) {
	t.Helper()
	res, rec := servicetest.NewMetricsResources(t, service.NewEnvironment(), nil)
	files := []*LogFile{{FileName: "a.log", FirstSCN: 1, NextSCN: 1 << 40, Sequence: 1, Type: "ONLINE", Thread: 1, Status: logStatusCurrent, SizeBytes: 100}}
	conn, fc := newFakeSQLConn(t, files)
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, cfg, nil, res.Metrics(), service.NewLoggerFromSlog(slog.Default()))
	return lm, conn, fc, rec
}

// requireSCNLag asserts both series of the lag gauge.
func requireSCNLag(t *testing.T, rec *servicetest.MetricsRecorder, wantWritten, wantUnwritten int64) {
	t.Helper()
	written, ok := rec.Gauge(scnLagGauge, scnLagRedoWritten)
	require.True(t, ok, "the %s gauge was never set for redo=%s", scnLagGauge, scnLagRedoWritten)
	assert.Equal(t, wantWritten, written, "redo=%s", scnLagRedoWritten)
	unwritten, ok := rec.Gauge(scnLagGauge, scnLagRedoUnwritten)
	require.True(t, ok, "the %s gauge was never set for redo=%s", scnLagGauge, scnLagRedoUnwritten)
	assert.Equal(t, wantUnwritten, unwritten, "redo=%s", scnLagRedoUnwritten)
}

func TestSCNLagGaugeMiningCycle(t *testing.T) {
	const start = uint64(100_000)

	t.Run("a cycle that reaches CURRENT_SCN leaves the lag at zero", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.WindowStrategy = WindowStrategySCNWindow
		cfg.MinSCNWindowSize = 1
		lm, conn, fc, rec := newLagMiner(t, cfg)
		lm.currentSCN = start
		fc.currentSCN = start + 500

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.True(t, caughtUp)
		require.Equal(t, start+500, lm.currentSCN)
		requireSCNLag(t, rec, 0, 0)
	})

	t.Run("a capped window reports what is left to read", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.WindowStrategy = WindowStrategySCNWindow
		cfg.MinSCNWindowSize = 1
		lm, conn, fc, rec := newLagMiner(t, cfg)
		lm.currentSCN = start
		lm.windowSize = 500
		fc.currentSCN = start + 5000

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.False(t, caughtUp)
		require.Equal(t, start+500, lm.currentSCN)
		requireSCNLag(t, rec, 4500, 0)

		// The next window moves the position on and the lag falls with it.
		lm.windowSize = 1000
		_, err = lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.Equal(t, start+1500, lm.currentSCN)
		requireSCNLag(t, rec, 3500, 0)
	})

	t.Run("a deferred cycle reports the small gap", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.WindowStrategy = WindowStrategySCNWindow
		require.Greater(t, cfg.MinSCNWindowSize, 1)
		lm, conn, fc, rec := newLagMiner(t, cfg)
		lm.currentSCN = start
		gap := uint64(cfg.MinSCNWindowSize) - 1
		fc.currentSCN = start + gap

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.True(t, caughtUp)
		require.Equal(t, start, lm.currentSCN, "the cycle was deferred")
		require.Zero(t, fc.contentCallCount())
		requireSCNLag(t, rec, int64(gap), 0)
	})

	t.Run("a nil gauge does not panic", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.WindowStrategy = WindowStrategySCNWindow
		cfg.MinSCNWindowSize = 1
		lm, conn, fc, rec := newLagMiner(t, cfg)
		lm.scnLagMetric = nil
		lm.currentSCN = start
		fc.currentSCN = start + 5000

		require.NotPanics(t, func() {
			_, err := lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)
		})
		for _, redo := range []string{scnLagRedoWritten, scnLagRedoUnwritten} {
			_, ok := rec.Gauge(scnLagGauge, redo)
			assert.False(t, ok, "redo=%s", redo)
		}
		require.NotPanics(t, func() { lm.updateSCNLagMetric() })
	})

	t.Run("a tip capped by unwritten redo still reports lag against CURRENT_SCN", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.WindowStrategy = WindowStrategySCNWindow
		cfg.MinSCNWindowSize = 1
		lm, conn, fc, rec := newLagMiner(t, cfg)
		lm.currentSCN = start
		const current, written = start + 500, start + 400
		fc.currentSCN, fc.writtenRedoSCN = current, written

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.True(t, caughtUp, "caught up means the capped tip was reached")
		require.Equal(t, written-1, lm.currentSCN)
		requireSCNLag(t, rec, 0, int64(current-(written-1)))

		// The log writer catches up and the lag clears.
		fc.writtenRedoSCN = current + 1
		lm.windowSize = cfg.SCNWindowSize // the adaptive window shrank after the first cycle
		_, err = lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.Equal(t, current, lm.currentSCN)
		requireSCNLag(t, rec, 0, 0)
	})

	t.Run("a reader behind and a capped tip in one cycle reports both parts", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.WindowStrategy = WindowStrategySCNWindow
		cfg.MinSCNWindowSize = 1
		lm, conn, fc, rec := newLagMiner(t, cfg)
		lm.currentSCN = start
		lm.windowSize = 500
		const current, written = start + 5000, start + 3000
		fc.currentSCN, fc.writtenRedoSCN = current, written

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		require.False(t, caughtUp)
		require.Equal(t, start+500, lm.currentSCN, "the window cap is below the capped tip")
		const tip = written - 1
		wantWritten, wantUnwritten := int64(tip-lm.currentSCN), int64(current-tip)
		require.NotZero(t, wantWritten)
		require.NotZero(t, wantUnwritten)
		requireSCNLag(t, rec, wantWritten, wantUnwritten)
		assert.Equal(t, int64(current-lm.currentSCN), wantWritten+wantUnwritten)
	})
}
