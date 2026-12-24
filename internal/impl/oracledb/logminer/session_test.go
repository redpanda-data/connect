// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

func TestSessionManager(t *testing.T) {
	t.Run("Age", func(t *testing.T) {
		cfg := NewDefaultConfig()
		sm := NewSessionManager(cfg, service.NewLoggerFromSlog(slog.Default()))

		assert.Equal(t, time.Duration(0), sm.Age(), "age must be zero before any session has been opened")

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, _ := newFakeSQLConn(t, files)

		require.NoError(t, sm.AddLogFile(t.Context(), conn, files))
		assert.GreaterOrEqual(t, sm.Age(), time.Duration(0), "age must be non-negative once a session is active")

		firstAge := sm.Age()
		time.Sleep(5 * time.Millisecond)
		assert.Greater(t, sm.Age(), firstAge, "age must keep increasing while the session remains open")

		require.NoError(t, sm.EndSession(t.Context(), conn))
		assert.Equal(t, time.Duration(0), sm.Age(), "age must reset to zero once the session has ended")
	})

	t.Run("StartSessionBindsSCNsInsteadOfInliningThem", func(t *testing.T) {
		cfg := NewDefaultConfig()
		sm := NewSessionManager(cfg, service.NewLoggerFromSlog(slog.Default()))

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, fc := newFakeSQLConn(t, files)

		const startSCN, endSCN = uint64(123456), uint64(789012)
		require.NoError(t, sm.StartSession(t.Context(), conn, startSCN, endSCN, false))

		require.Len(t, fc.execs, 1, "StartSession must issue exactly one exec")
		query := fc.execs[0]

		assert.Contains(t, query, "STARTSCN => :1",
			"STARTSCN must be a bind parameter so the same prepared statement/cursor can be reused across cycles")
		assert.Contains(t, query, "ENDSCN => :2",
			"ENDSCN must be a bind parameter so the same prepared statement/cursor can be reused across cycles")
		assert.NotContains(t, query, fmt.Sprintf("%d", startSCN),
			"the literal startSCN value must not be inlined into the query text once bind parameters are used")
		assert.NotContains(t, query, fmt.Sprintf("%d", endSCN),
			"the literal endSCN value must not be inlined into the query text once bind parameters are used")
	})

	t.Run("PrepareLogsAndStartSessionRestartsOnMaxSessionAge", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.MaxSessionAge = 20 * time.Millisecond

		logger := service.NewLoggerFromSlog(slog.Default())
		lm := &LogMiner{
			cfg:          cfg,
			sessionMgr:   NewSessionManager(cfg, logger),
			logCollector: NewLogFileCollector(),
			redoVolume:   newRedoVolumeStrategy(cfg.RedoVolumeMin, cfg.RedoVolumeGrowthMax),
			log:          logger,
		}

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, fc := newFakeSQLConn(t, files)

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 100, 200, nil))
		require.True(t, lm.sessionMgr.IsActive())
		require.Equal(t, 1, fc.count("ADD_LOGFILE"), "first call has no prior session, so it must add log files")
		require.Equal(t, 0, fc.count("END_LOGMNR"), "first call has no prior session, so there is nothing to end")

		// Artificially age the session well past MaxSessionAge without changing the
		// underlying log files - the only thing that can trigger a restart here is age.
		lm.sessionMgr.sessionOpened = time.Now().Add(-time.Hour)

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 200, 300, nil))

		assert.Equal(t, 1, fc.count("END_LOGMNR"),
			"a stale session must be explicitly ended even though the log file set is unchanged")
		assert.Equal(t, 2, fc.count("ADD_LOGFILE"),
			"log files must be reloaded when the session is restarted due to age")
		assert.Equal(t, 2, fc.count("START_LOGMNR"),
			"a new mining session must be started after the restart")
		assert.Less(t, lm.sessionMgr.Age(), 5*time.Second,
			"AddLogFile must have refreshed sessionOpened, resetting the reported session age")

		// Each statement is prepared once (on first use) and reused on every
		// subsequent call, so the prepare counts stay flat even though the
		// exec counts above grew across the two prepareLogsAndStartSession
		// calls. ADD_LOGFILE only ever used the "NEW" OPTIONS variant here
		// (same log file set both times), so it is prepared exactly once too.
		assert.Equal(t, 1, fc.prepareCount("START_LOGMNR"), "START_LOGMNR must be prepared once and reused across cycles despite being executed twice")
		assert.Equal(t, 1, fc.prepareCount("END_LOGMNR"), "END_LOGMNR must be prepared once (on first EndSession call) and reused thereafter")
		assert.Equal(t, 1, fc.prepareCount("ADD_LOGFILE"), "ADD_LOGFILE must be prepared once per distinct OPTIONS variant; only NEW was used here")
		assert.Equal(t, 1, fc.prepareCount("V$ARCHIVED_LOG"), "Must prepare query once and reuse it across both calls")

		require.NoError(t, lm.Close())
		assert.Equal(t, 1, fc.closeCount("START_LOGMNR"), "the cached START_LOGMNR statement must be closed exactly once")
		assert.Equal(t, 1, fc.closeCount("END_LOGMNR"), "the cached END_LOGMNR statement must be closed exactly once")
		assert.Equal(t, 1, fc.closeCount("ADD_LOGFILE"), "the cached ADD_LOGFILE statement must be closed exactly once")
		assert.Equal(t, 1, fc.closeCount("V$ARCHIVED_LOG"), "the cached GetLogsBySCNRange statement must be closed exactly once")

		// A second Close() must be a genuine no-op - not just error-free, but
		// without attempting to close anything a second time.
		require.NoError(t, lm.Close())
		assert.Equal(t, 1, fc.closeCount("START_LOGMNR"),
			"a second Close() must not attempt to close the already-closed START_LOGMNR statement again")
		assert.Equal(t, 1, fc.closeCount("END_LOGMNR"),
			"a second Close() must not attempt to close the already-closed END_LOGMNR statement again")
		assert.Equal(t, 1, fc.closeCount("ADD_LOGFILE"),
			"a second Close() must not attempt to close the already-closed ADD_LOGFILE statement again")
		assert.Equal(t, 1, fc.closeCount("V$ARCHIVED_LOG"),
			"a second Close() must not attempt to close the already-closed GetLogsBySCNRange statement again")

		lm.sessionMgr.sessionOpened = time.Now().Add(-time.Hour)

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 300, 400, nil))
		assert.Equal(t, 2, fc.prepareCount("START_LOGMNR"),
			"START_LOGMNR must be re-prepared after Close() rather than reusing the closed statement")
		assert.Equal(t, 2, fc.prepareCount("END_LOGMNR"),
			"END_LOGMNR must be re-prepared after Close() rather than reusing the closed statement")
		assert.Equal(t, 2, fc.prepareCount("ADD_LOGFILE"),
			"ADD_LOGFILE must be re-prepared after Close() rather than reusing the closed statement")
		assert.Equal(t, 2, fc.prepareCount("V$ARCHIVED_LOG"),
			"GetLogsBySCNRange must be re-prepared after Close() rather than reusing the closed statement")
	})

	t.Run("MiningCycleEndsExpiredSessionWhenCaughtUp", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.MaxSessionAge = 20 * time.Millisecond

		logger := service.NewLoggerFromSlog(slog.Default())
		lm := &LogMiner{
			cfg:          cfg,
			sessionMgr:   NewSessionManager(cfg, logger),
			logCollector: NewLogFileCollector(),
			log:          logger,
		}

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, fc := newFakeSQLConn(t, files)

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 100, 200, nil))
		require.True(t, lm.sessionMgr.IsActive())

		// Database is caught up with what we've already mined, and the session
		// was opened well beyond MaxSessionAge - miningCycle must still end it
		// even though no productive mining work happens on this cycle.
		lm.currentSCN = 200
		fc.currentSCN = 200
		lm.sessionMgr.sessionOpened = time.Now().Add(-time.Hour)

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.True(t, caughtUp, "miningCycle must report caught up when currentSCN >= dbCurrentSCN")
		assert.Equal(t, 1, fc.count("END_LOGMNR"),
			"an idle session that has exceeded max_session_age must be ended even while caught up")
		assert.False(t, lm.sessionMgr.IsActive())
	})

	t.Run("MiningCycleCaughtUpDoesNotEndSessionWhenNotExpired", func(t *testing.T) {
		tests := []struct {
			name          string
			maxSessionAge time.Duration
			sessionAge    time.Duration
		}{
			{
				name:          "max_session_age disabled (default)",
				maxSessionAge: 0,
				sessionAge:    24 * time.Hour,
			},
			{
				name:          "max_session_age configured but not yet exceeded",
				maxSessionAge: time.Hour,
				sessionAge:    time.Millisecond,
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				cfg := NewDefaultConfig()
				cfg.MaxSessionAge = test.maxSessionAge

				logger := service.NewLoggerFromSlog(slog.Default())
				lm := &LogMiner{
					cfg:          cfg,
					sessionMgr:   NewSessionManager(cfg, logger),
					logCollector: NewLogFileCollector(),
					log:          logger,
				}

				files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
				conn, fc := newFakeSQLConn(t, files)

				require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 100, 200, nil))
				require.True(t, lm.sessionMgr.IsActive())

				lm.currentSCN = 200
				fc.currentSCN = 200
				lm.sessionMgr.sessionOpened = time.Now().Add(-test.sessionAge)

				caughtUp, err := lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp)
				assert.Equal(t, 0, fc.count("END_LOGMNR"),
					"session must remain open while caught up if it has not exceeded max_session_age")
				assert.True(t, lm.sessionMgr.IsActive())
			})
		}
	})

	t.Run("MiningCycleEndsExpiredSessionWhenDeferring", func(t *testing.T) {
		cfg := NewDefaultConfig()
		cfg.MaxSessionAge = 20 * time.Millisecond
		require.Greater(t, cfg.MinSCNWindowSize, 0, "test relies on a positive MinSCNWindowSize to trigger deferral")

		logger := service.NewLoggerFromSlog(slog.Default())
		lm := &LogMiner{
			cfg:          cfg,
			sessionMgr:   NewSessionManager(cfg, logger),
			logCollector: NewLogFileCollector(),
			log:          logger,
		}

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, fc := newFakeSQLConn(t, files)

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 100, 200, nil))
		require.True(t, lm.sessionMgr.IsActive())

		// Database has advanced past currentSCN, but by less than MinSCNWindowSize,
		// so miningCycle defers rather than mining - this must still end a stale session.
		lm.currentSCN = 200
		fc.currentSCN = 200 + uint64(cfg.MinSCNWindowSize) - 1
		lm.sessionMgr.sessionOpened = time.Now().Add(-time.Hour)

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.True(t, caughtUp, "miningCycle must report caught up (deferred) when the SCN gap is below MinSCNWindowSize")
		assert.Equal(t, 1, fc.count("END_LOGMNR"),
			"an idle session that has exceeded max_session_age must be ended even while deferring")
		assert.False(t, lm.sessionMgr.IsActive())
	})

	t.Run("PrepareLogsAndStartSessionDefaultMaxSessionAgeDoesNotRestart", func(t *testing.T) {
		cfg := NewDefaultConfig()
		require.Equal(t, time.Duration(0), cfg.MaxSessionAge, "default MaxSessionAge must remain disabled")

		logger := service.NewLoggerFromSlog(slog.Default())
		lm := &LogMiner{
			cfg:          cfg,
			sessionMgr:   NewSessionManager(cfg, logger),
			logCollector: NewLogFileCollector(),
			log:          logger,
		}

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, fc := newFakeSQLConn(t, files)

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 100, 200, nil))
		require.Equal(t, 1, fc.count("ADD_LOGFILE"))

		// Artificially age the session far beyond any sane max_session_age value,
		// with the log file set left unchanged. With MaxSessionAge disabled this
		// must have no effect on whether a restart occurs.
		lm.sessionMgr.sessionOpened = time.Now().Add(-24 * time.Hour)
		staleOpened := lm.sessionMgr.sessionOpened

		require.NoError(t, lm.prepareLogsAndStartSession(t.Context(), conn, 200, 300, nil))

		assert.Equal(t, 0, fc.count("END_LOGMNR"),
			"session must not be ended when MaxSessionAge is disabled (0)")
		assert.Equal(t, 1, fc.count("ADD_LOGFILE"),
			"log files must not be reloaded when neither the file set changed nor MaxSessionAge is exceeded")
		assert.Equal(t, staleOpened, lm.sessionMgr.sessionOpened,
			"sessionOpened must be untouched since AddLogFile was not re-invoked")
		assert.Equal(t, 2, fc.count("START_LOGMNR"),
			"StartSession is always invoked on every call regardless of a restart")
	})
}

func TestGetLogsBySCNRangeQueryShape(t *testing.T) {
	files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1000, Sequence: 1, Type: "ONLINE", Thread: 1}}
	conn, fc := newFakeSQLConn(t, files)

	collector := NewLogFileCollector()

	_, err := collector.GetLogsBySCNRange(t.Context(), conn, 100, 200)
	require.NoError(t, err)

	require.Len(t, fc.queries, 1, "GetLogsBySCNRange must issue exactly one query")
	require.Equal(t, 1, fc.queryCount("V$ARCHIVED_LOG"),
		"GetLogsBySCNRange must issue exactly one query referencing V$ARCHIVED_LOG")

	// A second call on the same collector/conn must reuse the statement
	// prepared on the first call rather than preparing a fresh one - this is
	// what keeps Oracle's server-side cursor alive across mining cycles.
	_, err = collector.GetLogsBySCNRange(t.Context(), conn, 200, 300)
	require.NoError(t, err)

	assert.Equal(t, 2, fc.queryCount("V$ARCHIVED_LOG"),
		"GetLogsBySCNRange executes the query on every call")
	assert.Equal(t, 1, fc.prepareCount("V$ARCHIVED_LOG"),
		"GetLogsBySCNRange must prepare the query once and reuse it despite being called twice")

	query := fc.queries[0]

	unionIdx := strings.Index(query, "UNION")
	require.Greater(t, unionIdx, 0, "query must contain a UNION separating the online and archived branches")

	onlineBranch := query[:unionIdx]
	archivedBranch := query[unionIdx:]

	assert.Contains(t, onlineBranch, "FROM V$LOGFILE F, V$LOG L")
	assert.NotContains(t, onlineBranch, "RESETLOGS",
		"the online-redo branch must not filter on RESETLOGS - V$LOG/V$LOGFILE only ever reflect the current incarnation")

	assert.Contains(t, archivedBranch, "FROM V$ARCHIVED_LOG A, V$DATABASE D",
		"the archived-log branch must join V$DATABASE to scope RESETLOGS_CHANGE#/RESETLOGS_TIME to the current incarnation")
	assert.Contains(t, archivedBranch, "A.RESETLOGS_CHANGE# = D.RESETLOGS_CHANGE#")
	assert.Contains(t, archivedBranch, "A.RESETLOGS_TIME = D.RESETLOGS_TIME")
}

func TestMiningCycleReusesPreparedStatementsAcrossCycles(t *testing.T) {
	logger := service.NewLoggerFromSlog(slog.Default())
	cfg := NewDefaultConfig()

	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), logger)

	files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1_000_000, Sequence: 1, Type: "ONLINE", Thread: 1}}
	conn, fc := newFakeSQLConn(t, files)

	const cycles = 3
	for i := range cycles {
		// Keep the database well ahead of currentSCN so every cycle actually
		// mines rather than idling/deferring.
		fc.currentSCN = lm.currentSCN + uint64(lm.windowSize) + uint64(cfg.MinSCNWindowSize) + 1

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.False(t, caughtUp, "cycle %d: database is always kept ahead of currentSCN, so it must mine rather than idle", i)
	}

	assert.Equal(t, cycles, fc.queryCount("V$LOGMNR_CONTENTS"),
		"the contents query must execute once per cycle")
	assert.Equal(t, 1, fc.prepareCount("V$LOGMNR_CONTENTS"),
		"the contents query must be prepared once (first cycle) and reused on every subsequent cycle")

	assert.Equal(t, cycles, fc.queryCount(currentSCNQuery),
		"the CURRENT_SCN check must execute once per cycle")
	assert.Equal(t, 1, fc.prepareCount(currentSCNQuery),
		"the CURRENT_SCN check must be prepared once (first cycle) and reused on every subsequent cycle")

	require.NoError(t, lm.Close())
	assert.Equal(t, 1, fc.closeCount("V$LOGMNR_CONTENTS"),
		"the cached V$LOGMNR_CONTENTS statement must be closed exactly once")
	assert.Equal(t, 1, fc.closeCount(currentSCNQuery),
		"the cached CURRENT_SCN statement must be closed exactly once")

	// A second Close() must be a genuine no-op - not just error-free, but
	// without attempting to close anything a second time.
	require.NoError(t, lm.Close())
	assert.Equal(t, 1, fc.closeCount("V$LOGMNR_CONTENTS"),
		"a second Close() must not attempt to close the already-closed V$LOGMNR_CONTENTS statement again")
	assert.Equal(t, 1, fc.closeCount(currentSCNQuery),
		"a second Close() must not attempt to close the already-closed CURRENT_SCN statement again")
}

// TestQueryPositionDBNow checks that the database time is converted with the
// database offset, like the timestamp of a redo row.
func TestQueryPositionDBNow(t *testing.T) {
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	conn, fc := newFakeSQLConn(t, nil)
	fc.dbOffsetSecs = 19800 // +05:30

	fc.dbNow = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	pos, err := lm.queryPosition(t.Context(), conn)
	require.NoError(t, err)
	redoTS := wallClockIn(fc.dbNow, lm.dbZone.zone)
	assert.True(t, pos.dbNow.Equal(redoTS), "dbNow = %s, want %s", pos.dbNow, redoTS)
	assert.True(t, pos.dbNow.Equal(time.Date(2026, 3, 1, 6, 30, 0, 0, time.UTC)))

	fc.dbNow = time.Time{}
	pos, err = lm.queryPosition(t.Context(), conn)
	require.NoError(t, err)
	assert.True(t, pos.dbNow.IsZero(), "NULL leaves it unknown")
}

func TestMiningCycleDBOffset(t *testing.T) {
	t.Run("idle cycle stores the offset", func(t *testing.T) {
		lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		conn, fc := newFakeSQLConn(t, nil)

		for _, offsetSecs := range []int64{19800, -18000} {
			// The database is at currentSCN, so the cycle returns early as caught up.
			fc.currentSCN = lm.currentSCN
			fc.dbOffsetSecs = offsetSecs

			caughtUp, err := lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)
			require.True(t, caughtUp)

			require.NotNil(t, lm.dbZone.zone)
			_, got := time.Now().In(lm.dbZone.zone).Zone()
			assert.Equal(t, int(offsetSecs), got)
		}
		assert.Zero(t, fc.queryCount("V$LOGMNR_CONTENTS"), "an idle cycle must not query LogMiner contents")
	})

	t.Run("mined rows use each cycle's offset", func(t *testing.T) {
		cfg := NewDefaultConfig()
		pub := &publisherStub{}
		lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, pub, cfg, nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))

		files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1_000_000, Sequence: 1, Type: "ONLINE", Thread: 1}}
		conn, fc := newFakeSQLConn(t, files)

		// LogMiner returns the host wall-clock time, which the driver labels UTC.
		wallClock := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
		cycles := []struct {
			offsetSecs int64
			want       time.Time
		}{
			{offsetSecs: 19800, want: time.Date(2026, 3, 1, 6, 30, 0, 0, time.UTC)},  // +05:30
			{offsetSecs: -18000, want: time.Date(2026, 3, 1, 17, 0, 0, 0, time.UTC)}, // -05:00
		}
		for i, c := range cycles {
			startSCN := lm.currentSCN
			fc.currentSCN = startSCN + uint64(lm.windowSize) + uint64(cfg.MinSCNWindowSize) + 1
			fc.dbOffsetSecs = c.offsetSecs
			xid := []byte(fmt.Sprintf("xid%05d", i))
			// Operation codes 1 and 7 are LogMiner's INSERT and COMMIT.
			fc.contentRows = func() driver.Rows {
				return &staticContentRows{rows: [][]driver.Value{
					{int64(startSCN + 1), `insert into "S"."T"("ID") values ('1');`, int64(1), "T", "S", wallClock, xid, nil, int64(0), "u", nil, nil},
					{int64(startSCN + 2), nil, int64(7), nil, nil, wallClock, xid, int64(startSCN + 2), int64(0), "u", nil, nil},
				}}
			}

			_, err := lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)

			require.Len(t, pub.messages, i+1, "cycle %d", i)
			msg := pub.messages[i]
			assert.True(t, c.want.Equal(msg.Timestamp), "cycle %d: Timestamp = %s, want %s", i, msg.Timestamp.UTC(), c.want)
			assert.True(t, c.want.Equal(msg.CommitTimestamp), "cycle %d: CommitTimestamp = %s, want %s", i, msg.CommitTimestamp.UTC(), c.want)
		}
	})
}

// staticContentRows implements driver.Rows over fixed V$LOGMNR_CONTENTS rows.
type staticContentRows struct {
	fakeContentRows
	rows [][]driver.Value
}

func (r *staticContentRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func TestReadChangesReturnsOnCancelDuringBackoff(t *testing.T) {
	logger := service.NewLoggerFromSlog(slog.Default())
	cfg := NewDefaultConfig()
	cfg.MiningBackoffInterval = time.Minute

	db, fc := newFakeSQLDB(t, nil)
	// The database SCN is equal to the start SCN, so each mining cycle is caught up and the loop backs off.
	fc.currentSCN = 100
	lm := NewMiner(db, nil, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), logger)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- lm.ReadChanges(ctx, 100) }()

	require.Eventually(t, func() bool {
		return fc.queryCount(currentSCNQuery) >= 1
	}, 5*time.Second, 10*time.Millisecond, "the first mining cycle did not run")

	cancel()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("ReadChanges did not return after the context was cancelled during the backoff")
	}
}

// --- fake database/sql driver used to exercise SessionManager/LogMiner
// session logic without a real Oracle connection. Only the subset of
// database/sql/driver behaviour exercised by prepareLogsAndStartSession
// (querying V$LOGMNR-style log file listings and executing DBMS_LOGMNR
// PL/SQL blocks) is implemented. ---

var fakeDriverSeq atomic.Int64

func newFakeSQLDB(t *testing.T, files []*LogFile) (*sql.DB, *fakeConn) {
	t.Helper()

	fc := &fakeConn{logFiles: files}
	name := fmt.Sprintf("fakeoracle_%d", fakeDriverSeq.Add(1))
	sql.Register(name, &fakeDriver{conn: fc})

	db, err := sql.Open(name, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	return db, fc
}

// defaultMaxRedoBytes is the online redo log size fakeConn answers when
// maxRedoBytes is unset.
const defaultMaxRedoBytes = 100

type fakeConn struct {
	mu         sync.Mutex
	logFiles   []*LogFile
	execs      []string
	queries    []string
	prepares   []string
	closes     []string
	currentSCN uint64
	// dbOffsetSecs is the database UTC offset returned alongside CURRENT_SCN.
	dbOffsetSecs int64
	// dbNow is the database time (SYSDATE) answered with CURRENT_SCN, as the
	// driver returns a DATE: the wall clock labelled UTC. Zero answers NULL.
	dbNow time.Time
	// contentRows, when set, serves V$LOGMNR_CONTENTS queries instead of an empty result.
	contentRows func() driver.Rows
	// contentCalls records every V$LOGMNR_CONTENTS query with its bound args.
	contentCalls []contentCall
	// writtenRedoSCN is the MIN(LAST_REDO_CHANGE#) answered with the current
	// SCN; 0 means the answered SCN+1, so the written-redo cap does not apply.
	// writtenRedoNull answers NULL instead.
	writtenRedoSCN  uint64
	writtenRedoNull bool
	// scnSeq, when non-empty, supplies successive CURRENT_SCN results; the
	// last value repeats once it is exhausted. currentSCN is used otherwise.
	scnSeq []uint64
	// scnReads counts CURRENT_SCN queries answered.
	scnReads int
	// execCalls records every executed statement with its bound args.
	execCalls []contentCall
	// logRangeCalls records the bound args of every log file range query.
	logRangeCalls [][]any
	// logFilesFn, when set, supplies the log files of each range query given
	// the number of CURRENT_SCN reads answered so far, instead of logFiles.
	logFilesFn func(scnReads int) []*LogFile
	// filterLogRange makes range queries return only the files overlapping the
	// bound range, as the real query does.
	filterLogRange bool
	// maxRedoBytes answers SELECT MAX(BYTES) FROM V$LOG (0 means
	// defaultMaxRedoBytes), and openThreads answers the open redo thread query
	// (nil means thread 1) for the redo_volume window strategy.
	maxRedoBytes uint64
	openThreads  []int
	// execErr, when set, is asked about every executed statement and fails it
	// with the error it returns.
	execErr func(query string) error
	// lockRows, when set, answers every query, for tests of the lock check.
	lockRows func(query string) (driver.Rows, error)
}

type contentCall struct {
	query string
	args  []any
}

func (c *fakeConn) scn() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentSCN
}

func newFakeSQLConn(t *testing.T, files []*LogFile) (*sql.Conn, *fakeConn) {
	t.Helper()

	db, fc := newFakeSQLDB(t, files)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn, fc
}

type fakeDriver struct {
	conn *fakeConn
}

func (d *fakeDriver) Open(string) (driver.Conn, error) {
	return d.conn, nil
}

func (c *fakeConn) count(substr string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.execs {
		if strings.Contains(e, substr) {
			n++
		}
	}
	return n
}

func (c *fakeConn) queryCount(substr string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, q := range c.queries {
		if strings.Contains(q, substr) {
			n++
		}
	}
	return n
}

func (c *fakeConn) prepareCount(substr string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, p := range c.prepares {
		if strings.Contains(p, substr) {
			n++
		}
	}
	return n
}

func (c *fakeConn) closeCount(substr string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, cl := range c.closes {
		if strings.Contains(cl, substr) {
			n++
		}
	}
	return n
}

func (c *fakeConn) lastContentArgs(t *testing.T) []any {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.contentCalls)
	return c.contentCalls[len(c.contentCalls)-1].args
}

func (c *fakeConn) contentCallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.contentCalls)
}

func (c *fakeConn) Prepare(query string) (driver.Stmt, error) {
	c.mu.Lock()
	c.prepares = append(c.prepares, query)
	c.mu.Unlock()
	return &fakeStmt{query: query, conn: c}, nil
}

func (c *fakeConn) recordClose(query string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closes = append(c.closes, query)
}

func (*fakeConn) Close() error { return nil }

func (*fakeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("fakeConn: transactions not supported")
}

func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries = append(c.queries, query)
	if c.lockRows != nil {
		return c.lockRows(query)
	}
	if strings.Contains(query, "V$LOGMNR_CONTENTS") {
		call := contentCall{query: query}
		for _, a := range args {
			call.args = append(call.args, a.Value)
		}
		c.contentCalls = append(c.contentCalls, call)
	}
	switch {
	case strings.Contains(query, "CURRENT_SCN"):
		scn := c.currentSCN
		if len(c.scnSeq) > 0 {
			scn = c.scnSeq[min(c.scnReads, len(c.scnSeq)-1)]
		}
		c.scnReads++
		row := &fakeSCNRow{scn: scn}
		if strings.Contains(query, "TIMEZONE_HOUR") {
			row.offsetSecs = &c.dbOffsetSecs
		}
		if strings.Contains(query, "LAST_REDO_CHANGE#") {
			// By default all redo up to the current SCN is written, so the cap
			// does not apply. Tests script writtenRedoSCN (or its NULL).
			written := c.writtenRedoSCN
			if written == 0 {
				written = scn + 1
			}
			row.written = &written
			row.writtenNull = c.writtenRedoNull
			row.dbNow = c.dbNow
		}
		return row, nil
	case strings.Contains(query, "V$LOGMNR_CONTENTS"):
		// By default no redo events are returned - most tests only care about
		// how many times the query gets prepared/executed, not about the events
		// it would produce against a real LogMiner session. Tests that need
		// rows set contentRows.
		if c.contentRows != nil {
			return c.contentRows(), nil
		}
		return &fakeContentRows{}, nil
	case strings.Contains(query, "MAX(BYTES) FROM V$LOG"):
		// redo_volume strategy: the largest online redo log size.
		maxBytes := int64(defaultMaxRedoBytes)
		if c.maxRedoBytes != 0 {
			maxBytes = int64(c.maxRedoBytes)
		}
		return &fakeIntRows{col: "MAX(BYTES)", vals: []int64{maxBytes}}, nil
	case strings.Contains(query, "THREAD# FROM V$THREAD"):
		// redo_volume strategy: the open redo threads.
		threads := c.openThreads
		if len(threads) == 0 {
			threads = []int{1}
		}
		vals := make([]int64, len(threads))
		for i, th := range threads {
			vals[i] = int64(th)
		}
		return &fakeIntRows{col: "THREAD#", vals: vals}, nil
	default:
		files := c.logFiles
		if c.logFilesFn != nil {
			files = c.logFilesFn(c.scnReads)
		}
		if strings.Contains(query, "V$LOGFILE") {
			var call []any
			for _, a := range args {
				call = append(call, a.Value)
			}
			c.logRangeCalls = append(c.logRangeCalls, call)
			if c.filterLogRange && len(call) == 2 {
				lo, hi := uint64(call[0].(int64)), uint64(call[1].(int64))
				var in []*LogFile
				for _, f := range files {
					if (f.Status == logStatusCurrent || f.NextSCN >= lo) && f.FirstSCN <= hi {
						in = append(in, f)
					}
				}
				files = in
			}
		}
		return &fakeRows{files: files}, nil
	}
}

func (c *fakeConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.execs = append(c.execs, query)
	if c.execErr != nil {
		if err := c.execErr(query); err != nil {
			return nil, err
		}
	}
	call := contentCall{query: query}
	for _, a := range args {
		call.args = append(call.args, a.Value)
	}
	c.execCalls = append(c.execCalls, call)
	return driver.ResultNoRows, nil
}

type fakeStmt struct {
	query string
	conn  *fakeConn
}

func (*fakeStmt) NumInput() int { return -1 }

func (s *fakeStmt) Close() error {
	s.conn.recordClose(s.query)
	return nil
}

func (*fakeStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("fakeStmt: Exec not supported, expected ExecContext usage")
}

func (*fakeStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("fakeStmt: Query not supported, expected QueryContext usage")
}

func (s *fakeStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *fakeStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type fakeContentRows struct{}

func (*fakeContentRows) Columns() []string {
	return []string{"SCN", "SQL_REDO", "OPERATION_CODE", "TABLE_NAME", "SEG_OWNER", "TIMESTAMP", "XID", "COMMIT_SCN", "CSF", "USERNAME", "RS_ID", "SSN"}
}

func (*fakeContentRows) Close() error { return nil }

func (*fakeContentRows) Next([]driver.Value) error { return io.EOF }

// fakeRows implements driver.Rows over the LogFileCollector.GetLogsBySCNRange
// column set: FILE_NAME, FIRST_CHANGE, NEXT_CHANGE, SEQ, TYPE, THREAD, STATUS, BYTES.
type fakeRows struct {
	files []*LogFile
	idx   int
}

func (*fakeRows) Columns() []string {
	return []string{"FILE_NAME", "FIRST_CHANGE", "NEXT_CHANGE", "SEQ", "TYPE", "THREAD", "STATUS", "BYTES"}
}

func (*fakeRows) Close() error { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.files) {
		return io.EOF
	}
	f := r.files[r.idx]
	dest[0] = f.FileName
	dest[1] = int64(f.FirstSCN)
	dest[2] = int64(f.NextSCN)
	dest[3] = f.Sequence
	dest[4] = f.Type
	dest[5] = int64(f.Thread)
	dest[6] = f.Status
	dest[7] = int64(f.SizeBytes)
	r.idx++
	return nil
}

// fakeIntRows implements driver.Rows over a single integer column.
type fakeIntRows struct {
	col  string
	vals []int64
	idx  int
}

func (r *fakeIntRows) Columns() []string { return []string{r.col} }

func (*fakeIntRows) Close() error { return nil }

func (r *fakeIntRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.vals) {
		return io.EOF
	}
	dest[0] = r.vals[r.idx]
	r.idx++
	return nil
}

// fakeSCNRow implements driver.Rows over a single CURRENT_SCN value and, when
// offsetSecs is set, the UTC offset column of miningCycle's currentSCNQuery.
type fakeSCNRow struct {
	scn        uint64
	offsetSecs *int64
	written    *uint64
	// writtenNull answers the written column with NULL.
	writtenNull bool
	dbNow       time.Time
	done        bool
}

func (r *fakeSCNRow) Columns() []string {
	if r.written != nil {
		return []string{"CURRENT_SCN", "OFFSET", "WRITTEN", "DB_NOW"}
	}
	if r.offsetSecs != nil {
		return []string{"CURRENT_SCN", "OFFSET"}
	}
	return []string{"CURRENT_SCN"}
}

func (*fakeSCNRow) Close() error { return nil }

func (r *fakeSCNRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	dest[0] = int64(r.scn)
	if r.offsetSecs != nil {
		dest[1] = *r.offsetSecs
	}
	if r.written != nil {
		dest[2] = int64(*r.written)
		if r.writtenNull {
			dest[2] = nil
		}
		dest[3] = nil
		if !r.dbNow.IsZero() {
			dest[3] = r.dbNow
		}
	}
	r.done = true
	return nil
}
