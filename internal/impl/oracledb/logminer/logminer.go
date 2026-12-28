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
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	goora "github.com/sijms/go-ora/v2/network"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

var (
	// captures the time between DB commit and publish
	publishLatencyMetric = "oracledb_cdc_publish_lag_ns"
	// captures the time from query execution to zero or more rows being returned by LogMiner
	timeToFirstRowMetric = "oracledb_cdc_logminer_time_to_first_row_ns"
	// https://docs.oracle.com/en/error-help/db/ora-01291/
	errCodeMissingLogFile = 1291
	// https://docs.oracle.com/en/error-help/db/ora-01368/
	errCodeRedoLogHeaderMismatch = 1368
)

const (
	// currentSCNQuery returns the current SCN, the database's UTC offset in
	// seconds, the lowest LAST_REDO_CHANGE# across open redo threads: the
	// newest SCN every log writer has recorded in the online redo log, and the
	// database's current time. Private threads are included: an instance writes
	// its normal redo to one, and that redo is mined too. The third column is
	// NULL when no thread is open. SYSDATE is a DATE in the database's local
	// time, like V$LOGMNR_CONTENTS.TIMESTAMP, so both take the same conversion
	// (see wallClockIn).
	currentSCNQuery = `SELECT CURRENT_SCN, EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP) * 3600 + EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) * 60, (SELECT MIN(LAST_REDO_CHANGE#) FROM V$THREAD WHERE STATUS = 'OPEN'), SYSDATE FROM V$DATABASE`
	// capStallWarnAfter is how long the capped tip may stay at one SCN, while
	// CURRENT_SCN grows, before a warning is logged. Warnings repeat at this
	// interval. LAST_REDO_CHANGE# normally advances every few seconds.
	capStallWarnAfter = time.Minute
	// errCodeTableOrViewMissing is ORA-00942, which Oracle also raises for a
	// view the user is not allowed to see.
	errCodeTableOrViewMissing = 942
	// errCodeInsufficientPrivileges is ORA-01031.
	errCodeInsufficientPrivileges = 1031
)

// dbPosition is what currentSCNQuery returns.
type dbPosition struct {
	currentSCN uint64
	// writtenRedoSCN is the lowest LAST_REDO_CHANGE# of the open redo threads.
	// It is only meaningful when hasWrittenRedo is set.
	writtenRedoSCN uint64
	hasWrittenRedo bool
	// dbNow is the database's current time, converted like redo timestamps
	// so the two can be compared. It is zero if unknown. It was read in the
	// same row as currentSCN, so all redo committed before it is at or below
	// currentSCN. It is not safe to use as a clock until the reader has
	// reached currentSCN (see clockSample).
	dbNow time.Time
}

// clockSample pairs a database time with the CURRENT_SCN read in the same row
// of currentSCNQuery.
type clockSample struct {
	dbNow time.Time
	scn   uint64
}

// Publisher is the ChangePublisher that LogMiner sends change events and
// checkpoint requests to. The snapshot does not checkpoint the mined position,
// so this method is not part of replication.ChangePublisher.
type Publisher interface {
	replication.ChangePublisher
	// CheckpointWindow records that every change up to scn is published, also
	// when there were no rows for the monitored tables. scn becomes the resume
	// position when every batch published before the call is acked.
	CheckpointWindow(ctx context.Context, scn replication.SCN) error
}

// LogMiner tracks and streams all change events from the configured change
// tables tracked in tables.
type LogMiner struct {
	cfg          *Config
	tables       []replication.UserTable
	publisher    Publisher
	logCollector *LogFileCollector
	currentSCN   uint64
	windowSize   int
	redoVolume   *redoVolumeStrategy

	sessionMgr *SessionManager
	db         *sql.DB
	dmlParser  *sqlredo.Parser

	// Pre-built query string for LogMiner contents
	logMinerQuery string
	txnCache      TransactionCache

	contentStmt    *sql.Stmt
	currentSCNStmt *sql.Stmt

	// dbZone is the database's current UTC offset, used to convert LogMiner
	// wall-clock timestamps to UTC.
	dbZone dbZone
	// Redo logs don't include data types so we have to find lob types up front.
	// ie "TESTDB.PRODUCTS.DESCRIPTION": "NCLOB",
	lobColTypes map[string]string
	// lob types are split between redo log lines, we use lobStates to track them
	// until we have all data to merge into published INSERT or UPDATE event.
	lobStates map[sqlredo.TransactionID]*sqlredo.TxnLOBState
	// columnLogging is the supplemental logging found at startup, which tells
	// the row resolver for which tables ALL COLUMNS redo can be trusted.
	columnLogging replication.ColumnLogging
	// pendingLOBWrites holds LOB_WRITE events that arrived before their INSERT
	// (BASICFILE DISABLE STORAGE IN ROW ordering from Oracle LogMiner). They are
	// replayed after the INSERT is buffered so inferLOBLocator can find it.
	pendingLOBWrites map[sqlredo.TransactionID][]*sqlredo.RedoEvent
	// deferral holds the open transactions that are re-mined at their COMMIT
	// instead of in every window.
	deferral deferral
	// openTxnReader asks Oracle which transactions are open. It is nil if the
	// answer is not used, which is always safe (see endedTxnsFrom).
	openTxnReader *openTxnReader
	// newLockChecks returns the lock checks made since the last call (see
	// lockFilter). It is nil if the check is off, which is always safe.
	newLockChecks func() []lockCheck
	// clearBelow has the transactions that a lock check cleared, each with the
	// CURRENT_SCN of that check. It holds for a window that starts below that
	// SCN, and for no other (see clearTransactions).
	clearBelow map[sqlredo.TransactionID]uint64
	// lockChecks has the CURRENT_SCN of each lock check above the position, in
	// order (see endAtLastCheck).
	lockChecks []uint64
	// lobReplay is the in-flight window that re-mines open transactions.
	// It stays set until the window succeeds, so a retry plans them again.
	lobReplay *lobReplay
	// openTxns is what the reader remembers about open transactions (see
	// openTxn). Entries are removed on commit and rollback.
	openTxns map[sqlredo.TransactionID]*openTxn
	// minedAt is the clock transaction ages are measured against. It only
	// reaches a time once all redo generated up to that time is read: it
	// advances to a mined row's redo timestamp, and to a database time only
	// through clockSample. A COMMIT in unread redo is then never made to look
	// later than it was.
	minedAt time.Time
	// clockSample is the oldest database time not yet applied to minedAt, with
	// the CURRENT_SCN read in the same row. Every COMMIT made before the time
	// has an SCN at or below it, so minedAt may take the time once currentSCN
	// reaches the SCN. A newer sample is not taken until then, as a reader
	// trailing the tip would never reach a moving target. A cycle that reads
	// up to its own CURRENT_SCN also moves minedAt to its own time, and drops
	// the sample it supersedes.
	clockSample *clockSample
	// oldestAgeMetric is the age, in seconds of redo time, of the oldest open
	// transaction that is replayed or holds the checkpoint.
	oldestAgeMetric *service.MetricGauge
	// recoveredRowsMetric counts rows a replay recovered, labelled by table
	// and by whether the transaction had buffered rows.
	recoveredRowsMetric *service.MetricCounter
	// lobWarner warns once when one transaction has been re-mined for too long.
	lobWarner lobReplayWarner
	// suppresses repeated "caught up" log lines within a single idle stretch
	caughtUpLogged bool
	// lastCheckpointRequest is when checkpointMinedPosition last called CheckpointWindow.
	// Used for rate-limiting checkpoint requests.
	lastCheckpointRequest time.Time
	// capWarner warns when the capped tip stops moving.
	capWarner capStallWarner

	publishLagMetric     *service.MetricTimer
	timeToFirstRowMetric *service.MetricTimer
	log                  *service.Logger
}

// NewMiner creates a new instance of LogMiner responsible for paging through change events based on the tables param.
// txnCache sets the transaction buffer implementation; pass nil to use the default in-memory cache.
func NewMiner(db *sql.DB, userTables []replication.UserTable, publisher Publisher, cfg *Config, txnCache TransactionCache, metrics *service.Metrics, logger *service.Logger) *LogMiner {
	// Build table filter condition once
	// Transaction control operations (6=START, 7=COMMIT, 36=ROLLBACK) don't have table info
	// and must pass unfiltered. DML (1=INSERT, 2=DELETE, 3=UPDATE) and LOB operations
	// (9=SELECT_LOB_LOCATOR, 10=LOB_WRITE, 11=LOB_TRIM) all carry SEG_OWNER/TABLE_NAME
	// and must be restricted to configured tables to avoid capturing Oracle internal tables.
	var buf strings.Builder
	if len(userTables) > 0 {
		buf.WriteString(" AND (OPERATION_CODE IN (6, 7, 36)")
		// DML and LOB operations carry the real table name — filter by configured tables.
		dmlCodes := "1, 2, 3"
		if cfg.LOBEnabled {
			dmlCodes += ", 9, 10, 11"
		}
		buf.WriteString(" OR (OPERATION_CODE IN (" + dmlCodes + ") AND (") // Filter DML/LOB by table
		for i, t := range userTables {
			if i > 0 {
				buf.WriteString(" OR ")
			}
			fmt.Fprintf(&buf, "(SEG_OWNER = '%s' AND TABLE_NAME = '%s')", strings.ReplaceAll(t.Schema, "'", "''"), strings.ReplaceAll(t.Name, "'", "''"))
		}
		buf.WriteString(")))")
	}
	if cfg.PDBName != "" {
		fmt.Fprintf(&buf, " AND SRC_CON_NAME = '%s'", strings.ReplaceAll(cfg.PDBName, "'", "''"))
	}

	logMinerQuery := "SELECT SCN, SQL_REDO, OPERATION_CODE, TABLE_NAME, SEG_OWNER, TIMESTAMP, XID, COMMIT_SCN, CSF, USERNAME, RS_ID, SSN FROM V$LOGMNR_CONTENTS" + logMinerRangeClause + buf.String()

	lm := &LogMiner{
		cfg:                  cfg,
		db:                   db,
		tables:               userTables,
		publisher:            publisher,
		oldestAgeMetric:      metrics.NewGauge("oracledb_cdc_transactions_oldest_age_seconds"),
		recoveredRowsMetric:  metrics.NewCounter(recoveredRowsMetricName, recoveredRowsLabel, recoveredRowsTableLabel),
		publishLagMetric:     metrics.NewTimer(publishLatencyMetric),
		timeToFirstRowMetric: metrics.NewTimer(timeToFirstRowMetric),
		log:                  logger,

		// logminer specific
		logMinerQuery:    logMinerQuery,
		logCollector:     NewLogFileCollector(),
		sessionMgr:       NewSessionManager(cfg, logger),
		txnCache:         txnCache,
		dmlParser:        sqlredo.NewParser(),
		lobStates:        make(map[sqlredo.TransactionID]*sqlredo.TxnLOBState),
		pendingLOBWrites: make(map[sqlredo.TransactionID][]*sqlredo.RedoEvent),
		windowSize:       cfg.SCNWindowSize,
		redoVolume:       newRedoVolumeStrategy(cfg.RedoVolumeMin, cfg.RedoVolumeGrowthMax),
	}
	if lm.txnCache == nil {
		lm.txnCache = NewInMemoryCache(cfg.MaxTransactionEvents, metrics, logger)
	}
	return lm
}

// ReadChanges streams the change events from LogMiner via a mining cycle.
func (lm *LogMiner) ReadChanges(ctx context.Context, startPos replication.SCN) (resErr error) {
	// Acquire a dedicated connection so that all LogMiner session operations
	// (NLS settings, ADD_LOGFILE, START_LOGMNR, V$LOGMNR_CONTENTS queries) execute
	// on the same underlying Oracle session. Using lm.db directly risks different
	// calls being routed to different pool connections, breaking session-scoped state.
	conn, err := lm.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquiring dedicated logminer connection: %w", err)
	}
	defer func() {
		if err := conn.Close(); err != nil && resErr == nil {
			resErr = fmt.Errorf("closing connection: %w", err)
		}
	}()

	defer func() {
		if IsSocketTimeout(resErr) {
			// Each statement close is a round trip, so on a socket that has
			// stopped responding every one would wait out the socket timeout.
			// Marking the connection closed makes them fail immediately.
			abandonConn(conn)
			if err := lm.Close(); err != nil {
				lm.log.Debugf("Closing prepared logminer statements on an unresponsive connection: %v", err)
			}
			return
		}
		if err := lm.Close(); err != nil {
			lm.log.Errorf("closing prepared logminer statements: %v", err)
		}
	}()

	if err := replication.ApplyNLSSettings(ctx, conn); err != nil {
		return fmt.Errorf("applying NLS settings for logminer: %w", err)
	}

	// always find all lob columns on start up as redo logs don't include column data types.
	// this also prevents inline lob rows being emitted as events.
	if err := lm.loadLOBColumnTypes(ctx); err != nil {
		return fmt.Errorf("discovering LOB column types: %w", err)
	}

	lm.currentSCN = uint64(startPos)
	lm.deferral = deferral{}
	lm.openTxnReader = &openTxnReader{log: lm.log, query: func(ctx context.Context) (map[sqlredo.TransactionID]struct{}, error) {
		return queryOpenTxns(ctx, lm.db, lm.cfg.PDBName)
	}}
	// A sample from an earlier connection says nothing about this position.
	lm.clockSample = nil

	locks := newLockFilter(lm.db, lm.cfg.PDBName, lm.tables, lm.log)
	lm.newLockChecks, lm.clearBelow, lm.lockChecks = locks.take, nil, nil
	lockCtx, stopLocks := context.WithCancel(ctx)
	// Do not wait for the last check to end. It uses its own connection, and on
	// a socket that stopped responding it would delay the reconnect.
	defer stopLocks()
	go locks.run(lockCtx)

	lm.log.Infof("Starting streaming change events for %d table(s) beginning from SCN: %d", len(lm.tables), lm.currentSCN)

	defer func() {
		// Ending the session on an unresponsive connection would only wait out
		// the socket timeout; Oracle ends it when the connection goes away.
		if lm.sessionMgr.IsActive() && !IsSocketTimeout(resErr) {
			if err := lm.sessionMgr.EndSession(context.Background(), conn); err != nil {
				lm.log.Errorf("ending logminer session on exit: %v", err)
			}
		}
	}()

	timer := time.NewTimer(0) // reused timer, reduces memory allocations
	defer timer.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		caughtUp, err := lm.miningCycle(ctx, conn)
		if err != nil {
			return fmt.Errorf("mining logs: %w", err)
		}
		if err := lm.checkpointMinedPosition(ctx, time.Now()); err != nil {
			return fmt.Errorf("checkpointing mined position: %w", err)
		}

		wait := lm.cfg.MiningInterval
		if caughtUp {
			wait = lm.cfg.MiningBackoffInterval
			if !lm.caughtUpLogged {
				lm.log.Debugf("Caught up with redo logs, backing off for %s...", wait)
			}
		}
		lm.caughtUpLogged = caughtUp
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// MinedSCN returns the position that mining has reached. Before the first window
// is mined, that is the start position. It is not synchronized, so call it only
// after ReadChanges returned.
func (lm *LogMiner) MinedSCN() uint64 { return lm.currentSCN }

// Close releases all statements prepared over the lifetime of a ReadChanges
// call, along with those owned by the session manager and log file
// collector. It must only be called once the dedicated connection those
// statements were prepared on is no longer needed for LogMiner operations.
func (lm *LogMiner) Close() error {
	var errs []error

	if lm.contentStmt != nil {
		if err := lm.contentStmt.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing logminer contents statement: %w", err))
		}
		lm.contentStmt = nil
	}

	if lm.currentSCNStmt != nil {
		if err := lm.currentSCNStmt.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing current SCN statement: %w", err))
		}
		lm.currentSCNStmt = nil
	}

	if err := lm.logCollector.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing log file collector statements: %w", err))
	}

	if err := lm.redoVolume.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing redo_volume statements: %w", err))
	}

	if err := lm.sessionMgr.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing session manager statements: %w", err))
	}

	return errors.Join(errs...)
}

// FindStartPos returns the database's current SCN so that streaming begins from
// the present moment rather than replaying historical redo logs.
func (lm *LogMiner) FindStartPos(ctx context.Context) (replication.SCN, error) {
	var currentPos uint64
	if err := lm.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&currentPos); err != nil {
		return 0, fmt.Errorf("querying current SCN from database: %w", err)
	}
	if currentPos == 0 {
		return 0, errors.New("database returned an invalid CURRENT_SCN value (0)")
	}
	return replication.SCN(currentPos), nil
}

func (lm *LogMiner) endExpiredIdleSession(ctx context.Context, conn *sql.Conn) {
	if !lm.sessionMgr.IsExpired(lm.cfg.MaxSessionAge) {
		return
	}
	lm.log.Debugf("LogMiner session has been open for %s, exceeding max_session_age of %s — ending idle session to release accumulated session memory",
		lm.sessionMgr.Age(), lm.cfg.MaxSessionAge)
	if err := lm.sessionMgr.EndSession(ctx, conn); err != nil {
		lm.log.Errorf("Failed to end idle LogMiner session: %v", err)
	}
}

// miningCycle mines one window of redo. The contents query covers
// (currentSCN, queryEnd] and currentSCN advances to queryEnd. The LogMiner
// session ends at queryEnd too. caughtUp reports that the window reached the tip
// observed at the start of the cycle (see cappedTip), or ended below it only
// because of endAtLastCheck.
func (lm *LogMiner) miningCycle(ctx context.Context, conn *sql.Conn) (caughtUp bool, err error) {
	defer lm.updateOldestAgeMetric()

	// Stored before the early returns below so idle cycles keep the UTC offset
	// current.
	pos, err := lm.queryPosition(ctx, conn)
	if err != nil {
		return false, err
	}
	dbCurrentSCN, err := lm.cappedTip(pos)
	if err != nil {
		return false, err
	}

	// Apply a sample the position has reached before taking a new one, so a
	// quiet database, where no rows pass the filter, still moves the clock.
	lm.applyReachedClockSample()
	lm.takeClockSample(pos)

	// Nothing new to mine, or too little to bother. The clock may have just
	// moved from a reached sample, so a transaction left open in a quiet
	// database ages and is discarded. Unread redo cannot have moved the clock,
	// so this never discards a transaction whose COMMIT is still unread. A
	// small window is not deferred when the clock at this cycle's database
	// time would put an open transaction over max_transaction_age, as mining
	// it moves the clock there (see the end of the cycle). It is not deferred
	// either when a transaction is due, because its end is in that window.
	if lm.currentSCN >= dbCurrentSCN || (len(lm.deferral.due) == 0 && !lm.wouldExpireTransaction(pos) && deferMiningCycle(lm.currentSCN, dbCurrentSCN, lm.cfg.MinSCNWindowSize)) {
		lm.endExpiredIdleSession(ctx, conn)
		if err := lm.discardOverAgeTransactions(ctx); err != nil {
			return false, err
		}
		return true, nil
	}

	lm.takeLockChecks()

	var (
		queryEnd uint64
		logFiles []*LogFile

		hitCap bool // scn_window specific
	)

	switch lm.cfg.WindowStrategy {
	case WindowStrategyRedoVolume:
		var consecutiveStalls int
		if logFiles, queryEnd, consecutiveStalls, err = lm.redoVolume.selectSession(ctx, conn, lm.logCollector, lm.currentSCN, dbCurrentSCN); err != nil {
			return false, err
		}
		// Proven unreachable for the known failure modes (see
		// logFileSelector.consecutiveStalls) - this should never fire, so
		// treat it as a bug report rather than routine backoff.
		if consecutiveStalls >= redoVolumeStallWarnThreshold {
			lm.log.Warnf("redo_volume selector has made no forward progress for %d consecutive cycles at SCN %d - this should not happen and likely indicates a bug; please report it", consecutiveStalls, lm.currentSCN)
		}
	default:
		queryEnd = dbCurrentSCN
		if maxRange := uint64(lm.windowSize); lm.currentSCN+maxRange < dbCurrentSCN {
			queryEnd = lm.currentSCN + maxRange
			hitCap = true
		}
	}

	// The window can end below the tip at a lock check. The reader is caught up
	// all the same, so it waits for backoff_interval as without the check.
	caughtUp = queryEnd >= dbCurrentSCN
	queryEnd = lm.endAtLastCheck(queryEnd)

	var (
		sessionStart = lm.currentSCN
		processEvent = func(ctx context.Context, ev *sqlredo.RedoEvent) error {
			if lm.lobReplay.skip(ev) || lm.deferRow(ev) {
				return nil
			}
			return lm.processRedoEvent(ctx, ev)
		}
	)
	lm.deferral.endedFrom = lm.endedTxnsFrom(ctx, pos.currentSCN, queryEnd)
	replay, err := lm.planLOBReplay(ctx)
	if err != nil {
		return false, err
	}

	lm.lobReplay = replay
	warn, age := lm.lobWarner.observe(replay, time.Now())
	if replay != nil {
		sessionStart = replay.fromSCN - 1
		// The preselected files start at currentSCN and may not cover fromSCN.
		if logFiles, err = lm.logCollector.GetLogsBySCNRange(ctx, conn, sessionStart, queryEnd); err != nil {
			return false, fmt.Errorf("collecting redo logs to re-mine open transactions: %w", err)
		}
		remined := replay.processedSCN - replay.fromSCN + 1
		lm.log.Debugf("Re-mining %d open transaction(s) (%d with LOB changes, %d with events, %d without events yet) from SCN %d (%d SCNs re-mined); rows of other transactions up to SCN %d are skipped", len(replay.txns), replay.lobTxnCount(), replay.withEventsCount(), len(replay.rowless), replay.fromSCN, remined, replay.processedSCN)
		if warnSCN, _ := replay.warnFromSCN(); warn {
			lm.log.Warnf("An open transaction with LOB changes since SCN %d has been re-mined for %s so its LOB data is complete (%d SCNs re-read this window). Long-running transactions with LOB changes increase mining work and can increase lag when they commit", warnSCN, age.Round(time.Second), remined)
		}
	}

	lm.logReplayCycle(replay, sessionStart)

	if err := lm.prepareLogsAndStartSession(ctx, conn, sessionStart, queryEnd, logFiles); err != nil {
		var oraErr *goora.OracleError
		if errors.As(err, &oraErr) && oraErr.ErrCode == errCodeMissingLogFile {
			var reduceWindowHint string
			switch lm.cfg.WindowStrategy {
			case WindowStrategyRedoVolume:
				reduceWindowHint = fmt.Sprintf("Reduce logminer.redo_volume_min / logminer.redo_volume_growth_max (current budget: %d x %d bytes per thread)", lm.redoVolume.selector.count, lm.redoVolume.maxRedoLogSizeInBytes)
			default:
				reduceWindowHint = fmt.Sprintf("Reduce logminer.scn_window_size (current: %d SCN units)", lm.cfg.SCNWindowSize)
			}
			//nolint:staticcheck
			return false, fmt.Errorf("preparing logs and starting session at position %d: %w%s\n\n"+
				"This error indicates archived redo logs have been purged before LogMiner could process them.\n"+
				"This typically happens when processing takes longer than Oracle's log retention period.\n\n"+
				"This can also happen after a flashback and OPEN RESETLOGS on the source database: if this\n"+
				"connector's last checkpoint predates the new incarnation's RESETLOGS_CHANGE#, no log file —\n"+
				"old or new incarnation — covers that gap. This is not a retention issue, and increasing\n"+
				"retention (below) will not help; only option 3 applies in that case.\n\n"+
				"To fix this issue:\n"+
				"1. Increase Oracle's archived log retention using RMAN:\n"+
				"   CONFIGURE RETENTION POLICY TO RECOVERY WINDOW OF 7 DAYS;\n\n"+
				"2. Improve processing performance:\n"+
				"   - %s to process smaller windows per cycle\n"+
				"   - Decrease logminer.backoff_interval (current: %v)\n"+
				"   - Increase input batching.count for better throughput\n"+
				"   - Use faster output (e.g., drop: {} for benchmarking)\n\n"+
				"3. Restart the connector from the current database SCN to skip missing logs:\n"+
				"   - Delete the checkpoint cache entry at checkpoint_cache_key and restart. A flashback rolls\n"+
				"     this row back rather than clearing it (with the default Oracle-based cache), so it will\n"+
				"     still be present and must be deleted explicitly, or the connector resumes from the same\n"+
				"     stale SCN and hits this error again.\n"+
				"   - This loses events between the last checkpoint and the restart. To avoid that, delete the\n"+
				"     checkpoint and set snapshot_mode to snapshot_and_stream at the same time — snapshot_mode\n"+
				"     alone has no effect, since a checkpoint that is still present skips snapshotting entirely.",
				lm.currentSCN, err, lm.replayStartHint(replay, sessionStart), reduceWindowHint, lm.cfg.MiningBackoffInterval)
		}
		if errors.As(err, &oraErr) && oraErr.ErrCode == errCodeRedoLogHeaderMismatch {
			lm.log.Debugf("ORA-01368: redo log sequence recycled before session could start (SCN range %d–%d); the log will be available as an archived log on next cycle", lm.currentSCN, queryEnd)
			return false, nil
		}
		return false, fmt.Errorf("preparing logs and starting session at position %d: %w", lm.currentSCN, err)
	}

	// Query and process redoEvents from V$LOGMNR_CONTENTS
	// The session is already active, just query it
	lastSCN, err := lm.queryLogMinerContents(ctx, conn, sessionStart, queryEnd, len(logFiles), processEvent)
	stopSCN := lm.deferral.stopSCN
	if err != nil {
		var oraErr *goora.OracleError
		if errors.As(err, &oraErr) && oraErr.ErrCode == errCodeRedoLogHeaderMismatch {
			// Resume just before the last processed SCN rather than from the start
			// of the window, so each retry makes progress. Rows at lastSCN are
			// processed again, as the query may have stopped part way through them.
			if stopSCN != 0 {
				lastSCN = min(lastSCN, stopSCN) // the rows after it were not processed
			}
			startSCN := lm.currentSCN
			if lastSCN > startSCN {
				lm.currentSCN = lastSCN - 1 // last row may have stopped part way through
			}
			lm.log.Warnf("ORA-01368: redo log sequence recycled mid-query (SCN range %d–%d); retrying from SCN %d — archived log will be used on next cycle", startSCN, queryEnd, lm.currentSCN)
			return false, nil
		}
		return false, fmt.Errorf("querying logminer contents between %d and %d: %w", lm.currentSCN, queryEnd, err)
	}

	if stopSCN != 0 {
		// Every row below stopSCN is processed, so the next window starts
		// there. It replays the transactions that are due. The rows at stopSCN
		// are read twice. This does not publish a transaction again that
		// committed there, because its COMMIT has a higher SCN than its rows.
		lm.log.Debugf("Reached the end at SCN %d of a transaction that is not re-mined in every window; re-mining it from its start next", stopSCN)
		lm.finishReplay()
		lm.currentSCN = stopSCN - 1
		return false, nil
	}
	// A transaction that is still due did not end where it was expected, so it
	// is an ordinary open transaction again.
	clear(lm.deferral.due)

	switch lm.cfg.WindowStrategy {
	case WindowStrategyRedoVolume:
		lm.redoVolume.resetIfUncapped()
	default:
		lm.windowSize = adaptWindowSize(lm.windowSize, hitCap, lm.cfg.MinSCNWindowSize, lm.cfg.MaxSCNWindowSize, lm.cfg.SCNWindowSize)
	}
	lm.finishReplay()
	lm.currentSCN = queryEnd
	// Redo up to queryEnd is read, which may complete a sample taken at an
	// earlier cycle. When queryEnd reached this cycle's CURRENT_SCN (not
	// capped below it), all redo committed before this cycle's database time
	// is read too, so the clock may take that time and the older pending
	// sample is superseded. The next cycle discards what the clock makes over
	// age.
	lm.applyReachedClockSample()
	if queryEnd >= pos.currentSCN {
		lm.advanceMinedAt(pos.dbNow)
	}
	return caughtUp, nil
}

// wouldExpireTransaction reports whether the oldest open transaction that
// discardOverAgeTransactions can act on is within max_transaction_age at the
// clock but over it at pos's database time. Mining then moves the clock there
// and the next cycle discards it. One already over the limit is discarded by
// this cycle anyway, so it does not force a window.
func (lm *LogMiner) wouldExpireTransaction(pos dbPosition) bool {
	maxAge := lm.cfg.MaxTransactionAge
	if maxAge <= 0 || len(lm.openTxns) == 0 || !pos.dbNow.After(lm.minedAt) || lm.minedAt.IsZero() {
		return false
	}
	oldest, known := lm.oldestKnownTransactionAge()
	return known && oldest <= maxAge && oldest+pos.dbNow.Sub(lm.minedAt) > maxAge
}

// takeClockSample stores the position's database time as the pending sample
// unless one is already pending.
func (lm *LogMiner) takeClockSample(pos dbPosition) {
	if lm.clockSample != nil || pos.dbNow.IsZero() {
		return
	}
	lm.clockSample = &clockSample{dbNow: pos.dbNow, scn: pos.currentSCN}
}

// applyReachedClockSample moves the clock to the pending sample's time once
// the reader has read all redo up to the sample's SCN.
func (lm *LogMiner) applyReachedClockSample() {
	if lm.clockSample == nil || lm.currentSCN < lm.clockSample.scn {
		return
	}
	lm.advanceMinedAt(lm.clockSample.dbNow)
	lm.clockSample = nil
}

// queryPosition reads the database's current SCN and the redo written so far,
// and stores the database's UTC offset, which converts LogMiner timestamps.
func (lm *LogMiner) queryPosition(ctx context.Context, conn *sql.Conn) (pos dbPosition, err error) {
	if lm.currentSCNStmt == nil {
		stmt, err := conn.PrepareContext(ctx, currentSCNQuery)
		if err != nil {
			return pos, wrapThreadViewError(fmt.Errorf("preparing current SCN query: %w", err))
		}
		lm.currentSCNStmt = stmt
	}
	var (
		offsetSecs int
		written    sql.NullInt64
		dbNow      sql.NullTime
	)
	if err := lm.currentSCNStmt.QueryRowContext(ctx).Scan(&pos.currentSCN, &offsetSecs, &written, &dbNow); err != nil {
		return pos, wrapThreadViewError(fmt.Errorf("fetching current SCN, UTC offset, written redo SCN and time: %w", err))
	}
	if lm.dbZone.setOffset(offsetSecs) {
		lm.log.Infof("Database UTC offset is %s; LogMiner timestamps are converted from it", lm.dbZone)
	}
	if dbNow.Valid {
		pos.dbNow = wallClockIn(dbNow.Time, lm.dbZone.zone)
	}
	if written.Valid && written.Int64 > 0 {
		pos.writtenRedoSCN, pos.hasWrittenRedo = uint64(written.Int64), true
	}
	return pos, nil
}

// wrapThreadViewError names the grant to add when the user cannot read
// V$THREAD, instead of leaving a bare ORA-00942.
func wrapThreadViewError(err error) error {
	var oraErr *goora.OracleError
	if !errors.As(err, &oraErr) {
		return err
	}
	if oraErr.ErrCode != errCodeTableOrViewMissing && oraErr.ErrCode != errCodeInsufficientPrivileges {
		return err
	}
	return fmt.Errorf("%w\n\nThe connector reads V$THREAD to avoid mining past redo the log writer has not written yet, which would lose rows.\n"+
		"Grant the Oracle user access to it: GRANT SELECT ON V_$THREAD TO <user> (or GRANT SELECT_CATALOG_ROLE TO <user>, or GRANT SELECT ANY DICTIONARY TO <user>)", err)
}

// cappedTip returns the highest SCN a window may query up to: CURRENT_SCN,
// capped to one below the written redo SCN. LogMiner does not return redo the
// log writer has not written, so mining past it would lose those rows. The
// minus one is because records at the written SCN itself may still be
// unwritten.
//
// An unknown written redo SCN is an error, as mining uncapped risks that loss.
//
// A capped tip that stops moving is logged as a warning (see capStallWarner).
func (lm *LogMiner) cappedTip(pos dbPosition) (uint64, error) {
	if !pos.hasWrittenRedo {
		return 0, errors.New("V$THREAD reports no open redo thread with a LAST_REDO_CHANGE#, so the redo written by the log writer cannot be determined; refusing to mine up to CURRENT_SCN as it could skip unwritten redo")
	}
	// A value of 1 leaves nothing written below it, so the tip is 0 and the
	// cycle is skipped.
	safe := pos.writtenRedoSCN - 1
	now := time.Now()
	if safe >= pos.currentSCN {
		lm.capWarner.observe(false, 0, 0, now)
		return pos.currentSCN, nil
	}
	if warn, held, sinceSCN := lm.capWarner.observe(true, safe, pos.currentSCN, now); warn {
		lm.log.Warnf("The mining tip has been held at SCN %d for %s while the database advanced from SCN %d to %d. V$THREAD reports redo written only up to SCN %d on at least one open redo thread, so changes above the tip are not delivered until it advances. On RAC this can be an instance that is writing no redo; check LAST_REDO_CHANGE# in V$THREAD", safe, held.Round(time.Second), sinceSCN, pos.currentSCN, pos.writtenRedoSCN)
	}
	return safe, nil
}

// capStallWarner detects a capped tip that stays at one SCN while CURRENT_SCN
// grows.
type capStallWarner struct {
	tip      uint64
	since    time.Time
	sinceSCN uint64
	lastWarn time.Time
}

// observe records one cycle. It reports whether to warn, how long tip has been
// held, and CURRENT_SCN when the hold began. An uncapped cycle or a new tip
// resets it.
func (w *capStallWarner) observe(capped bool, tip, currentSCN uint64, now time.Time) (warn bool, held time.Duration, sinceSCN uint64) {
	if !capped {
		*w = capStallWarner{}
		return false, 0, 0
	}
	if w.since.IsZero() || tip != w.tip {
		*w = capStallWarner{tip: tip, since: now, sinceSCN: currentSCN}
	}
	held, sinceSCN = now.Sub(w.since), w.sinceSCN
	if held < capStallWarnAfter || currentSCN <= w.sinceSCN {
		return false, held, sinceSCN
	}
	if !w.lastWarn.IsZero() && now.Sub(w.lastWarn) < capStallWarnAfter {
		return false, held, sinceSCN
	}
	w.lastWarn = now
	return true, held, sinceSCN
}

const (
	// logMinerRangeClause is the SCN range every contents query starts with.
	logMinerRangeClause = " WHERE SCN > :1 AND SCN <= :2"

	// checkpointRequestInterval is the minimum time between two checkpoint
	// requests for the mined position. These requests move the checkpoint forward
	// when the monitored tables are quiet, so it does not point to archive logs
	// that the database removed (see batchPublisher.CheckpointWindow).
	checkpointRequestInterval = 10 * time.Second
)

// checkpointMinedPosition requests a checkpoint of the mined position from the
// publisher, at most once per checkpointRequestInterval. It also requests one
// after cycles with no rows for the monitored tables. See
// publisher.CheckpointWindow.
func (lm *LogMiner) checkpointMinedPosition(ctx context.Context, now time.Time) error {
	if now.Sub(lm.lastCheckpointRequest) < checkpointRequestInterval {
		return nil
	}
	scn := minedCheckpointSCN(lm.currentSCN, lm.txnCache.LowWatermarkSCN(""))
	if !scn.IsValid() {
		// Nothing was requested, so the next cycle tries again.
		return nil
	}
	lm.lastCheckpointRequest = now
	return lm.publisher.CheckpointWindow(ctx, scn)
}

// minedCheckpointSCN returns the SCN that is safe to checkpoint after a mining
// cycle, or InvalidSCN if there is none. It stays below open transactions, as the
// commit path does. The low watermark also counts transactions with only LOB
// events, and those that a replay reset, so LOB state in memory needs no extra
// check.
func minedCheckpointSCN(currentSCN, lowWatermark uint64) replication.SCN {
	return replication.SCN(capBelowOpenTxn(currentSCN, lowWatermark))
}

// capBelowOpenTxn caps scn at lowWatermark-1, the last SCN before the oldest
// open transaction started. A higher checkpoint skips the DML events of that
// transaction on restart, because the query resumes from SCN > checkpoint.
// lowWatermark is math.MaxUint64 when no transaction is open.
func capBelowOpenTxn(scn, lowWatermark uint64) uint64 {
	if lowWatermark != math.MaxUint64 && lowWatermark > 0 && lowWatermark-1 < scn {
		return lowWatermark - 1
	}
	return scn
}

// processRedoEvent buffers emitted events until a commit or rollback event is processed at which
// point the buffer can be flushed to the Connect pipeline or dropped.
func (lm *LogMiner) processRedoEvent(ctx context.Context, redoEvent *sqlredo.RedoEvent) error {
	// AddEvent creates a missing transaction only for a DML event. If the START
	// was not mined, a transaction with only LOB events is not in the cache. Then
	// the commit finds no transaction and drops the LOB data. To prevent this,
	// start the transaction on its first LOB event, at the SCN of that event.
	// StartTransaction does nothing if the transaction exists or was discarded.
	// This check is before the switch because each LOB case has early returns,
	// and it must run before the case creates the LOB state.
	op := redoEvent.Operation
	// COMMIT and ROLLBACK rows move the clock too, so a database whose only
	// remaining rows are for other PDBs or tables still ages open transactions.
	lm.advanceMinedAt(redoEvent.Timestamp)
	if lm.skipDiscardedRow(redoEvent) {
		return nil
	}
	isLOBEvent := op == sqlredo.OpSelectLobLocator || op == sqlredo.OpLobTrim || op == sqlredo.OpLobWrite
	if lm.cfg.LOBEnabled && isLOBEvent && !lm.hasLOBState(redoEvent.TransactionID) {
		if err := lm.txnCache.StartTransaction(ctx, redoEvent.TransactionID, redoEvent.SCN); err != nil {
			return fmt.Errorf("starting transaction %s on LOB event: %w", redoEvent.TransactionID, err)
		}
	}

	switch op {
	case sqlredo.OpStart, sqlredo.OpInsert, sqlredo.OpUpdate, sqlredo.OpDelete, sqlredo.OpSelectLobLocator, sqlredo.OpLobWrite, sqlredo.OpLobTrim:
		lm.trackTxnRow(redoEvent)
	}

	switch redoEvent.Operation {
	case sqlredo.OpStart:
		// Transaction started
		if err := lm.txnCache.StartTransaction(ctx, redoEvent.TransactionID, redoEvent.SCN); err != nil {
			return fmt.Errorf("starting transaction %s: %w", redoEvent.TransactionID, err)
		}

	case sqlredo.OpInsert, sqlredo.OpUpdate, sqlredo.OpDelete:
		// SQL_REDO should always be present for DML operations. If not, it's likely a temporary
		// table (Oracle doesn't generate redo for these) or an unsupported operation.
		if !redoEvent.SQLRedo.Valid || redoEvent.SQLRedo.String == "" {
			lm.log.Warnf("Skipping DML event with no SQL_REDO (operation=%s, table=%s.%s, scn=%d, txn=%s) - likely temporary table or unsupported operation",
				redoEvent.Operation, redoEvent.SchemaName.String, redoEvent.TableName.String, redoEvent.SCN, redoEvent.TransactionID)
			return nil
		}

		// A row that an earlier window buffered is not parsed or written again.
		var (
			st  = lm.openTxns[redoEvent.TransactionID]
			key uint64
		)
		if st != nil && st.indexed {
			key = rowKey(redoEvent)
			if st.keep && key != 0 {
				if matched, skipped := st.matchBuffered(key); matched {
					if skipped > 0 && !st.logged {
						st.logged = true
						lm.log.Debugf("Transaction %s has buffered rows that this window did not return (%d before scn=%d); keeping them", redoEvent.TransactionID, skipped, redoEvent.SCN)
					}
					return nil
				}
			}
		}

		// Parse sql insert/update/delete sql statements into key/value object
		event, err := lm.dmlParser.RedoEventToDMLEvent(redoEvent)
		if err != nil {
			lm.log.Debugf("failed to parse SQL_REDO (scn=%d, op=%s, table=%s.%s, txn=%s): %s",
				redoEvent.SCN, redoEvent.Operation, redoEvent.SchemaName.String, redoEvent.TableName.String, redoEvent.TransactionID, redoEvent.SQLRedo.String)
			return fmt.Errorf("parsing sql redo event into dml event: %w", err)
		}

		if err := lm.txnCache.AddEvent(ctx, redoEvent.TransactionID, redoEvent.SCN, &event); err != nil {
			return fmt.Errorf("adding event to transaction %s: %w", redoEvent.TransactionID, err)
		}
		// AddEvent discards the transaction when it exceeds
		// max_transaction_events. Drop the reader state of the rows before.
		if lm.txnCache.IsDiscarded(redoEvent.TransactionID) {
			lm.dropTxnState(redoEvent.TransactionID)
			return nil
		}
		if st != nil && st.indexed {
			// A row without RS_ID has no identity, so the transaction is
			// reset in every later replay.
			st.noIndex = st.noIndex || key == 0
			lm.logRecoveredRow(redoEvent, st, key)
			st.addRow(key, redoEvent.SCN)
		}

	case sqlredo.OpSelectLobLocator:
		if !lm.cfg.LOBEnabled {
			return nil
		}
		if !redoEvent.SQLRedo.Valid || redoEvent.SQLRedo.String == "" {
			lm.log.Warnf("Skipping SELECT_LOB_LOCATOR with no SQL_REDO (scn=%d, txn=%s)", redoEvent.SCN, redoEvent.TransactionID)
			return nil
		}
		info, err := lm.dmlParser.ParseSelectLobLocator(redoEvent.SQLRedo.String)
		if err != nil {
			lm.log.Warnf("Failed to parse SELECT_LOB_LOCATOR SQL (scn=%d, txn=%s): %v\nSQL: %.500s", redoEvent.SCN, redoEvent.TransactionID, err, redoEvent.SQLRedo.String)
			return nil
		}
		lm.warnLobWhere(info, redoEvent)
		// Resolve LOB type from the schema cache populated at startup.
		colKey := fmt.Sprintf("%s.%s.%s", info.Schema, info.Table, info.Column)
		lobType := lm.lobColTypes[strings.ToUpper(colKey)] // "CLOB", "BLOB", "NCLOB", or "" if unknown

		state := lm.getOrCreateLOBState(redoEvent.TransactionID)
		key := sqlredo.LobKey{
			Schema:   info.Schema,
			Table:    info.Table,
			Column:   info.Column,
			PKString: sqlredo.FormatPKString(info.PKValues),
		}
		if _, exists := state.Accumulators[key]; !exists {
			state.Accumulators[key] = &sqlredo.LobAccumulator{
				Schema:   info.Schema,
				Table:    info.Table,
				Column:   info.Column,
				PKValues: info.PKValues,
				IsBinary: lobType == "BLOB",
			}
		}
		state.ActiveKey = &key

	case sqlredo.OpLobTrim:
		if !lm.cfg.LOBEnabled {
			return nil
		}
		// LOB_TRIM (op 11) comes in two forms depending on Oracle LOB type:
		//
		// Form A — SELECT "COL" INTO ... FROM "SCHEMA"."TABLE" WHERE ...
		//   Emitted for certain LOB types (e.g. out-of-line SecureFile) without a preceding
		//   SELECT_LOB_LOCATOR. In this case LOB_TRIM itself must establish the accumulator.
		//
		// Form B — dbms_lob.trim(loc_b, N)
		//   Emitted when a SELECT_LOB_LOCATOR has already established the active key.
		//   No schema/table/column info is present. The value held so far is cut to N,
		//   whether it follows the LOB_WRITEs of a full rewrite (SecureFile), precedes
		//   them (BASICFILE clear then write), or is a plain DBMS_LOB.TRIM.
		//
		//   N>0 with no fragment held at or before N cannot be applied, because the
		//   value Oracle trims is not held. A warning is logged at commit.
		if redoEvent.SQLRedo.Valid && redoEvent.SQLRedo.String != "" {
			if info, err := lm.dmlParser.ParseSelectLobLocator(redoEvent.SQLRedo.String); err == nil {
				lm.warnLobWhere(info, redoEvent)
				// Form A: establish (or reset) the accumulator for this LOB column.
				colKey := fmt.Sprintf("%s.%s.%s", info.Schema, info.Table, info.Column)
				lobType := lm.lobColTypes[strings.ToUpper(colKey)]
				state := lm.getOrCreateLOBState(redoEvent.TransactionID)
				key := sqlredo.LobKey{
					Schema:   info.Schema,
					Table:    info.Table,
					Column:   info.Column,
					PKString: sqlredo.FormatPKString(info.PKValues),
				}
				state.Accumulators[key] = &sqlredo.LobAccumulator{
					Schema:   info.Schema,
					Table:    info.Table,
					Column:   info.Column,
					PKValues: info.PKValues,
					IsBinary: lobType == "BLOB",
				}
				state.ActiveKey = &key
				return nil
			}
		}
		// Form B: the active key was set by SELECT_LOB_LOCATOR.
		state, exists := lm.lobStates[redoEvent.TransactionID]
		if !exists || state.ActiveKey == nil {
			return nil
		}
		if !redoEvent.SQLRedo.Valid || redoEvent.SQLRedo.String == "" {
			return nil
		}
		trimLen, err := sqlredo.ParseLobTrim(redoEvent.SQLRedo.String)
		if err != nil {
			return nil
		}
		acc := state.Accumulators[*state.ActiveKey]
		if acc == nil {
			return nil
		}
		// A trim with nothing held is reported at commit, after coalescing may
		// have applied it to a split accumulator.
		acc.TrimToAt(trimLen, redoEvent.RSID.String, redoEvent.SSN.Int64)
		acc.SetLastWrite(redoEvent.RSID.String, redoEvent.SSN.Int64)

	case sqlredo.OpLobWrite:
		if !lm.cfg.LOBEnabled {
			return nil
		}
		state, exists := lm.lobStates[redoEvent.TransactionID]
		if !exists || state.ActiveKey == nil {
			if !lm.inferLOBLocator(ctx, redoEvent) {
				// INSERT may arrive later in the same LogMiner batch (BASICFILE
				// DISABLE STORAGE IN ROW ordering). Defer and replay after DML.
				lm.log.Debugf("LOB_WRITE before INSERT (scn=%d, txn=%s): deferring", redoEvent.SCN, redoEvent.TransactionID)
				lm.pendingLOBWrites[redoEvent.TransactionID] = append(lm.pendingLOBWrites[redoEvent.TransactionID], redoEvent)
				return nil
			}
			state = lm.lobStates[redoEvent.TransactionID]
		}
		acc := state.Accumulators[*state.ActiveKey]
		if acc == nil {
			lm.log.Warnf("LOB_WRITE has active key but no accumulator (scn=%d, txn=%s)", redoEvent.SCN, redoEvent.TransactionID)
			return nil
		}
		if !redoEvent.SQLRedo.Valid || redoEvent.SQLRedo.String == "" {
			return nil
		}
		// NCLOB LOB_WRITE SQL delivers data as a plain string literal (same as CLOB),
		// not as HEXTORAW. Only BLOB uses binary/hex encoding.
		writeInfo, err := sqlredo.ParseLobWrite(redoEvent.SQLRedo.String, acc.IsBinary)
		if err != nil {
			lm.log.Warnf("Failed to parse LOB_WRITE SQL (scn=%d, txn=%s): %v\nSQL: %.500s", redoEvent.SCN, redoEvent.TransactionID, err, redoEvent.SQLRedo.String)
			return nil
		}
		if writeInfo.LengthMismatch {
			// The literal has doubled quotes and the declared length does not say
			// whether they are escapes. They were unescaped, which changes the
			// value if this database writes quotes unescaped (11g).
			lm.log.Warnf("LOB_WRITE declares %d characters but its data has %d after unescaping doubled quotes (scn=%d, txn=%s, table=%s.%s, column=%s): the value may have lost quote characters",
				writeInfo.Length, utf8.RuneCount(writeInfo.Data), redoEvent.SCN, redoEvent.TransactionID, acc.Schema, acc.Table, acc.Column)
		}
		acc.AddFragmentAt(writeInfo.Offset, writeInfo.Data, redoEvent.RSID.String, redoEvent.SSN.Int64)
		acc.SetLastWrite(redoEvent.RSID.String, redoEvent.SSN.Int64)

	case sqlredo.OpCommit:
		// Flush all buffered events for given transaction ID
		txn, err := lm.orderedTransaction(ctx, redoEvent.TransactionID)
		if err != nil {
			return fmt.Errorf("fetching transaction %s on commit: %w", redoEvent.TransactionID, err)
		}
		// A discarded transaction has no cache entry, so the commit below
		// would not reach the cache and its discarded mark would leak.
		// A discarded transaction that still has a cache entry is not
		// published either; the cache should not allow it, so this is a guard.
		discarded := lm.txnCache.IsDiscarded(redoEvent.TransactionID)
		if discarded {
			if err := lm.txnCache.CommitTransaction(ctx, redoEvent.TransactionID); err != nil {
				return fmt.Errorf("clearing discarded transaction %s on commit: %w", redoEvent.TransactionID, err)
			}
		}
		if txn != nil && !discarded {
			// If other transactions are still open, we must not advance the
			// checkpoint past their start SCN - 1.
			safeCheckpointSCN := capBelowOpenTxn(redoEvent.SCN, lm.txnCache.LowWatermarkSCN(redoEvent.TransactionID))

			if lm.cfg.LOBEnabled {
				// Replay deferred LOB_WRITEs (BASICFILE DISABLE STORAGE IN ROW) before
				// merging. At commit time, SELECT_LOB_LOCATOR has already claimed all
				// SecureFile LOB columns, so inferLOBLocator can identify the unclaimed
				// BASICFILE column by excluding columns that already have accumulators.
				if err := lm.replayDeferredLOBWrites(ctx, redoEvent.TransactionID); err != nil {
					return err
				}

				// Merge any accumulated LOB data into DML events before publishing.
				if state, ok := lm.lobStates[redoEvent.TransactionID]; ok {
					sqlredo.CoalesceRekeyedLOBs(state, txn.Events)
					unmerged := sqlredo.MergeLOBsIntoDMLEvents(state, txn.Events, lm.log)
					// After the merge, which can apply a trim to an earlier inline value.
					for _, acc := range state.Accumulators {
						if n, unapplied := acc.FirstUnappliedTrim(); unapplied {
							lm.log.Warnf("LOB_TRIM to non-zero length %d with no LOB_WRITE held for its first %[1]d bytes/chars of %s.%s.%s (txn=%s): assembled value may be incomplete", n, acc.Schema, acc.Table, acc.Column, redoEvent.TransactionID)
						}
					}
					// Synthesize UPDATE events for LOB accumulators that had no matching DML
					// event. This handles Oracle SecureFile out-of-row LOBs where Oracle does
					// not emit a DML UPDATE in LogMiner — only SELECT_LOB_LOCATOR + LOB_WRITE
					// + LOB_TRIM operations are recorded.
					//
					// The synthesized event is intentionally sparse: Data contains only the
					// LOB column(s) and OldValues contains only the PK columns extracted from
					// the SELECT_LOB_LOCATOR WHERE clause. Other row columns are not available
					// from redo alone. Carrying over values from a prior event in the same
					// transaction is not possible here: MergeLOBsIntoDMLEvents merges into any
					// matching INSERT (Pass 1) or PK-bearing UPDATE (Pass 2) before returning
					// an accumulator as unmerged, so by definition no full-row DML event for
					// this row exists in the transaction. Downstream consumers should treat a
					// sparse UPDATE (OldValues containing only PK columns) as a LOB-column-only
					// change with no information about other columns.
					for _, acc := range unmerged {
						assembled := acc.Assemble()
						if assembled == nil {
							continue
						}
						synthetic := &sqlredo.DMLEvent{
							Operation:     sqlredo.OpUpdate,
							Schema:        acc.Schema,
							Table:         acc.Table,
							Data:          map[string]any{acc.Column: assembled},
							OldValues:     acc.PKValues,
							TransactionID: redoEvent.TransactionID,
							Timestamp:     redoEvent.Timestamp,
							Username:      redoEvent.Username.String,
						}
						txn.Events = append(txn.Events, synthetic)
						lm.log.Debugf("LOB merge: synthesized UPDATE for %s.%s.%s (pks=%v, fragments=%d)", acc.Schema, acc.Table, acc.Column, acc.PKValues, len(acc.Fragments))
					}
				}
			}

			// Build a set of schema.table pairs that have an INSERT in this transaction.
			// Used below to detect and suppress Oracle-internal LOB-initialisation UPDATEs.
			insertTables := make(map[string]struct{})
			for _, ev := range txn.Events {
				if ev.Operation == sqlredo.OpInsert {
					insertTables[ev.Schema+"."+ev.Table] = struct{}{}
				}
			}

			// Tracks, per LOB-only UPDATE event, whether the pre-pass below actually
			// found a matching INSERT to merge its values into. Keyed by pointer
			// identity rather than schema.table: a table having *some* INSERT in the
			// transaction doesn't mean *this row's* INSERT was found, so suppression
			// must be decided per event, not per table.
			mergedIntoInsert := make(map[*sqlredo.DMLEvent]bool)

			if lm.cfg.LOBEnabled {
				// Pre-pass: for each LOB-only UPDATE that accompanies an INSERT in this transaction,
				// merge the actual LOB values into the INSERT before we start publishing.
				//
				// Oracle omits LOB columns from the INSERT SQL_REDO entirely and instead emits a
				// separate UPDATE whose SET clause carries the real LOB data. We must propagate
				// those values into the INSERT event before suppressing the UPDATE.
				//
				// The INSERT is found by row, which follows it through UPDATEs of its
				// other columns. The resolver is built lazily on the first such UPDATE.
				state := lm.lobStates[redoEvent.TransactionID]
				var rows *sqlredo.TxnRows
				for _, dmlEvent := range txn.Events {
					if dmlEvent.Operation != sqlredo.OpUpdate || !lm.isLOBOnlyEvent(dmlEvent) {
						continue
					}
					if _, hasInsert := insertTables[dmlEvent.Schema+"."+dmlEvent.Table]; !hasInsert {
						continue
					}
					if rows == nil {
						rows = sqlredo.ResolveRowsWith(state, txn.Events, lm.rowOptions())
					}
					// Drop inline values a later out-of-row write replaced.
					inlineData := dmlEvent.Data
					if state != nil {
						// The INSERT already holds the final value.
						if state.CoveredByInsert(dmlEvent) {
							mergedIntoInsert[dmlEvent] = true
							continue
						}
						inlineData = sqlredo.DropSupersededInlineLOBs(state, dmlEvent)
					}
					// A row the resolver knows is final: with no INSERT of its own
					// the UPDATE is published, not merged into another row's.
					merged, rowKnown := sqlredo.MergeFinalInlineLOBValuesByRow(rows, dmlEvent, inlineData, lm.log)
					if rowKnown {
						mergedIntoInsert[dmlEvent] = merged
						continue
					}
					mergedIntoInsert[dmlEvent] = sqlredo.MergeFinalInlineLOBValues(inlineData, dmlEvent.Schema, dmlEvent.Table, dmlEvent.OldValues, txn.Events, lm.log)
				}
			}

			txnFields := txnEventFields{
				scn:             replication.SCN(redoEvent.SCN),
				checkpointSCN:   replication.SCN(safeCheckpointSCN),
				commitTimestamp: redoEvent.Timestamp,
			}
			var rowSeqs rowSeqCounter
			for _, dmlEvent := range txn.Events {
				// Suppress Oracle-internal LOB-initialisation UPDATEs. With LOBEnabled,
				// only once confirmed merged: the table having some other row's INSERT
				// is not enough - if the pre-pass found no matching INSERT for THIS row,
				// the UPDATE is the only remaining record of its LOB data and must be
				// published rather than silently dropped. Without LOBEnabled, no merge
				// is ever attempted (mergedIntoInsert stays empty), so this instead
				// falls back to the table-level check: the LOB values are being
				// discarded either way, so there is no per-row content to lose.
				suppress := dmlEvent.Operation == sqlredo.OpUpdate && lm.isLOBOnlyEvent(dmlEvent)
				if suppress {
					if lm.cfg.LOBEnabled {
						suppress = mergedIntoInsert[dmlEvent]
					} else {
						_, suppress = insertTables[dmlEvent.Schema+"."+dmlEvent.Table]
					}
				}
				if suppress {
					lm.log.Debugf("suppressing LOB-only UPDATE for %s.%s", dmlEvent.Schema, dmlEvent.Table)
					continue
				}
				msg := toMessageEvent(dmlEvent, txnFields, rowSeqs.next(dmlEvent))
				if err := lm.publisher.Publish(ctx, msg); err != nil {
					return fmt.Errorf("publishing event with SCN '%d': %w", redoEvent.SCN, err)
				}
				lm.publishLagMetric.Timing(time.Since(redoEvent.Timestamp).Nanoseconds())
			}

			if err := lm.txnCache.CommitTransaction(ctx, redoEvent.TransactionID); err != nil {
				return fmt.Errorf("committing transaction %s: %w", redoEvent.TransactionID, err)
			}
		}

		// Always clean up lobStates on commit, including for transactions discarded by
		// the cache (GetTransaction returns nil when MaxTransactionEvents is exceeded).
		// Without this, LOB events that bypass the cache continue to accumulate in
		// lobStates and are never freed.
		if lm.cfg.LOBEnabled {
			delete(lm.lobStates, redoEvent.TransactionID)
			if pending := lm.pendingLOBWrites[redoEvent.TransactionID]; len(pending) > 0 {
				for _, p := range pending {
					lm.log.Warnf("Dropping deferred LOB_WRITE on commit: txn=%s scn=%d schema=%s table=%s sql=%.200s",
						redoEvent.TransactionID, p.SCN, p.SchemaName.String, p.TableName.String, p.SQLRedo.String)
				}
				delete(lm.pendingLOBWrites, redoEvent.TransactionID)
			}
		}
		// Transactions are replayed with lob_enabled off too.
		lm.endTxn(redoEvent.TransactionID)

	case sqlredo.OpRollback:
		// Discard all buffered events for this transaction
		if lm.cfg.LOBEnabled {
			delete(lm.lobStates, redoEvent.TransactionID)
			delete(lm.pendingLOBWrites, redoEvent.TransactionID)
		}
		lm.endTxn(redoEvent.TransactionID)
		if err := lm.txnCache.RollbackTransaction(ctx, redoEvent.TransactionID); err != nil {
			return fmt.Errorf("rolling back transaction %s: %w", redoEvent.TransactionID, err)
		}
	}

	return nil
}

func (lm *LogMiner) loadLOBColumnTypes(ctx context.Context) (resErr error) {
	lm.lobColTypes = make(map[string]string)
	if len(lm.tables) == 0 {
		return nil
	}

	// ALL_TAB_COLUMNS must run in PDB context in CDB mode — the LogMiner conn is
	// pinned to CDB$ROOT where PDB tables are not visible via ALL_TAB_COLUMNS.
	// Use a separate connection and switch context if needed.
	catalogConn, err := lm.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquiring connection for LOB column discovery: %w", err)
	}
	defer func() {
		if err := catalogConn.Close(); err != nil && resErr == nil {
			resErr = fmt.Errorf("closing catalog connection: %w", err)
		}
	}()

	if lm.cfg.PDBName != "" {
		// can't use parameterized queries here but we've validated on input.
		if _, err := catalogConn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+lm.cfg.PDBName); err != nil {
			return fmt.Errorf("switching session to PDB %s for LOB column discovery: %w", lm.cfg.PDBName, err)
		}
		defer func() {
			if _, err := catalogConn.ExecContext(context.Background(), "ALTER SESSION SET CONTAINER = CDB$ROOT"); err != nil && resErr == nil {
				resErr = fmt.Errorf("switching session back to root container: %w", err)
			}
		}()
	}

	var (
		qb     strings.Builder
		qbArgs []any
	)
	qb.WriteString(`SELECT OWNER, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS WHERE DATA_TYPE IN ('CLOB', 'BLOB', 'NCLOB') AND (`)
	for i, t := range lm.tables {
		if i > 0 {
			qb.WriteString(" OR ")
		}
		fmt.Fprintf(&qb, "(OWNER = '%s' AND TABLE_NAME = '%s')",
			strings.ReplaceAll(strings.ToUpper(t.Schema), "'", "''"),
			strings.ReplaceAll(strings.ToUpper(t.Name), "'", "''"))
	}
	qb.WriteString(")")

	rows, err := catalogConn.QueryContext(ctx, qb.String(), qbArgs...)
	if err != nil {
		return fmt.Errorf("querying LOB column types: %w", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			lm.log.Errorf("closing rows: %v", err)
		}
	}()

	for rows.Next() {
		var owner, tableName, columnName, dataType string
		if err := rows.Scan(&owner, &tableName, &columnName, &dataType); err != nil {
			return fmt.Errorf("scanning LOB column type row: %w", err)
		}
		// example: "TESTDB.PRODUCTS.DESCRIPTION" : "CLOB"
		k := fmt.Sprintf("%s.%s.%s", owner, tableName, columnName)
		lm.lobColTypes[k] = dataType
	}

	return rows.Err()
}

// replayDeferredLOBWrites replays LOB_WRITE events that were buffered because
// their INSERT had not yet arrived. Called after each DML event is added to the
// transaction cache so that inferLOBLocator can now find the INSERT.
func (lm *LogMiner) replayDeferredLOBWrites(ctx context.Context, txnID sqlredo.TransactionID) error {
	pending := lm.pendingLOBWrites[txnID]
	if len(pending) == 0 {
		return nil
	}
	lm.log.Debugf("replayDeferredLOBWrites: replaying %d LOB_WRITE(s) for txn %s", len(pending), txnID)
	// Clear before replaying so re-buffering during the loop appends to a fresh slice.
	delete(lm.pendingLOBWrites, txnID)
	// Clear ActiveKey so inferLOBLocator is invoked for the first deferred write.
	// The prior SELECT_LOB_LOCATOR may have left ActiveKey pointing at a SecureFile
	// column; without this reset, deferred LOB_WRITEs would land on that column
	// instead of the unclaimed BASICFILE out-of-row column.
	if state, ok := lm.lobStates[txnID]; ok {
		state.ActiveKey = nil
	}
	for _, ev := range pending {
		if err := lm.processRedoEvent(ctx, ev); err != nil {
			return err
		}
	}
	if reDeferred := len(lm.pendingLOBWrites[txnID]); reDeferred > 0 {
		lm.log.Warnf("replayDeferredLOBWrites: %d LOB_WRITE(s) re-deferred after replay for txn %s — inferLOBLocator still failing", reDeferred, txnID)
	}
	return nil
}

// SetColumnLogging tells the reader which tables have ALL COLUMNS supplemental
// logging, which lets the row resolver skip its lookups by subset for them. The
// logging was read once at startup and is not refreshed, so a table altered
// while the connector runs keeps the mode it was found in until a restart. It
// must be called before streaming starts. Without it every table is treated as
// key-only.
func (lm *LogMiner) SetColumnLogging(logging replication.ColumnLogging) {
	lm.columnLogging = logging
}

func (lm *LogMiner) rowOptions() sqlredo.RowOptions {
	if lm.columnLogging.IsZero() {
		return sqlredo.RowOptions{}
	}
	return sqlredo.RowOptions{AllColumns: lm.columnLogging.AllColumns}
}

func (lm *LogMiner) getOrCreateLOBState(txnID sqlredo.TransactionID) *sqlredo.TxnLOBState {
	if state, ok := lm.lobStates[txnID]; ok {
		return state
	}

	s := sqlredo.NewTxnLOBState()
	s.SetRowOptions(lm.rowOptions())
	lm.lobStates[txnID] = s
	return s
}

// isLOBOnlyEvent reports whether every column in ev.Data is a known LOB column.
// This identifies Oracle's internal LOB-initialisation UPDATE events, which carry
// only LOB column values and should be suppressed when a matching INSERT already
// exists in the same transaction.
func (lm *LogMiner) isLOBOnlyEvent(ev *sqlredo.DMLEvent) bool {
	if len(ev.Data) == 0 {
		return false
	}
	for col := range ev.Data {
		key := strings.ToUpper(ev.Schema + "." + ev.Table + "." + col)
		if _, exists := lm.lobColTypes[key]; !exists {
			return false
		}
	}
	return true
}

// warnLobWhere logs a partially parsed WHERE clause of a LOB locator. Its row
// is then identified by fewer columns than Oracle used, which can stop it
// matching its DML event.
func (lm *LogMiner) warnLobWhere(info *sqlredo.LobLocatorInfo, ev *sqlredo.RedoEvent) {
	if info.WhereErr == nil {
		return
	}
	lm.log.Warnf("Partially parsed WHERE clause of LOB locator for %s.%s.%s (scn=%d, txn=%s, keys=%d): %v\nSQL: %.500s",
		info.Schema, info.Table, info.Column, ev.SCN, ev.TransactionID, len(info.PKValues), info.WhereErr, ev.SQLRedo.String)
}

// inferLOBLocator attempts to create a LOB locator for a LOB_WRITE event that
// arrived without a preceding SELECT_LOB_LOCATOR. This happens with BASICFILE
// out-of-line LOBs where Oracle does not emit locator events in LogMiner.
//
// The method searches backward through the transaction's buffered DML events for
// a LOB-only UPDATE or INSERT that can act as an anchor for the LOB data.
// Returns true if a locator was successfully created.
func (lm *LogMiner) inferLOBLocator(ctx context.Context, event *sqlredo.RedoEvent) bool {
	if !event.SchemaName.Valid || !event.TableName.Valid {
		return false
	}
	schema := event.SchemaName.String
	table := event.TableName.String
	if schema == "" || table == "" {
		return false
	}

	txn, err := lm.orderedTransaction(ctx, event.TransactionID)
	if err != nil {
		lm.log.Errorf("Failed to get transaction %s for LOB locator inference: %v", event.TransactionID, err)
		return false
	}
	if txn == nil {
		lm.log.Debugf("inferLOBLocator: txn %s not in cache (scn=%d, schema=%s, table=%s) — no DML events yet",
			event.TransactionID, event.SCN, schema, table)
		return false
	}

	prefix := strings.ToUpper(schema + "." + table + ".")

	// claimedCols holds LOB column names that already have an accumulator for this
	// schema.table, regardless of PKString. At commit time these are columns
	// claimed by SELECT_LOB_LOCATOR.
	var (
		claimedCols           = make(map[string]struct{})
		emptyClaimedKeys      = make(map[string]sqlredo.LobKey)
		claimedFragmentCounts = make(map[string]int)
	)
	if existingState := lm.lobStates[event.TransactionID]; existingState != nil {
		for k, acc := range existingState.Accumulators {
			if k.Schema == schema && k.Table == table {
				claimedCols[k.Column] = struct{}{}
				claimedFragmentCounts[k.Column] = len(acc.Fragments)
				if len(acc.Fragments) == 0 {
					emptyClaimedKeys[k.Column] = k
				}
			}
		}
	}
	{
		claimed := make([]string, 0, len(claimedCols))
		for c, n := range claimedFragmentCounts {
			claimed = append(claimed, fmt.Sprintf("%s(%d)", c, n))
		}
		empty := make([]string, 0, len(emptyClaimedKeys))
		for c := range emptyClaimedKeys {
			empty = append(empty, c)
		}
		lm.log.Debugf("inferLOBLocator: claimedCols=%v emptyClaimedKeys=%v (txn=%s, scn=%d, table=%s.%s)",
			claimed, empty, event.TransactionID, event.SCN, schema, table)
	}

	for _, ev := range slices.Backward(txn.Events) {

		if ev.Schema != schema || ev.Table != table {
			continue
		}

		var pkValues map[string]any
		switch {
		case ev.Operation == sqlredo.OpUpdate && lm.isLOBOnlyEvent(ev):
			pkValues = ev.OldValues
		case ev.Operation == sqlredo.OpInsert:
			// Use the INSERT's non-LOB columns as the PK identifier so that
			// MergeLOBsIntoDMLEvents can still match this INSERT after one of
			// its LOB columns has been overwritten with the assembled value
			// (important when an INSERT has multiple out-of-line LOBs).
			pkValues = make(map[string]any, len(ev.Data))
			for col, val := range ev.Data {
				if _, isLOB := lm.lobColTypes[prefix+strings.ToUpper(col)]; isLOB {
					continue
				}
				pkValues[col] = val
			}
		default:
			continue
		}

		pkString := sqlredo.FormatPKString(pkValues)
		{
			evDataCols := make([]string, 0, len(ev.Data))
			for c := range ev.Data {
				evDataCols = append(evDataCols, c)
			}
			lm.log.Debugf("inferLOBLocator: examining event op=%s nDataCols=%d dataCols=%v (txn=%s, scn=%d)",
				ev.Operation, len(ev.Data), evDataCols, event.TransactionID, event.SCN)
		}

		// Candidate LOB columns are those:
		//   - not already claimed by SELECT_LOB_LOCATOR (tracked in claimedCols)
		//   - absent from ev.Data: INSERT omits BASICFILE OOR columns; LOB-only UPDATE
		//     omits them from its SET clause (they never appear there for BASICFILE OOR)
		//   - present with nil (Oracle writes NULL in INSERT SQL_REDO for out-of-row LOBs)
		//   - present with an empty []byte (EMPTY_CLOB()/EMPTY_BLOB() placeholder)
		for k, lobType := range lm.lobColTypes {
			if !strings.HasPrefix(k, prefix) {
				continue
			}
			col := k[len(prefix):]
			// Skip columns already claimed by SELECT_LOB_LOCATOR, unless the
			// accumulator has no fragments yet — meaning SELECT_LOB_LOCATOR arrived
			// after INSERT but the LOB_WRITE events arrived before INSERT and are
			// sitting in the deferred queue. Route them to the existing accumulator.
			if _, claimed := claimedCols[col]; claimed {
				if existingKey, hasEmptyAcc := emptyClaimedKeys[col]; hasEmptyAcc {
					state := lm.getOrCreateLOBState(event.TransactionID)
					state.ActiveKey = &existingKey
					lm.log.Debugf("Inferred LOB locator for %s.%s.%s from empty SELECT_LOB_LOCATOR accumulator (txn=%s)",
						schema, table, col, event.TransactionID)
					return true
				}
				lm.log.Debugf("inferLOBLocator: skip %s.%s.%s — claimed with %d fragment(s) (txn=%s)",
					schema, table, col, claimedFragmentCounts[col], event.TransactionID)
				continue
			}
			val, present := ev.Data[col]
			switch {
			case present:
				// nil means Oracle wrote NULL in INSERT SQL_REDO for this LOB column
				// (BASICFILE DISABLE STORAGE IN ROW). Treat it as a valid candidate.
				if val != nil {
					if b, ok := val.([]byte); !ok || len(b) != 0 {
						lm.log.Debugf("inferLOBLocator: skip %s.%s.%s — INSERT value type=%T val=%.40v (txn=%s)",
							schema, table, col, val, val, event.TransactionID)
						continue
					}
				}
			case ev.Operation != sqlredo.OpInsert:
				// Column absent from a LOB-only UPDATE.
			}

			lm.log.Debugf("inferLOBLocator: CANDIDATE %s.%s.%s present=%v val=%T (txn=%s)",
				schema, table, col, present, val, event.TransactionID)

			key := sqlredo.LobKey{
				Schema:   schema,
				Table:    table,
				Column:   col,
				PKString: pkString,
			}

			// Defer state creation until we have a match to avoid leaking
			// empty TxnLOBState entries when inference fails.
			state := lm.getOrCreateLOBState(event.TransactionID)
			if _, exists := state.Accumulators[key]; exists {
				lm.log.Debugf("inferLOBLocator: skip %s.%s.%s — accumulator already exists for pkString=%q (txn=%s)",
					schema, table, col, pkString, event.TransactionID)
				continue
			}

			state.Accumulators[key] = &sqlredo.LobAccumulator{
				Schema:   schema,
				Table:    table,
				Column:   col,
				PKValues: pkValues,
				IsBinary: lobType == "BLOB",
			}
			state.ActiveKey = &key

			lm.log.Debugf("Inferred LOB locator for %s.%s.%s from %s (txn=%s)",
				schema, table, col, ev.Operation, event.TransactionID)
			return true
		}
	}

	// Log why inference failed: how many events we searched and how many LOB columns we know about.
	var eventsForTable int
	for _, ev := range txn.Events {
		if ev.Schema == schema && ev.Table == table {
			eventsForTable++
		}
	}
	var knownLOBCols []string
	for k := range lm.lobColTypes {
		if strings.HasPrefix(k, prefix) {
			knownLOBCols = append(knownLOBCols, k)
		}
	}
	lm.log.Debugf("inferLOBLocator: no match for %s.%s (txn=%s, scn=%d): txnEvents=%d, eventsForTable=%d, knownLOBCols=%v",
		schema, table, event.TransactionID, event.SCN, len(txn.Events), eventsForTable, knownLOBCols)
	return false
}

// queryLogMinerContents streams the rows in (startSCN, endSCN] to processEvent.
// lastSCN is the SCN of the last event processed, and is returned alongside
// any error so a caller can resume from where the query stopped. selectedFileCount
// is only used for logging, under WindowStrategyRedoVolume.
func (lm *LogMiner) queryLogMinerContents(ctx context.Context, conn *sql.Conn, startSCN, endSCN uint64, selectedFileCount int, processEvent func(context.Context, *sqlredo.RedoEvent) error) (lastSCN uint64, err error) {
	if len(lm.tables) == 0 {
		return lastSCN, nil
	}

	// Use the pre-built query from initialization
	switch lm.cfg.WindowStrategy {
	case WindowStrategyRedoVolume:
		lm.log.Debugf("Executing LogMiner query with SCN range (scn=%d to %d, redo_volume budget=%d x %d bytes per thread, %d files selected)",
			startSCN, endSCN, lm.redoVolume.selector.count, lm.redoVolume.maxRedoLogSizeInBytes, selectedFileCount)
	default:
		lm.log.Debugf("Executing LogMiner query with SCN range (scn=%d to %d with window %d)", startSCN, endSCN, lm.windowSize)
	}

	stmt, queryArgs := lm.contentStmt, []any{startSCN, endSCN}
	if replay := lm.lobReplay; replay != nil {
		// The statement text changes only with the padded size of the replay set.
		if pred, xidArgs, ok := replay.queryFilter(); ok {
			query := strings.Replace(lm.logMinerQuery, logMinerRangeClause, logMinerRangeClause+pred, 1)
			replayStmt, err := conn.PrepareContext(ctx, query)
			if err != nil {
				return lastSCN, fmt.Errorf("preparing logminer replay query: %w", err)
			}
			defer replayStmt.Close()
			stmt, queryArgs = replayStmt, append(append(queryArgs, replay.processedSCN), xidArgs...)
		} else {
			lm.log.Debugf("Replay set of %d transaction(s) can't be sent as a transaction filter (unparseable ID or over %d), querying without one", len(replay.txns), maxReplayTxnFilter)
		}
	}
	if stmt == nil {
		var err error
		if stmt, err = conn.PrepareContext(ctx, lm.logMinerQuery); err != nil {
			return lastSCN, fmt.Errorf("preparing logminer contents query: %w", err)
		}
		lm.contentStmt = stmt
	}
	queryStart := time.Now()
	// Cancelled on return so a failing consumer stops the reader, including a
	// fetch blocked on the network.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	rows, err := stmt.QueryContext(ctx, queryArgs...) //nolint:rowserrcheck
	if err != nil {
		return lastSCN, fmt.Errorf("querying logminer: %w", lm.windowTimeout(err, endSCN))
	}

	// The reader owns rows and closes it before closing batches, so once
	// batches is drained or closed the cursor is released.
	var (
		batches = make(chan []*sqlredo.RedoEvent, readAheadBatches(lm.cfg.PrefetchRows))
		readErr error
	)
	go func() {
		defer close(batches)
		defer rows.Close()
		readErr = lm.readLogMinerRows(ctx, rows, batches, queryStart, startSCN, endSCN)
	}()
	// On an early return, stop the reader and wait until it has closed rows.
	defer func() {
		cancel()
		for range batches {
		}
	}()

	for batch := range batches {
		for _, event := range batch {
			if err := processEvent(ctx, event); err != nil {
				return lastSCN, fmt.Errorf("processing redo event: %w", err)
			}
			lastSCN = event.SCN
		}
	}

	// batches is closed, so the reader has finished writing readErr.
	if readErr != nil {
		return lastSCN, fmt.Errorf("reading rows from logminer: %w", lm.windowTimeout(readErr, endSCN))
	}

	return lastSCN, nil
}

const (
	// logMinerReadBatchSize is the number of rows (including CSF fragments)
	// read per channel send. It bounds a batch to ~2 MB of SQL_REDO (4000
	// bytes per row) and keeps channel overhead negligible.
	logMinerReadBatchSize = 500
	// logMinerReadAheadBatches is the minimum read-ahead (2000 rows).
	logMinerReadAheadBatches = 4
)

// readAheadBatches returns the read-ahead channel capacity, large enough to
// buffer one whole fetch so the next round trip overlaps with processing.
func readAheadBatches(prefetchRows int) int {
	fetchBatches := (prefetchRows + logMinerReadBatchSize - 1) / logMinerReadBatchSize
	return max(logMinerReadAheadBatches, fetchBatches)
}

// readLogMinerRows sends rows to batches as complete events, joining CSF
// fragments. On error, it sends the complete events read so far.
func (lm *LogMiner) readLogMinerRows(ctx context.Context, rows *sql.Rows, batches chan<- []*sqlredo.RedoEvent, queryStart time.Time, startSCN, endSCN uint64) error {
	var (
		rowsInBatch int // rows read for batch, including CSF fragments
		firstRow    = true
		pending     *sqlredo.RedoEvent // accumulates CSF continuation fragments

		batch = make([]*sqlredo.RedoEvent, 0, logMinerReadBatchSize)
		flush = func() error {
			if len(batch) == 0 {
				return nil
			}
			select {
			case batches <- batch:
				batch = make([]*sqlredo.RedoEvent, 0, logMinerReadBatchSize)
				rowsInBatch = 0
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		emit = func(ev *sqlredo.RedoEvent) error {
			batch = append(batch, ev)
			if rowsInBatch < logMinerReadBatchSize {
				return nil
			}
			return flush()
		}
	)

	for rows.Next() {
		if firstRow {
			elapsed := time.Since(queryStart)
			lm.timeToFirstRowMetric.Timing(elapsed.Nanoseconds())
			lm.log.Debugf("LogMiner query returned first row after %s (scn=%d to %d)", elapsed, startSCN, endSCN)
			firstRow = false
		}
		event := &sqlredo.RedoEvent{}
		var (
			commitSCN sql.NullInt64 // COMMIT_SCN can be NULL for uncommitted transactions
			csf       int64         // Continuation SQL Flag: 1 = more SQL in next row, 0 = complete
		)

		if err := rows.Scan(
			&event.SCN,
			&event.SQLRedo,
			&event.Operation,
			&event.TableName,
			&event.SchemaName,
			&event.Timestamp,
			&event.TransactionID,
			&commitSCN,
			&csf,
			&event.Username,
			&event.RSID,
			&event.SSN,
		); err != nil {
			if ferr := flush(); ferr != nil {
				return ferr
			}
			return err
		}
		event.Timestamp = wallClockIn(event.Timestamp, lm.dbZone.zone)
		rowsInBatch++

		// CSF (Continuation SQL Flag): Oracle splits long SQL across multiple rows.
		// Rows with CSF=1 are continuation fragments; CSF=0 is the final (or only) row.
		// Concatenate all fragments before emitting the event.
		// All fragments of one change share the same RS_ID and SSN, so the first
		// fragment (kept as the carrier below) identifies the record.
		if pending != nil {
			// Append this fragment's SQL to the accumulated SQL.
			if event.SQLRedo.Valid {
				pending.SQLRedo.String += event.SQLRedo.String
			}
			if csf == 0 {
				// Final fragment — emit the accumulated event. The first
				// fragment's SCN, so a retry re-reads the whole statement.
				if err := emit(pending); err != nil {
					return err
				}
				pending = nil
			}
			// If csf == 1, continue accumulating.
			continue
		}

		if csf == 1 {
			// Start accumulating a multi-part SQL.
			pending = event
			continue
		}

		if err := emit(event); err != nil {
			return fmt.Errorf("emitting redo events: %w", err)
		}
	}

	if err := rows.Err(); err != nil {
		// Drop any incomplete pending statement; flush what is complete.
		if ferr := flush(); ferr != nil {
			return fmt.Errorf("flushing redo events: %w", ferr)
		}
		return err
	}

	// Emit any incomplete pending event (shouldn't happen in practice).
	if pending != nil {
		lm.log.Warnf("Incomplete CSF SQL sequence at end of result set (scn=%d, op=%s, txn=%s)", pending.SCN, pending.Operation, pending.TransactionID)
		if err := emit(pending); err != nil {
			return fmt.Errorf("emitting pending redo events: %w", err)
		}
	}
	if err := flush(); err != nil {
		return fmt.Errorf("flushing redo events: %w", err)
	}
	// capture timings if 0 rows
	if firstRow {
		elapsed := time.Since(queryStart)
		lm.timeToFirstRowMetric.Timing(elapsed.Nanoseconds())
		lm.log.Debugf("LogMiner query returned no rows after %s (scn=%d to %d)", elapsed, startSCN, endSCN)
	}
	return nil
}

const (
	// logStatusArchived is the Status value GetLogsBySCNRange hardcodes for
	// every archive log record (see the query below). Oracle's V$LOG.STATUS
	// values (CURRENT/ACTIVE/INACTIVE/...) never take this value, so it
	// reliably distinguishes a fully-archived, immutable copy from an online
	// (still mutable) one, without depending on the Type/IsCurrent fields.
	logStatusArchived = "ARCHIVED"
	logStatusCurrent  = "CURRENT"
)

// LogFile represents a redo or archive log file
type LogFile struct {
	FileName  string
	FirstSCN  uint64
	NextSCN   uint64
	Sequence  int64
	Type      string // "ONLINE" or "ARCHIVED"
	IsCurrent bool
	Thread    int
	Status    string
	// SizeBytes is the file's on-disk size, budgeted by redo_volume
	// instead of a flat file count (see logFileSelector).
	SizeBytes uint64
}

// IsOpenCurrent reports whether this is the single open current redo log
// (see logStatusCurrent) - the only file whose NextSCN keeps advancing.
// Unlike IsCurrent, it is false for ACTIVE/INACTIVE logs that have already
// switched away.
func (lf *LogFile) IsOpenCurrent() bool {
	return lf.Status == logStatusCurrent
}

// IsArchived reports whether this is a fully-archived, immutable log copy,
// as opposed to an online one (CURRENT, ACTIVE, or INACTIVE) that Oracle
// could still be writing to or hasn't archived yet.
func (lf *LogFile) IsArchived() bool {
	return lf.Status == logStatusArchived
}

// LogFileCollector finds relevant log files to mine
type LogFileCollector struct {
	stmt *sql.Stmt
}

// NewLogFileCollector creates a new *LogFileCollector which is responsible for
// discovering the relevant log files to mine.
func NewLogFileCollector() *LogFileCollector {
	return &LogFileCollector{}
}

// GetLogsBySCNRange collects log files whose SCN range overlaps [startSCN, endSCN].
func (c *LogFileCollector) GetLogsBySCNRange(ctx context.Context, conn *sql.Conn, startSCN, endSCN uint64) ([]*LogFile, error) {
	query := `
		SELECT FILE_NAME, FIRST_CHANGE, NEXT_CHANGE, SEQ, TYPE, THREAD, STATUS, BYTES
		FROM (

			-- Online redo logs that overlap [startSCN, endSCN]
			SELECT
				MIN(F.MEMBER) AS FILE_NAME,
				L.FIRST_CHANGE# FIRST_CHANGE,
				L.NEXT_CHANGE# NEXT_CHANGE,
				L.SEQUENCE# AS SEQ,
				'ONLINE' AS TYPE,
				L.THREAD# AS THREAD,
				L.STATUS AS STATUS,
				L.BYTES AS BYTES
			FROM V$LOGFILE F, V$LOG L
			WHERE (L.STATUS = 'CURRENT' OR L.NEXT_CHANGE# >= :1)
			AND L.FIRST_CHANGE# <= :2
			AND F.GROUP# = L.GROUP#
			GROUP BY L.FIRST_CHANGE#, L.NEXT_CHANGE#, L.SEQUENCE#, L.THREAD#, L.STATUS, L.BYTES

			UNION

			-- Archive logs that overlap [startSCN, endSCN]
			SELECT
				A.NAME AS FILE_NAME,
				A.FIRST_CHANGE# FIRST_CHANGE,
				A.NEXT_CHANGE# NEXT_CHANGE,
				A.SEQUENCE# AS SEQ,
				'ARCHIVED' AS TYPE,
				A.THREAD# AS THREAD,
				'ARCHIVED' AS STATUS,
				A.BLOCKS * A.BLOCK_SIZE AS BYTES
			FROM V$ARCHIVED_LOG A, V$DATABASE D
			WHERE A.NAME IS NOT NULL
			AND A.ARCHIVED = 'YES'
			AND A.STATUS = 'A'
			AND A.NEXT_CHANGE# >= :1
			AND A.FIRST_CHANGE# <= :2
			AND A.RESETLOGS_CHANGE# = D.RESETLOGS_CHANGE#
			AND A.RESETLOGS_TIME = D.RESETLOGS_TIME
			AND A.DEST_ID IN (
				SELECT DEST_ID
				FROM V$ARCHIVE_DEST_STATUS
				WHERE STATUS='VALID' AND TYPE='LOCAL' AND ROWNUM=1
			)
		)
		ORDER BY SEQ`

	if c.stmt == nil {
		stmt, err := conn.PrepareContext(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("preparing logs by SCN range query: %w", err)
		}
		c.stmt = stmt
	}

	rows, err := c.stmt.QueryContext(ctx, startSCN, endSCN)
	if err != nil {
		return nil, fmt.Errorf("querying logs overlapping SCN range [%d, %d]: %w", startSCN, endSCN, err)
	}
	defer rows.Close()

	var archived, online []*LogFile
	for rows.Next() {
		lf := &LogFile{}
		if err := rows.Scan(&lf.FileName, &lf.FirstSCN, &lf.NextSCN, &lf.Sequence, &lf.Type, &lf.Thread, &lf.Status, &lf.SizeBytes); err != nil {
			return nil, fmt.Errorf("scanning logs row: %w", err)
		}
		lf.IsCurrent = lf.Type == "ONLINE"
		if lf.IsCurrent {
			online = append(online, lf)
		} else {
			archived = append(archived, lf)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return deduplicateLogs(archived, online), nil
}

// Close releases the prepared GetLogsBySCNRange statement, if any.
func (c *LogFileCollector) Close() error {
	var errs []error
	if c.stmt != nil {
		if err := c.stmt.Close(); err != nil {
			errs = append(errs, err)
		}
		c.stmt = nil
	}
	return errors.Join(errs...)
}

// deduplicateLogs merges archive and online log lists, preferring the archive
// copy when the same (thread, sequence) exists in both (archived logs guarantee
// completeness where as online logs are still being written to). This prevents
// ORA-01289 when V$ARCHIVED_LOG contains multiple registrations of the same
// physical file, or when a sequence appears in both V$LOG and V$ARCHIVED_LOG.
func deduplicateLogs(archived, online []*LogFile) []*LogFile {
	type logKey struct {
		thread   int
		sequence int64
	}

	archivedKeys := make(map[logKey]struct{}, len(archived))
	for _, f := range archived {
		archivedKeys[logKey{f.Thread, f.Sequence}] = struct{}{}
	}

	out := make([]*LogFile, 0, len(archived)+len(online))
	out = append(out, archived...)
	for _, f := range online {
		if _, covered := archivedKeys[logKey{f.Thread, f.Sequence}]; !covered {
			out = append(out, f)
		}
	}
	return out
}

// prepareLogsAndStartSession collects redo/archive logs for the given SCN range and
// starts (or restarts) a LogMiner session with explicit SCN bounds. Files are only reloaded
// (via ADD_LOGFILE) when the required set of logs that contain SCN range changes - so the session is kept
// open across consecutive windows that cover the same log files.
func (lm *LogMiner) prepareLogsAndStartSession(ctx context.Context, conn *sql.Conn, startSCN, endSCN uint64, preSelected []*LogFile) error {
	logFiles := preSelected
	if logFiles == nil {
		var err error
		if logFiles, err = lm.logCollector.GetLogsBySCNRange(ctx, conn, startSCN, endSCN); err != nil {
			return fmt.Errorf("collecting redo logs for logminer: %w", err)
		}
	}
	types := make([]string, len(logFiles))
	for i, f := range logFiles {
		types[i] = f.Type
	}
	// On databases where redo log switches are infrequent, a LogMiner session can stay
	// open for hours, accumulating server-side PGA (notably around online catalog
	// dictionary lookups) until Oracle kills it outright with ORA-04036.
	sessionExpired := lm.sessionMgr.IsExpired(lm.cfg.MaxSessionAge)
	if sessionExpired {
		lm.log.Debugf("LogMiner session has been open for %s, exceeding max_session_age of %s — forcing restart to release accumulated session memory",
			lm.sessionMgr.Age(), lm.cfg.MaxSessionAge)
	}

	if lm.sessionMgr.logFilesChanged(logFiles) || sessionExpired {
		// Log files have changed (first start or log switch), or the session has exceeded
		// its maximum age — full reload required.
		if lm.sessionMgr.IsActive() {
			if err := lm.sessionMgr.EndSession(ctx, conn); err != nil {
				lm.log.Errorf("Failed to end existing LogMiner session: %v", err)
			}
		}
		if err := lm.sessionMgr.AddLogFile(ctx, conn, logFiles); err != nil {
			return fmt.Errorf("loading %d log files into logminer: %w", len(logFiles), err)
		}
	}

	if err := lm.sessionMgr.StartSession(ctx, conn, startSCN, endSCN, false); err != nil {
		return fmt.Errorf("starting logminer session: %w", err)
	}

	lm.log.Debugf("Started LogMiner session from SCN %d to SCN %d", startSCN, endSCN)

	return nil
}

// rowSeqCounter assigns RowSeq to the events of one transaction.
//
// Oracle says (RS_ID, SSN) identifies one row change. That is not true for a
// bulk DELETE: Oracle writes up to 255 rows into one redo record, and every row
// gets the same RS_ID and SSN. RowSeq numbers those rows from 0 so that
// (RS_ID, SSN, RowSeq) is unique again.
//
// LogMiner returns the rows of one redo record next to each other, so the
// counter only has to remember the previous (RS_ID, SSN) and restart at 0 when
// it changes. The zero value is ready to use.
type rowSeqCounter struct {
	rsID string
	ssn  int64
	seq  int
}

// next returns the RowSeq of ev. Call it for every published event of the
// transaction, in redo order. An event without RS_ID belongs to no redo record,
// so it gets 0 and does not change the counter.
func (c *rowSeqCounter) next(ev *sqlredo.DMLEvent) int {
	if ev.RSID == "" {
		return 0
	}
	if ev.RSID != c.rsID || ev.SSN != c.ssn {
		c.rsID, c.ssn, c.seq = ev.RSID, ev.SSN, 0
	} else {
		c.seq++
	}
	return c.seq
}

// txnEventFields holds the MessageEvent fields that are the same for every
// event of one committed transaction. processRedoEvent builds it once per
// COMMIT, and toMessageEvent copies it into each published event.
type txnEventFields struct {
	// scn is the SCN of the COMMIT redo row. It is the scn metadata of each
	// event of the transaction.
	scn replication.SCN

	// checkpointSCN is the SCN to checkpoint after the events of this
	// transaction are acked. It is the checkpoint_scn metadata.
	//
	// It is scn when no other transaction is open. Otherwise it is one below the
	// start SCN of the oldest open transaction, so a restart reads that
	// transaction again. TransactionCache.LowWatermarkSCN tells which open
	// transactions count.
	checkpointSCN replication.SCN

	// commitTimestamp is the time of the COMMIT redo row
	// (V$LOGMNR_CONTENTS.TIMESTAMP, not COMMIT_TIMESTAMP). It is the
	// commit_ts_ms metadata.
	commitTimestamp time.Time
}

func toMessageEvent(dml *sqlredo.DMLEvent, txnFields txnEventFields, rowSeq int) *replication.MessageEvent {
	var data map[string]any
	switch dml.Operation {
	case sqlredo.OpDelete:
		// column values are parsed into OldValues, not Data.
		data = dml.OldValues
	case sqlredo.OpUpdate:
		// merge new values onto old value for a current view that includes the PK
		data = make(map[string]any, len(dml.OldValues))
		maps.Copy(data, dml.OldValues)
		maps.Copy(data, dml.Data)
	default:
		data = dml.Data
	}

	m := &replication.MessageEvent{
		SCN:             txnFields.scn,
		CheckpointSCN:   txnFields.checkpointSCN,
		Schema:          dml.Schema,
		Table:           dml.Table,
		Data:            data,
		Timestamp:       dml.Timestamp,
		TransactionID:   dml.TransactionID.String(),
		CommitTimestamp: txnFields.commitTimestamp,
		Username:        dml.Username,
		RSID:            dml.RSID,
		SSN:             dml.SSN,
		RowSeq:          rowSeq,
	}

	switch dml.Operation {
	case sqlredo.OpInsert:
		m.Operation = replication.MessageOperationInsert
	case sqlredo.OpUpdate:
		m.Operation = replication.MessageOperationUpdate
	case sqlredo.OpDelete:
		m.Operation = replication.MessageOperationDelete
	}

	return m
}

func deferMiningCycle(currentSCN, dbCurrentSCN uint64, minWindowSize int) bool {
	// check to see if SCN window size is greater than configured value
	if minWindowSize <= 0 || dbCurrentSCN <= currentSCN {
		return false
	}
	return dbCurrentSCN-currentSCN < uint64(minWindowSize)
}

func adaptWindowSize(currentSize int, hitCap bool, minSize, maxSize, increment int) int {
	if hitCap {
		return min(currentSize+increment, maxSize)
	}
	return max(currentSize-increment, minSize)
}

// wallClockIn returns t's wall-clock fields as a time in zone, since the driver
// labels LogMiner's zoneless DATE values as UTC. A nil zone or zero t returns t
// unchanged.
func wallClockIn(t time.Time, zone *time.Location) time.Time {
	if zone == nil || t.IsZero() {
		return t
	}
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), zone)
}

// dbZone holds the database's UTC offset. The zero value has a nil zone,
// which leaves timestamps unconverted.
type dbZone struct {
	zone *time.Location
	secs int
}

// setOffset sets the UTC offset to secs, reporting whether it changed.
func (z *dbZone) setOffset(secs int) bool {
	if z.zone != nil && z.secs == secs {
		return false
	}
	z.zone = time.FixedZone("", secs)
	z.secs = secs
	return true
}

func (z dbZone) String() string {
	if z.zone == nil {
		return "unset"
	}
	return time.Now().In(z.zone).Format("-07:00") // "-07:00" is Go's ±hh:mm layout
}
