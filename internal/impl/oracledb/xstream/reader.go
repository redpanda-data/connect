// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

// Package xstream reads change events from an Oracle XStream outbound server.
//
// XStream is only available through the Oracle Call Interface, so the package
// loads the Oracle client library (libclntsh) at run time.
package xstream

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	// attachAttempts and attachBackoff bound the wait for an outbound server
	// that is still starting, or that still has the previous client attached.
	attachAttempts = 30
	attachBackoff  = 2 * time.Second
	// drainTimeout is how long a shutdown waits for the outbound server to
	// end the current batch, so that the reader can detach from it.
	drainTimeout = 3 * time.Second
	// oraApplyDisabled is ORA-26804: the outbound server is disabled.
	oraApplyDisabled = 26804
)

// Publisher is the ChangePublisher that the reader sends change events and
// checkpoint requests to.
type Publisher interface {
	replication.ChangePublisher
	// CheckpointWindow records that every change up to scn is published, also
	// when there were no rows for the monitored tables.
	CheckpointWindow(ctx context.Context, scn replication.SCN) error
}

// session is a connection that is attached to an outbound server. All calls
// must come from one OS thread.
type session interface {
	Attach(server string, start replication.SCN) error
	ReceiveBatch(handle func(*lcr) error) (replication.SCN, error)
	SetProcessedLowWatermark(scn replication.SCN) error
	Close(detach bool)
}

// openSession connects to the database. Each platform sets it.
var openSession func(cfg *Config) (session, error)

// Reader streams the changes of the monitored tables from an XStream outbound
// server to a Publisher.
type Reader struct {
	cfg       *Config
	db        *sql.DB
	tables    []replication.UserTable
	monitored map[replication.UserTable]struct{}
	publisher Publisher
	// persisted returns the SCN of the last durable checkpoint.
	persisted func() replication.SCN
	log       *service.Logger

	// start is the SCN that streaming resumes after. Transactions that
	// committed at or before it are already delivered, so they are skipped.
	start replication.SCN
	// completed is the commit SCN of the last transaction that was received
	// in full. It is the checkpoint of every event that follows it.
	completed replication.SCN
	// txn holds the row events of the transaction that is being received.
	// They are published when its COMMIT arrives, because only the COMMIT
	// carries the commit time, and the last row must carry the commit as its
	// checkpoint. The outbound server sends one transaction at a time, in
	// commit order, so one buffer is enough.
	txn []*replication.MessageEvent
	// zone is the UTC offset of the database host, which source times are in.
	zone *time.Location
}

// NewReader creates a Reader. persisted returns the SCN of the last durable
// checkpoint, which the reader reports to the outbound server.
func NewReader(db *sql.DB, tables []replication.UserTable, publisher Publisher, cfg *Config, persisted func() replication.SCN, log *service.Logger) *Reader {
	monitored := make(map[replication.UserTable]struct{}, len(tables))
	for _, t := range tables {
		monitored[t] = struct{}{}
	}
	return &Reader{
		cfg:       cfg,
		db:        db,
		tables:    tables,
		monitored: monitored,
		publisher: publisher,
		persisted: persisted,
		log:       log,
	}
}

// FindStartPos returns the current SCN of the database.
func (r *Reader) FindStartPos(ctx context.Context) (replication.SCN, error) {
	var scn uint64
	if err := r.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&scn); err != nil {
		return 0, fmt.Errorf("querying current SCN from database: %w", err)
	}
	if scn == 0 {
		return 0, errors.New("database returned an invalid CURRENT_SCN value (0)")
	}
	return replication.SCN(scn), nil
}

// ReadChanges streams the transactions that committed after startPos until
// ctx is cancelled or the stream fails.
func (r *Reader) ReadChanges(ctx context.Context, startPos replication.SCN) error {
	var offsetSecs int
	if err := r.db.QueryRowContext(ctx, `SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP) * 3600 + EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) * 60 FROM DUAL`).Scan(&offsetSecs); err != nil {
		return fmt.Errorf("querying the UTC offset of the database: %w", err)
	}
	r.zone = time.FixedZone("", offsetSecs)
	r.log.Infof("Database UTC offset is %s; XStream source timestamps are converted from it", time.Now().In(r.zone).Format("-07:00"))
	r.start, r.completed, r.txn = startPos, startPos, nil

	// The Oracle client is used from one OS thread for the life of the session.
	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		done <- r.stream(ctx)
	}()
	return <-done
}

func (r *Reader) stream(ctx context.Context) error {
	sess, err := r.attach(ctx)
	if err != nil {
		return err
	}
	// Detach only between batches: an abandoned batch leaves the connection
	// tied to the receive call.
	betweenBatches := true
	defer func() { sess.Close(betweenBatches) }()

	r.log.Infof("Starting streaming change events for %d table(s) from XStream outbound server %s beginning from SCN: %d", len(r.tables), r.cfg.ServerName(), r.start)

	var (
		lastWatermark, lastWindow replication.SCN
		// stopErr is why the reader stops consuming, and drainUntil is how
		// long it keeps receiving so that the batch can end.
		stopErr    error
		drainUntil time.Time
	)
	for ctx.Err() == nil {
		betweenBatches = false
		fetched, err := sess.ReceiveBatch(func(l *lcr) error {
			if stopErr == nil {
				if stopErr = ctx.Err(); stopErr == nil {
					if stopErr = r.handle(ctx, l); stopErr == nil {
						return nil
					}
				}
				if ctx.Err() == nil {
					// A failure that is not a shutdown: give up at once.
					return stopErr
				}
				drainUntil = time.Now().Add(drainTimeout)
			}
			// Shutting down. The connection is tied to the receive call
			// until the outbound server ends the batch, and dropping it
			// mid-call makes the server abort. So discard LCRs until the
			// batch ends: none of them is checkpointed, so the next run
			// receives them again.
			if time.Now().After(drainUntil) {
				return stopErr
			}
			return nil
		})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		betweenBatches = true
		if stopErr != nil {
			return stopErr
		}

		// A batch ends at a transaction boundary, so no transaction is buffered
		// here and every one up to the fetch low watermark is published.
		// Mark it, so that the checkpoint also moves when the monitored
		// tables are idle.
		if window := max(fetched, r.completed); len(r.txn) == 0 && window > lastWindow {
			if err := r.publisher.CheckpointWindow(ctx, window); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return fmt.Errorf("checkpointing the received position: %w", err)
			}
			lastWindow = window
		}
		if persisted := r.persisted(); persisted > lastWatermark {
			if err := sess.SetProcessedLowWatermark(persisted); err != nil {
				return err
			}
			lastWatermark = persisted
		}
	}
	return ctx.Err()
}

// attach connects to the database and attaches to the outbound server. It
// retries while the server is starting or while a previous client is still
// attached.
func (r *Reader) attach(ctx context.Context) (session, error) {
	var lastErr error
	for attempt := 1; attempt <= attachAttempts; attempt++ {
		sess, err := openSession(r.cfg)
		if err != nil {
			return nil, err
		}
		if err = sess.Attach(r.cfg.ServerName(), r.start); err == nil {
			return sess, nil
		}
		sess.Close(false)
		if oraCode(err) == oraApplyDisabled {
			// The database disables an outbound server whose client dropped
			// the connection, and it does not start it again by itself.
			r.log.Warnf("XStream outbound server %s is disabled, starting it", r.cfg.ServerName())
			if startErr := startOutboundServer(ctx, r.db, r.cfg.ServerName()); startErr != nil {
				return nil, fmt.Errorf("%w (and starting it failed: %v)", err, startErr)
			}
		} else if !retryableAttach(err) {
			return nil, err
		}
		lastErr = err
		r.log.Debugf("Attaching to XStream outbound server %s failed, retrying (attempt %d of %d): %v", r.cfg.ServerName(), attempt, attachAttempts, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(attachBackoff):
		}
	}
	return nil, lastErr
}

// retryableAttach reports whether an attach error is temporary.
func retryableAttach(err error) bool {
	switch oraCode(err) {
	case 26812, // another session is attached to the outbound server
		26653, 23656, 26928, // the outbound server is not running yet
		26914: // unable to communicate with the capture process
		return true
	}
	return false
}

// handle processes one LCR.
func (r *Reader) handle(ctx context.Context, l *lcr) error {
	// Transactions up to the start position are already delivered: a snapshot
	// read them, or an earlier run checkpointed them.
	if l.CommitSCN <= r.start {
		return nil
	}
	if !l.Row {
		return nil
	}
	switch l.Command {
	case cmdCommit:
		return r.commit(ctx, l)
	case cmdInsert, cmdUpdate, cmdDelete:
	default:
		// LOB WRITE, LOB TRIM and LOB ERASE are not supported yet, and
		// control LCRs carry no rows.
		return nil
	}
	if _, ok := r.monitored[replication.UserTable{Schema: l.Owner, Name: l.Object}]; !ok {
		return nil
	}
	r.txn = append(r.txn, r.event(l))
	return nil
}

// commit publishes the buffered rows of the transaction that c commits.
func (r *Reader) commit(ctx context.Context, c *lcr) error {
	commitTime := wallClockIn(c.SourceTime, r.zone)
	for i, ev := range r.txn {
		ev.CommitTimestamp = commitTime
		// Acking the last row makes the commit the resume position. Any
		// earlier row resumes from the previous transaction, so that a
		// restart reads this one again in full.
		ev.CheckpointSCN = r.completed
		if i == len(r.txn)-1 {
			ev.CheckpointSCN = c.CommitSCN
		}
		r.txn[i] = nil
		if err := r.publisher.Publish(ctx, ev); err != nil {
			r.txn = nil
			return fmt.Errorf("publishing a change of %s.%s: %w", ev.Schema, ev.Table, err)
		}
	}
	r.txn = r.txn[:0]
	r.completed = c.CommitSCN
	return nil
}

// event converts a row LCR into a change event.
func (r *Reader) event(l *lcr) *replication.MessageEvent {
	ev := &replication.MessageEvent{
		// The commit SCN, as with LogMiner.
		SCN:           l.CommitSCN,
		Schema:        l.Owner,
		Table:         l.Object,
		Timestamp:     wallClockIn(l.SourceTime, r.zone),
		TransactionID: l.TxID,
		Username:      l.Username,
	}
	switch l.Command {
	case cmdInsert:
		ev.Operation = replication.MessageOperationInsert
		ev.Data = l.New
	case cmdUpdate:
		ev.Operation = replication.MessageOperationUpdate
		// Merge the new values onto the old ones for a current view of the row.
		data := make(map[string]any, len(l.Old)+len(l.New))
		maps.Copy(data, l.Old)
		maps.Copy(data, l.New)
		ev.Data = data
	case cmdDelete:
		ev.Operation = replication.MessageOperationDelete
		ev.Data = l.Old
	}
	return ev
}
