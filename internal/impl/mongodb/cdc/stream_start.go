// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// startFacts are what Connect knows about a connection before it decides
// where the change stream starts. planStreamStart reads them.
type startFacts struct {
	// stored is the stored stream position, nil on a first start.
	stored bson.Raw
	// majority is the majority committed oplog time that hello reports.
	// It is zero when hasMajority is false.
	majority bson.Timestamp
	// hasMajority is false on a sharded cluster: mongos reports no oplog
	// time, so only a captured token can start the stream there.
	hasMajority bool
	// readsSnapshot is true when a snapshot, blocking or incremental, reads
	// the existing documents.
	readsSnapshot bool
	// incremental is true with incremental_snapshot.enabled. Then a first
	// start has no snapshot phase before the stream.
	incremental bool
}

// startPlan is where one connection's change stream starts, and what runs
// before it. Connect fills it once, after its server round trips, and the
// stream goroutine only reads it.
type startPlan struct {
	// from is where the stream opens. from.after is set when there is a
	// token to resume after, else from.at is one tick after the majority
	// optime.
	from streamStart
	// snapshotPhase is true on a first start without
	// incremental_snapshot.enabled. The phase reads the collections with
	// stream_snapshot, and reads nothing without it. In both cases it stores
	// storeAtStart once every read is acknowledged, before the stream opens.
	snapshotPhase bool
	// snapshotTime is the operation_time of the snapshot messages: the
	// majority optime, or on mongos the cluster time of the captured token,
	// so that it is not zero.
	snapshotTime bson.Timestamp
	// storeAtStart is the token the snapshot phase stores. It is nil when
	// there is nothing to store, and then a failure before the first stream
	// checkpoint runs the snapshot phase again.
	storeAtStart bson.Raw
}

// planStreamStart decides where the change stream of a connection starts.
// capture is the round trip that reads the current resume token of the
// stream. It runs only when a token is needed: a snapshot is about to run, or
// there is no majority optime. logger can be nil.
func planStreamStart(f startFacts, capture func() (bson.Raw, error), logger *service.Logger) (startPlan, error) {
	p := startPlan{
		snapshotPhase: f.stored == nil && !f.incremental,
		snapshotTime:  f.majority,
	}
	if f.stored != nil {
		// A collection drop or rename does not invalidate this token on a
		// database-level stream: the change arrives as a `drop` or `rename`
		// event, which the event switch skips. A database drop closes the
		// cursor, and the next connection resumes from the last position.
		// See TestIntegrationMongoCDCCollectionDropAndRename. With
		// stream_scope: collection, collectionChangeStream reopens a stream
		// that a drop or rename invalidates.
		p.from.after = f.stored
		return p, nil
	}
	// Only a token can be stored once a snapshot completes, the oplog time
	// cannot. Without a snapshot there is nothing to store early, so the oplog
	// time positions the stream. On mongos there is no oplog time, so the
	// token is the only start position.
	if f.readsSnapshot || !f.hasMajority {
		token, err := capture()
		switch {
		case err == nil:
			p.from.after = token
			if p.snapshotPhase {
				p.storeAtStart = token
			}
			// Only stream_snapshot reads documents in the snapshot phase, so
			// only then does a time without an oplog time matter.
			if !f.hasMajority && f.readsSnapshot && !f.incremental {
				if at, err := resumeTokenTimestamp(token); err != nil {
					// A Warn, not an error: only the operation_time of the
					// snapshot reads depends on it.
					logger.Warnf("Unable to read the stream start from its resume token, so snapshot reads have a zero operation_time: %v", err)
				} else {
					p.snapshotTime = at
				}
			}
			return p, nil
		case !f.hasMajority:
			return startPlan{}, err
		default:
			// Replica sets before 4.0.7 may not report a post-batch resume
			// token. The oplog time still positions this run, but there is
			// nothing to store, so a failure runs the snapshot again.
			logger.Debugf("unable to capture a pre-snapshot resume token, a completed snapshot will not be checkpointed: %v", err)
		}
	}
	// One tick after the majority optime, so that the stream does not return
	// the last write the snapshot reads when no write comes between them.
	next := nextTimestamp(f.majority)
	p.from.at = &next
	return p, nil
}
