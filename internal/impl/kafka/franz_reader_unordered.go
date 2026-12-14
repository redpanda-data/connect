// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kafka

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jeffail/checkpoint"

	"github.com/Jeffail/shutdown"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// Deprecated: Use the franz_reader_toggled variant instead.
const (
	kruFieldConsumerGroup         = "consumer_group"
	kruFieldCheckpointLimit       = "checkpoint_limit"
	kruFieldCommitPeriod          = "commit_period"
	kruFieldMultiHeader           = "multi_header"
	kruFieldBatching              = "batching"
	kruFieldTopicLagRefreshPeriod = "topic_lag_refresh_period"
)

// FranzReaderUnorderedConfigFields is deprecated.
//
// Deprecated: Use the franz_reader_toggled variant instead.
func FranzReaderUnorderedConfigFields() []*service.ConfigField {
	return []*service.ConfigField{
		franzConsumerGroupField(kruFieldConsumerGroup),
		franzCheckpointLimitField(kruFieldCheckpointLimit).Advanced(),
		commitPeriodField(kruFieldCommitPeriod).Version("4.3.0").
			Default("5s").
			Advanced(),
		service.NewBoolField(kruFieldMultiHeader).
			Description("Decode headers into lists to allow the handling of multiple values with the same key.").Version("4.10.0").
			Default(false).
			Advanced(),
		service.NewBatchPolicyField(kruFieldBatching).
			Description("Configure a xref:configuration:batching.adoc[batching policy] that applies to individual topic partitions, so that the input batches messages together before flushing them for processing. Batching can improve performance and is useful for windowed processing. Batching this way preserves the ordering of topic partitions.").Version("4.15.0").
			ShortDescription("Batching policy applied per topic partition, grouping messages before they are flushed for processing.").
			Advanced(),
		franzTopicLagRefreshPeriodField(kruFieldTopicLagRefreshPeriod).Version("4.54.1"),
	}
}

//------------------------------------------------------------------------------

type batchWithAckFn struct {
	onAck func()
	batch service.MessageBatch
}

// FranzReaderUnordered implements a kafka reader using the franz-go library.
// FranzReaderUnordered is naive regarding message ordering, allows parallel
// processing across a given partition, but still ensures that offsets are only
// committed when safe.
type FranzReaderUnordered struct {
	clientOpts func() ([]kgo.Opt, error)

	franzRecordToMsgFn func(record *kgo.Record) *service.Message

	consumerGroup           string
	checkpointLimit         int
	commitPeriod            time.Duration
	batchPolicy             service.BatchPolicy
	topicLagRefreshPeriod   time.Duration
	uncommittedFromLogStart bool

	// lagMetricName is the name of the consumer lag gauge emitted by this
	// reader. It is owned by the input rather than the reader so that inputs
	// which can be served by either reader implementation emit a consistent
	// metric name.
	lagMetricName string

	batchChan atomic.Value
	res       *service.Resources
	log       *service.Logger
	shutSig   *shutdown.Signaller
}

func (f *FranzReaderUnordered) getBatchChan() chan batchWithAckFn {
	c, _ := f.batchChan.Load().(chan batchWithAckFn)
	return c
}

func (f *FranzReaderUnordered) storeBatchChan(c chan batchWithAckFn) {
	f.batchChan.Store(c)
}

// NewFranzReaderUnorderedFromConfig is deprecated.
//
// Deprecated: Use the toggled variant in future.
func NewFranzReaderUnorderedFromConfig(conf *service.ParsedConfig, res *service.Resources, opts ...kgo.Opt) (*FranzReaderUnordered, error) {
	f := FranzReaderUnordered{
		res:           res,
		log:           res.Logger(),
		shutSig:       shutdown.NewSignaller(),
		lagMetricName: lagMetricNameKafka,
	}
	f.clientOpts = func() ([]kgo.Opt, error) {
		return slices.Clone(opts), nil
	}

	f.consumerGroup, _ = conf.FieldString(kruFieldConsumerGroup)
	f.uncommittedFromLogStart = readsUncommittedFromLogStart(conf)

	var err error
	if f.checkpointLimit, err = conf.FieldInt(kruFieldCheckpointLimit); err != nil {
		return nil, err
	}

	if f.commitPeriod, err = conf.FieldDuration(kruFieldCommitPeriod); err != nil {
		return nil, err
	}

	if f.batchPolicy, err = conf.FieldBatchPolicy(kruFieldBatching); err != nil {
		return nil, err
	}

	multiHeader, err := conf.FieldBool(kruFieldMultiHeader)
	if err != nil {
		return nil, err
	}
	f.franzRecordToMsgFn = func(record *kgo.Record) *service.Message {
		return FranzRecordToMessageV0(record, multiHeader)
	}

	if f.topicLagRefreshPeriod, err = conf.FieldDuration(kruFieldTopicLagRefreshPeriod); err != nil {
		return nil, err
	}

	return &f, nil
}

type msgWithRecord struct {
	msg *service.Message
	r   *kgo.Record
}

func (f *FranzReaderUnordered) recordToMessage(record *kgo.Record, consumerLag *ConsumerLag) *msgWithRecord {
	msg := f.franzRecordToMsgFn(record)
	if consumerLag != nil {
		lag := consumerLag.Load(record.Topic, record.Partition)
		msg.MetaSetMut("kafka_lag", lag)
	}

	// The record lives on for checkpointing, but we don't need the contents
	// going forward so discard these. This looked fine to me but could
	// potentially be a source of problems so treat this as sus.
	record.Key = nil
	record.Value = nil

	return &msgWithRecord{
		msg: msg,
		r:   record,
	}
}

//------------------------------------------------------------------------------

type partitionTracker struct {
	// batcherLock guards the batcher and topBatchRecord. A batch flushed from
	// the batcher must also be registered with the checkpointer (see track)
	// before this lock is released, otherwise the timed flush in loop and a
	// flush triggered by add could register their batches in the opposite
	// order to the one they were flushed in.
	batcherLock    sync.Mutex
	topBatchRecord *kgo.Record
	batcher        *service.Batcher

	checkpointerLock sync.Mutex
	checkpointer     *checkpoint.Uncapped[*kgo.Record]
	// revoked is set once this partition has been revoked from the consumer
	// (cooperative rebalance) or otherwise lost. Once set, offsets for this
	// partition must never be committed, because the partition may already be
	// owned by another consumer. It is guarded by checkpointerLock so that the
	// revoked check and the commit within a batch's ack callback are atomic
	// with respect to revocation. See markRevoked for the full rationale.
	revoked bool

	outBatchChan chan<- batchWithAckFn
	commitFn     func(r *kgo.Record)

	shutSig *shutdown.Signaller
}

func newPartitionTracker(batcher *service.Batcher, batchChan chan<- batchWithAckFn, commitFn func(r *kgo.Record)) *partitionTracker {
	pt := &partitionTracker{
		batcher:      batcher,
		checkpointer: checkpoint.NewUncapped[*kgo.Record](),
		outBatchChan: batchChan,
		commitFn:     commitFn,
		shutSig:      shutdown.NewSignaller(),
	}
	go pt.loop()
	return pt
}

func (p *partitionTracker) loop() {
	defer func() {
		if p.batcher != nil {
			p.batcher.Close(context.Background())
		}
		p.shutSig.TriggerHasStopped()
	}()

	// No need to loop when there's no batcher for async writes.
	if p.batcher == nil {
		return
	}

	var flushBatch <-chan time.Time
	var flushBatchTicker *time.Ticker
	adjustTimedFlush := func() {
		if flushBatch != nil || p.batcher == nil {
			return
		}

		// The batcher is not safe for concurrent use, and add is feeding it
		// from the fetch loop while this runs.
		p.batcherLock.Lock()
		tNext, exists := p.batcher.UntilNext()
		p.batcherLock.Unlock()
		if !exists {
			if flushBatchTicker != nil {
				flushBatchTicker.Stop()
				flushBatchTicker = nil
			}
			return
		}

		if flushBatchTicker != nil {
			flushBatchTicker.Reset(tNext)
		} else {
			flushBatchTicker = time.NewTicker(tNext)
		}
		flushBatch = flushBatchTicker.C
	}

	closeAtLeisureCtx, done := p.shutSig.SoftStopCtx(context.Background())
	defer done()

	for {
		adjustTimedFlush()
		select {
		case <-flushBatch:
			var sendBatch service.MessageBatch
			var releaseFn func() **kgo.Record

			// Wrap this in a closure to make locking/unlocking easier.
			func() {
				p.batcherLock.Lock()
				defer p.batcherLock.Unlock()

				flushBatch = nil
				if tNext, exists := p.batcher.UntilNext(); !exists || tNext > 1 {
					// This can happen if a pushed message triggered a batch before
					// the last known flush period. In this case we simply enter the
					// loop again which readjusts our flush batch timer.
					return
				}

				if sendBatch, _ = p.batcher.Flush(closeAtLeisureCtx); len(sendBatch) == 0 {
					return
				}
				releaseFn = p.track(sendBatch, p.topBatchRecord)
				p.topBatchRecord = nil
			}()

			if len(sendBatch) > 0 {
				if err := p.sendBatch(closeAtLeisureCtx, sendBatch, releaseFn); err != nil {
					return
				}
			}
		case <-p.shutSig.SoftStopChan():
			return
		}
	}
}

// track registers a flushed batch with the checkpointer, with r as the record
// to commit once the batch and every batch registered before it are
// acknowledged. The checkpointer assumes batches are registered in offset
// order, so when a batcher is in use this must be called while still holding
// the batcherLock that the batch was flushed under. Registering after the lock
// is released lets a later batch get in first, and acknowledging that batch
// would then commit an offset beyond the earlier, still unacknowledged, one.
func (p *partitionTracker) track(b service.MessageBatch, r *kgo.Record) func() **kgo.Record {
	p.checkpointerLock.Lock()
	defer p.checkpointerLock.Unlock()
	return p.checkpointer.Track(r, int64(len(b)))
}

func (p *partitionTracker) sendBatch(ctx context.Context, b service.MessageBatch, releaseFn func() **kgo.Record) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.outBatchChan <- batchWithAckFn{
		batch: b,
		onAck: func() {
			p.checkpointerLock.Lock()
			defer p.checkpointerLock.Unlock()

			releaseRecord := releaseFn()

			// Only commit if the partition has not been revoked. After a
			// revoke, franz-go deletes the partition from its uncommitted map
			// once OnPartitionsRevoked returns, so a late MarkCommitRecords
			// here would silently re-insert it and the next autocommit would
			// advance the offset past records the new owner has not yet
			// processed, causing data loss. Holding checkpointerLock across the
			// revoked check and the commit makes this atomic with respect to
			// markRevoked, which runs before the revoke handler returns.
			if !p.revoked && releaseRecord != nil && *releaseRecord != nil {
				p.commitFn(*releaseRecord)
			}
		},
	}:
	}
	return nil
}

func (p *partitionTracker) add(ctx context.Context, m *msgWithRecord, limit int) (pauseFetch bool) {
	var sendBatch service.MessageBatch
	var releaseFn func() **kgo.Record
	if p.batcher != nil {
		// Wrap this in a closure to make locking/unlocking easier.
		func() {
			p.batcherLock.Lock()
			defer p.batcherLock.Unlock()

			if p.batcher.Add(m.msg) {
				// Batch triggered, we flush it here synchronously.
				if sendBatch, _ = p.batcher.Flush(ctx); len(sendBatch) > 0 {
					releaseFn = p.track(sendBatch, m.r)
				}
				// The flush took every pending message with it, so the timed
				// flush has nothing left that this record would represent.
				p.topBatchRecord = nil
			} else {
				// Otherwise store the latest record as the representative of the
				// pending batch offset. This will be used by the timer based
				// flushing mechanism within loop() if applicable.
				p.topBatchRecord = m.r
			}
		}()
	} else {
		sendBatch = service.MessageBatch{m.msg}
		releaseFn = p.track(sendBatch, m.r)
	}

	if len(sendBatch) > 0 {
		// Ignoring in the error here is fine, it implies shut down has been
		// triggered and we would only acknowledge the message by committing it
		// if it were successfully delivered.
		_ = p.sendBatch(ctx, sendBatch, releaseFn)
	}

	p.checkpointerLock.Lock()
	pauseFetch = p.checkpointer.Pending() >= int64(limit)
	p.checkpointerLock.Unlock()
	return
}

func (p *partitionTracker) pauseFetch(limit int) (pauseFetch bool) {
	p.checkpointerLock.Lock()
	pauseFetch = p.checkpointer.Pending() >= int64(limit)
	p.checkpointerLock.Unlock()
	return
}

// markRevoked flags the partition so that no further offsets are committed for
// it. It must be called before the partition is removed from the tracker during
// a revoke or loss, which happens inside the OnPartitionsRevoked/OnPartitionsLost
// callbacks before franz-go cleans up its own uncommitted state. Because the
// revoked flag is set (and read in the ack callback) under checkpointerLock, any
// in-flight ack either commits before this returns — and therefore before the
// revoke callback returns and franz-go performs its cleanup — or observes the
// flag and skips the commit entirely. Either way no offset can outlive the
// revoke and be auto-committed for a partition we no longer own.
func (p *partitionTracker) markRevoked() {
	p.checkpointerLock.Lock()
	p.revoked = true
	p.checkpointerLock.Unlock()
}

func (p *partitionTracker) close(ctx context.Context) error {
	p.shutSig.TriggerSoftStop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.shutSig.HasStoppedChan():
	}
	return nil
}

//------------------------------------------------------------------------------

type checkpointTracker struct {
	mut    sync.Mutex
	topics map[string]map[int32]*partitionTracker

	// assigned holds the partitions the consumer group currently assigns to
	// this member, each with the epoch of its assignment. It is nil when
	// partitions are not handed out by a consumer group, in which case every
	// partition is tracked. Records of a partition that is not assigned, or
	// that was assigned again after they were polled, are discarded by
	// addRecord, see there for why.
	assigned map[string]map[int32]uint64
	// epoch counts the calls to assignTopicPartitions.
	epoch uint64

	res       *service.Resources
	batchChan chan<- batchWithAckFn
	commitFn  func(r *kgo.Record)
	batchPol  service.BatchPolicy
}

func newCheckpointTracker(
	res *service.Resources,
	batchChan chan<- batchWithAckFn,
	releaseFn func(r *kgo.Record),
	batchPol service.BatchPolicy,
) *checkpointTracker {
	return &checkpointTracker{
		topics:    map[string]map[int32]*partitionTracker{},
		res:       res,
		batchChan: batchChan,
		commitFn:  releaseFn,
		batchPol:  batchPol,
	}
}

func (c *checkpointTracker) close() {
	c.mut.Lock()
	defer c.mut.Unlock()

	for _, partitions := range c.topics {
		for _, tracker := range partitions {
			_ = tracker.close(context.Background())
		}
	}
}

// trackAssignments restricts addRecord to the partitions handed over by
// assignTopicPartitions and not yet removed by removeTopicPartitions. It must
// be called before the tracker is used, and only when a consumer group manages
// the partitions.
func (c *checkpointTracker) trackAssignments() {
	c.mut.Lock()
	defer c.mut.Unlock()

	if c.assigned == nil {
		c.assigned = map[string]map[int32]uint64{}
	}
}

// assignTopicPartitions records partitions the consumer group assigned to this
// member under a new epoch. It must be called from the OnPartitionsAssigned
// callback, which franz-go runs before it fetches from the new partitions.
// A partition that is still assigned keeps its epoch, as its records in flight
// remain valid.
func (c *checkpointTracker) assignTopicPartitions(m map[string][]int32) {
	c.mut.Lock()
	defer c.mut.Unlock()

	if c.assigned == nil {
		c.assigned = map[string]map[int32]uint64{}
	}
	c.epoch++
	for topic, parts := range m {
		if len(parts) == 0 {
			continue
		}
		assignedTopic := c.assigned[topic]
		if assignedTopic == nil {
			assignedTopic = map[int32]uint64{}
			c.assigned[topic] = assignedTopic
		}
		for _, part := range parts {
			if _, exists := assignedTopic[part]; !exists {
				assignedTopic[part] = c.epoch
			}
		}
	}
}

// assignmentEpoch is taken right after a poll returns and passed to addRecord
// for its records. Taking it before the poll would be wrong: PollFetches can
// block across an assignment and return records of the new partitions, which
// addRecord would then drop.
func (c *checkpointTracker) assignmentEpoch() uint64 {
	c.mut.Lock()
	defer c.mut.Unlock()
	return c.epoch
}

// addRecord tracks a record polled when the assignment epoch was epoch.
func (c *checkpointTracker) addRecord(ctx context.Context, m *msgWithRecord, epoch uint64, limit int) (pauseFetch bool) {
	c.mut.Lock()
	defer c.mut.Unlock()

	if c.assigned != nil {
		if assignedAt, exists := c.assigned[m.r.Topic][m.r.Partition]; !exists || assignedAt > epoch {
			// The record was polled before its partition was revoked or lost,
			// and the rebalance callback ran before it got here. Tracking it
			// would put it in a tracker that is not flagged as revoked: either
			// a new one for a partition that another member may already own,
			// or the one of a later assignment of the partition to this
			// member, where its ack could commit past a record still in
			// flight in the revoked tracker. The record was never committed,
			// so whoever owns the partition now reads it again.
			//
			// franz-go drops buffered fetches of revoked partitions, so a
			// poll that returns after an assignment holds only records of
			// it. What remains is a rebalance that completes between a poll
			// returning and assignmentEpoch, which this does not cover.
			if exists {
				c.res.Logger().Debugf("Dropping record of topic %v partition %v offset %v: the partition was assigned again after the record was polled", m.r.Topic, m.r.Partition, m.r.Offset)
			} else {
				c.res.Logger().Debugf("Dropping record of topic %v partition %v offset %v: the partition is not assigned to this member", m.r.Topic, m.r.Partition, m.r.Offset)
			}
			return false
		}
	}

	topicTracker := c.topics[m.r.Topic]
	if topicTracker == nil {
		topicTracker = map[int32]*partitionTracker{}
		c.topics[m.r.Topic] = topicTracker
	}

	partTracker := topicTracker[m.r.Partition]
	if partTracker == nil {
		var batcher *service.Batcher
		if !c.batchPol.IsNoop() {
			var err error
			if batcher, err = c.batchPol.NewBatcher(c.res); err != nil {
				c.res.Logger().Errorf("Failed to initialise batch policy: %v, falling back to individual message delivery", err)
				batcher = nil
			}
		}
		partTracker = newPartitionTracker(batcher, c.batchChan, c.commitFn)
		topicTracker[m.r.Partition] = partTracker
	}

	return partTracker.add(ctx, m, limit)
}

func (c *checkpointTracker) pauseFetch(topic string, partition int32, limit int) bool {
	c.mut.Lock()
	defer c.mut.Unlock()

	topicTracker := c.topics[topic]
	if topicTracker == nil {
		return false
	}
	partTracker := topicTracker[partition]
	if partTracker == nil {
		return false
	}

	return partTracker.pauseFetch(limit)
}

func (c *checkpointTracker) removeTopicPartitions(ctx context.Context, m map[string][]int32) {
	c.mut.Lock()
	defer c.mut.Unlock()

	for topicName, lostTopic := range m {
		if assignedTopic, exists := c.assigned[topicName]; exists {
			for _, lostPartition := range lostTopic {
				delete(assignedTopic, lostPartition)
			}
			if len(assignedTopic) == 0 {
				delete(c.assigned, topicName)
			}
		}

		trackedTopic, exists := c.topics[topicName]
		if !exists {
			continue
		}
		for _, lostPartition := range lostTopic {
			if trackedPartition, exists := trackedTopic[lostPartition]; exists {
				trackedPartition.markRevoked()
				_ = trackedPartition.close(ctx)
			}
			delete(trackedTopic, lostPartition)
		}
		if len(trackedTopic) == 0 {
			delete(c.topics, topicName)
		}
	}
}

//------------------------------------------------------------------------------

// ConnectionTest attempts to test the connection configuration of this input
// without actually consuming data. The connection, if successful, is then
// closed.
func (f *FranzReaderUnordered) ConnectionTest(ctx context.Context) service.ConnectionTestResults {
	clientOpts, err := f.clientOpts()
	if err != nil {
		return service.ConnectionTestFailed(err).AsList()
	}

	tmpClient, err := NewFranzClient(ctx, clientOpts...)
	if err != nil {
		return service.ConnectionTestFailed(err).AsList()
	}
	defer tmpClient.Close()

	if err := tmpClient.Ping(ctx); err != nil {
		return service.ConnectionTestFailed(err).AsList()
	}

	return service.ConnectionTestSucceeded().AsList()
}

// Connect to the kafka seed brokers.
func (f *FranzReaderUnordered) Connect(ctx context.Context) error {
	if f.getBatchChan() != nil {
		return nil
	}

	if f.shutSig.IsSoftStopSignalled() {
		f.shutSig.TriggerHasStopped()
		return service.ErrEndOfInput
	}

	batchChan := make(chan batchWithAckFn)

	var cl *kgo.Client
	commitFn := func(*kgo.Record) {}
	if f.consumerGroup != "" {
		commitFn = func(r *kgo.Record) {
			if cl == nil {
				return
			}
			cl.MarkCommitRecords(r)
		}
	}
	checkpoints := newCheckpointTracker(f.res, batchChan, commitFn, f.batchPolicy)
	starts := newFetchStarts(f.consumerGroup, f.uncommittedFromLogStart)

	clientOpts, err := f.clientOpts()
	if err != nil {
		return err
	}

	if f.consumerGroup != "" {
		checkpoints.trackAssignments()
		clientOpts = append(clientOpts,
			kgo.OnPartitionsRevoked(func(rctx context.Context, c *kgo.Client, m map[string][]int32) {
				if commitErr := c.CommitMarkedOffsets(rctx); commitErr != nil {
					f.log.Errorf("Commit error on partition revoke: %v", commitErr)
				}
				checkpoints.removeTopicPartitions(rctx, m)
				starts.forget(m)
			}),
			kgo.OnPartitionsLost(func(rctx context.Context, _ *kgo.Client, m map[string][]int32) {
				// No point trying to commit our offsets, just clean up our topic map
				checkpoints.removeTopicPartitions(rctx, m)
				starts.forget(m)
			}),
			kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
				checkpoints.assignTopicPartitions(m)
			}),
			kgo.ConsumerGroup(f.consumerGroup),
			kgo.AutoCommitMarks(),
			kgo.AutoCommitInterval(f.commitPeriod),
			kgo.WithLogger(&KGoLogger{f.log}),
		)
	}

	if cl, err = NewFranzClient(ctx, clientOpts...); err != nil {
		return err
	}

	connErrBackOff := backoff.NewExponentialBackOff()
	connErrBackOff.InitialInterval = time.Millisecond * 100
	connErrBackOff.MaxInterval = time.Second
	connErrBackOff.MaxElapsedTime = 0

	go func() {
		var consumerLag *ConsumerLag
		if f.consumerGroup != "" {
			topicLagGauge := f.res.Metrics().NewGauge(f.lagMetricName, "topic", "partition")
			pendingGauge := f.res.Metrics().NewGauge(InputPendingMetricName)
			consumerLag = NewConsumerLag(cl, f.consumerGroup, f.res.Logger(), topicLagGauge, pendingGauge, f.topicLagRefreshPeriod, starts)
			consumerLag.Start()
			defer consumerLag.Stop()
		}

		defer func() {
			cl.Close()
			checkpoints.close()
			f.storeBatchChan(nil)
			close(batchChan)
			if f.shutSig.IsSoftStopSignalled() {
				f.shutSig.TriggerHasStopped()
			}
		}()

		closeCtx, done := f.shutSig.SoftStopCtx(context.Background())
		defer done()

		for {
			// Using a stall prevention context here because I've realised we
			// might end up disabling literally all the partitions and topics
			// we're allocated.
			//
			// In this case we don't want to actually resume any of them yet so
			// I add a forced timeout to deal with it.
			stallCtx, pollDone := context.WithTimeout(closeCtx, time.Second)
			startsGen := starts.generation()
			fetches := cl.PollFetches(stallCtx)
			pollDone()
			assignEpoch := checkpoints.assignmentEpoch()

			if errs := fetches.Errors(); len(errs) > 0 {
				// Any non-temporal error sets this true and we close the client
				// forcing a reconnect.
				nonTemporalErr := false

				for _, kerr := range errs {
					// TODO: The documentation from franz-go is top-tier, it
					// should be straight forward to expand this to include more
					// errors that are safe to disregard.
					if errors.Is(kerr.Err, context.DeadlineExceeded) ||
						errors.Is(kerr.Err, context.Canceled) {
						continue
					}

					nonTemporalErr = true

					if !errors.Is(kerr.Err, kgo.ErrClientClosed) {
						f.log.Errorf("Kafka poll error on topic %v, partition %v: %v", kerr.Topic, kerr.Partition, kerr.Err)
					}
				}

				if nonTemporalErr && fetches.Empty() {
					select {
					case <-time.After(connErrBackOff.NextBackOff()):
					case <-closeCtx.Done():
						return
					}
				}
			} else {
				connErrBackOff.Reset()
			}

			if closeCtx.Err() != nil {
				return
			}

			if starts != nil {
				fetches.EachPartition(func(p kgo.FetchTopicPartition) {
					if len(p.Records) > 0 {
						starts.note(startsGen, p.Topic, p.Partition, p.Records[0].Offset)
					}
				})
			}

			pauseTopicPartitions := map[string][]int32{}
			iter := fetches.RecordIter()
			for !iter.Done() {
				record := iter.Next()
				if checkpoints.addRecord(closeCtx, f.recordToMessage(record, consumerLag), assignEpoch, f.checkpointLimit) {
					pauseTopicPartitions[record.Topic] = append(pauseTopicPartitions[record.Topic], record.Partition)
				}
			}

			// Walk all the disabled topic partitions and check whether any of
			// them can be resumed.
			resumeTopicPartitions := map[string][]int32{}
			for pausedTopic, pausedPartitions := range cl.PauseFetchPartitions(pauseTopicPartitions) {
				for _, pausedPartition := range pausedPartitions {
					if !checkpoints.pauseFetch(pausedTopic, pausedPartition, f.checkpointLimit) {
						resumeTopicPartitions[pausedTopic] = append(resumeTopicPartitions[pausedTopic], pausedPartition)
					}
				}
			}
			if len(resumeTopicPartitions) > 0 {
				cl.ResumeFetchPartitions(resumeTopicPartitions)
			}
		}
	}()

	f.storeBatchChan(batchChan)
	return nil
}

// ReadBatch attempts to extract a batch of messages from the target topics.
func (f *FranzReaderUnordered) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	batchChan := f.getBatchChan()
	if batchChan == nil {
		return nil, nil, service.ErrNotConnected
	}

	var mAck batchWithAckFn
	var open bool
	select {
	case mAck, open = <-batchChan:
		if !open {
			return nil, nil, service.ErrNotConnected
		}
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}

	return mAck.batch, func(context.Context, error) error {
		// Res will always be nil because we initialize with service.AutoRetryNacks
		mAck.onAck()
		return nil
	}, nil
}

// Close underlying connections.
func (f *FranzReaderUnordered) Close(ctx context.Context) error {
	go func() {
		f.shutSig.TriggerSoftStop()
		if f.getBatchChan() == nil {
			// If the record chan is already nil then we might've not been
			// connected, so force the shutdown complete signal.
			f.shutSig.TriggerHasStopped()
		}
	}()
	select {
	case <-f.shutSig.HasStoppedChan():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}
