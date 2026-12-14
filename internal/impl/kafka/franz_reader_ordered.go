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
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/Jeffail/shutdown"
	"github.com/cenkalti/backoff/v4"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/dispatch"
)

const (
	kroFieldConsumerGroup         = "consumer_group"
	kroFieldCommitPeriod          = "commit_period"
	kroFieldPartitionBuffer       = "partition_buffer_bytes"
	kroFieldTopicLagRefreshPeriod = "topic_lag_refresh_period"
	kroFieldMaxYieldBatchBytes    = "max_yield_batch_bytes"
)

// commitPeriodField returns the commit_period field of the Kafka inputs that
// commit consumer group offsets on a timer.
func commitPeriodField(name string) *service.ConfigField {
	return service.NewDurationField(name).
		Description("The period of time between each commit of the current partition offsets to the consumer group. Offsets are always committed during shutdown.")
}

// franzConsumerGroupField returns the consumer group field shared by the
// ordered and unordered franz-go readers.
func franzConsumerGroupField(name string) *service.ConfigField {
	return service.NewStringField(name).
		Description(`An optional consumer group. When you specify this value:

- The partitions of any topics specified in the ` + "`topics`" + ` field are automatically distributed across consumers that share the consumer group.
- Partition offsets are automatically committed and resumed under this name.

Consumer groups are not supported when you specify explicit partitions to consume from in the ` + "`topics`" + ` field.`).
		ShortDescription("An optional consumer group to consume as. Partitions and offsets are managed automatically across the group.").
		Optional()
}

// franzTopicLagRefreshPeriodField returns the consumer lag refresh interval
// field shared by the ordered and unordered franz-go readers.
func franzTopicLagRefreshPeriodField(name string) *service.ConfigField {
	return service.NewDurationField(name).
		Description("The interval between consumer lag refreshes. During each cycle, this input asks the brokers for the consumer group's committed offsets and the partition end offsets. It records the difference (the number of unread messages) for each topic partition in the consumer lag metric and the `kafka_lag` metadata field. The total for the partitions assigned to this input is also set as the `input_pending` gauge. The brokers count the lag of a partition with no committed offset from its log start. Unless `start_offset` is `earliest`, such a partition counts in that total from the first record this input fetched from it instead. Lag is only refreshed when `consumer_group` is set. This field accepts Go duration format strings such as `100ms`, `1s`, or `5s`.").
		Default("5s").
		Advanced()
}

// FranzReaderOrderedConfigFields returns config fields for customising the
// behaviour of kafka reader with strict ordering using the franz-go library.
func FranzReaderOrderedConfigFields() []*service.ConfigField {
	return []*service.ConfigField{
		franzConsumerGroupField(kroFieldConsumerGroup),
		commitPeriodField(kroFieldCommitPeriod).
			Default("5s").
			Advanced(),
		service.NewStringField(kroFieldPartitionBuffer).
			Description("A buffer size (in bytes) for each consumed partition, which allows the internal queuing of records before they are flushed. Increasing this value may improve throughput but results in higher memory utilization.\n\nEach buffer can grow slightly beyond this value.").
			ShortDescription("Buffer size in bytes for each consumed partition, queueing records before they are flushed.").
			Default("1MB").
			Advanced(),
		franzTopicLagRefreshPeriodField(kroFieldTopicLagRefreshPeriod),
		service.NewStringField(kroFieldMaxYieldBatchBytes).
			Description("The maximum size (in bytes) for each batch yielded by this input. " +
				"This value must be less than or equal to the `partition_buffer_bytes`. " +
				"If using Redpanda output, this value should not be greater than the `max_message_bytes` option value (1MB by default), " +
				"and for high-throughput scenarios they should be equal.").Version("4.55.0").
			ShortDescription("Maximum size in bytes of each batch yielded by this input. Must not exceed partition_buffer_bytes.").
			Default("32KB").
			Advanced(),
	}
}

//------------------------------------------------------------------------------

// FranzReaderOrdered implements a kafka reader using the franz-go library.
type FranzReaderOrdered struct {
	clientOpts func() ([]kgo.Opt, error)

	partState *partitionState
	Client    *kgo.Client

	consumerGroup           string
	commitPeriod            time.Duration
	cacheLimit              uint64
	readBackOff             backoff.BackOff
	topicLagRefreshPeriod   time.Duration
	uncommittedFromLogStart bool
	batchMaxSize            uint64

	// lagMetricName is the name of the consumer lag gauge emitted by this
	// reader. It is owned by the input rather than the reader so that inputs
	// which can be served by either reader implementation emit a consistent
	// metric name.
	lagMetricName string

	res     *service.Resources
	log     *service.Logger
	shutSig *shutdown.Signaller
}

// NewFranzReaderOrderedFromConfig attempts to instantiate a new FranzReaderOrdered reader from a parsed config.
func NewFranzReaderOrderedFromConfig(conf *service.ParsedConfig, res *service.Resources, optsFn func() ([]kgo.Opt, error)) (*FranzReaderOrdered, error) {
	readBackOff := backoff.NewExponentialBackOff()
	readBackOff.InitialInterval = time.Millisecond
	readBackOff.MaxInterval = time.Millisecond * 100
	readBackOff.MaxElapsedTime = 0

	f := FranzReaderOrdered{
		readBackOff:   readBackOff,
		res:           res,
		log:           res.Logger(),
		shutSig:       shutdown.NewSignaller(),
		clientOpts:    optsFn,
		lagMetricName: lagMetricNameRedpanda,
	}

	f.consumerGroup, _ = conf.FieldString(kroFieldConsumerGroup)
	f.uncommittedFromLogStart = readsUncommittedFromLogStart(conf)

	var err error
	if f.cacheLimit, err = bytesFromStrField(kroFieldPartitionBuffer, conf); err != nil {
		return nil, err
	}

	if f.commitPeriod, err = conf.FieldDuration(kroFieldCommitPeriod); err != nil {
		return nil, err
	}

	if f.topicLagRefreshPeriod, err = conf.FieldDuration(kroFieldTopicLagRefreshPeriod); err != nil {
		return nil, err
	}

	if f.batchMaxSize, err = bytesFromStrField(kroFieldMaxYieldBatchBytes, conf); err != nil {
		return nil, err
	}

	return &f, nil
}

type messageWithRecord struct {
	m    *service.Message
	r    *kgo.Record
	size uint64
}

type batchWithRecords struct {
	b    []*messageWithRecord
	size uint64
}

func recordsToBatch(records []*kgo.Record, consumerLag *ConsumerLag) (batch batchWithRecords) {
	batch.b = make([]*messageWithRecord, len(records))

	for i, r := range records {
		msg := FranzRecordToMessageV1(r)
		if consumerLag != nil {
			lag := consumerLag.Load(r.Topic, r.Partition)
			msg.MetaSetMut("kafka_lag", lag)
		}

		rmsg := &messageWithRecord{
			m:    msg,
			r:    r,
			size: uint64(len(r.Value) + len(r.Key)),
		}

		batch.b[i] = rmsg
		batch.size += rmsg.size

		// The record lives on for checkpointing, but we don't need the contents
		// going forward so discard these. This looked fine to me but could
		// potentially be a source of problems so treat this as sus.
		r.Key = nil
		r.Value = nil
	}
	return
}

//------------------------------------------------------------------------------

type partitionCache struct {
	mut             sync.Mutex
	pendingDispatch map[int64]struct{}
	cache           []*batchWithRecords
	cacheSize       uint64
	checkpointer    *checkpoint.Uncapped[*kgo.Record]
	commitFn        func(r *kgo.Record)
	// revoked is set once this partition has been revoked from the consumer
	// (cooperative rebalance) or otherwise lost. Once set, offsets for this
	// partition must never be committed, because the partition may already be
	// owned by another consumer. It is guarded by mut so that the revoked check
	// and the commit within a batch's ack callback are atomic with respect to
	// revocation. See markRevoked for the full rationale.
	revoked bool
	// assignedEpoch is the partitionState epoch at which the consumer group
	// assigned this partition to this member. It is read and written under
	// the partitionState mut.
	assignedEpoch uint64
}

func newPartitionCache(commitFn func(r *kgo.Record)) *partitionCache {
	pt := &partitionCache{
		pendingDispatch: map[int64]struct{}{},
		checkpointer:    checkpoint.NewUncapped[*kgo.Record](),
		commitFn:        commitFn,
	}
	return pt
}

func (p *partitionCache) push(bufferSize, maxBatchSize uint64, batch *batchWithRecords) (pauseFetch bool) {
	p.mut.Lock()
	defer p.mut.Unlock()

	// Calculate new size of the cache
	p.cacheSize += batch.size
	pauseFetch = p.cacheSize >= bufferSize

	if len(p.cache) > 0 {
		// If we have existing batch in the cache and it has spare capacity then
		// collapse as many of our new batch into it as possible.
		indexEnd := len(p.cache) - 1

		for len(batch.b) > 0 && p.cache[indexEnd].size < maxBatchSize {
			nextMsgSize := batch.b[0].size

			if p.cache[indexEnd].size+nextMsgSize > maxBatchSize {
				break
			}

			p.cache[indexEnd].b = append(p.cache[indexEnd].b, batch.b[0])
			p.cache[indexEnd].size += nextMsgSize

			batch.b = batch.b[1:]
			batch.size -= nextMsgSize
		}
	}

	for len(batch.b) > 0 {
		if batch.size <= maxBatchSize {
			p.cache = append(p.cache, batch)
			return
		}

		tmpBatch := &batchWithRecords{}
		for len(batch.b) > 0 {
			nextMsgSize := batch.b[0].size

			if len(tmpBatch.b) > 0 && tmpBatch.size+nextMsgSize > maxBatchSize {
				break
			}

			tmpBatch.b = append(tmpBatch.b, batch.b[0])
			tmpBatch.size += nextMsgSize

			batch.b = batch.b[1:]
			batch.size -= nextMsgSize
		}

		p.cache = append(p.cache, tmpBatch)
	}

	return
}

func (p *partitionCache) pop() *batchWithAckFn {
	p.mut.Lock()
	defer p.mut.Unlock()

	if len(p.cache) == 0 {
		return nil
	}

	// If any batches are in flight and pending dispatch then we do not allow
	// further batches to be popped. This is necessary for ordering guarantees.
	if len(p.pendingDispatch) > 0 {
		return nil
	}

	nextBatch := p.cache[0]
	p.cache = p.cache[1:]

	batchID := nextBatch.b[0].r.Offset
	p.pendingDispatch[batchID] = struct{}{}

	dispatchCounter := int64(len(nextBatch.b))

	outBatch := make(service.MessageBatch, len(nextBatch.b))

	for i := range nextBatch.b {
		var incOnce sync.Once
		outBatch[i] = nextBatch.b[i].m.WithContext(dispatch.CtxOnTriggerSignal(nextBatch.b[i].m.Context(), func() {
			incOnce.Do(func() {
				if atomic.AddInt64(&dispatchCounter, -1) <= 0 {
					p.mut.Lock()
					delete(p.pendingDispatch, batchID)
					p.mut.Unlock()
				}
			})
		}))
	}

	releaseFn := p.checkpointer.Track(nextBatch.b[len(nextBatch.b)-1].r, int64(len(nextBatch.b)))
	onAck := func() {
		p.mut.Lock()
		defer p.mut.Unlock()

		releaseRecord := releaseFn()
		delete(p.pendingDispatch, batchID)
		p.cacheSize -= nextBatch.size

		// Only commit if the partition has not been revoked. After a revoke,
		// franz-go deletes the partition from its uncommitted map once
		// OnPartitionsRevoked returns, so a late MarkCommitRecords here would
		// silently re-insert it and the next autocommit would advance the
		// offset past records the new owner has not yet processed, causing data
		// loss. Holding mut across the revoked check and the commit makes this
		// atomic with respect to markRevoked, which runs before the revoke
		// handler returns.
		if !p.revoked && releaseRecord != nil && *releaseRecord != nil {
			p.commitFn(*releaseRecord)
		}
	}

	return &batchWithAckFn{
		onAck: onAck,
		batch: outBatch,
	}
}

func (p *partitionCache) pauseFetch(limit uint64) (pauseFetch bool) {
	p.mut.Lock()
	pauseFetch = p.cacheSize >= limit
	p.mut.Unlock()
	return
}

// markRevoked flags the partition so that no further offsets are committed for
// it. It must be called before the partition is removed from the tracker during
// a revoke or loss, which happens inside the OnPartitionsRevoked/OnPartitionsLost
// callbacks before franz-go cleans up its own uncommitted state. Because the
// revoked flag is set (and read in the ack callback) under mut, any in-flight
// ack either commits before this returns — and therefore before the revoke
// callback returns and franz-go performs its cleanup — or observes the flag and
// skips the commit entirely. Either way no offset can outlive the revoke and be
// auto-committed for a partition we no longer own.
func (p *partitionCache) markRevoked() {
	p.mut.Lock()
	p.revoked = true
	p.mut.Unlock()
}

//------------------------------------------------------------------------------

type partitionState struct {
	mut    sync.Mutex
	topics map[string]map[int32]*partitionCache

	// groupManaged is set when partitions are handed out by a consumer group.
	// The tracked partitions are then exactly the ones currently assigned to
	// this member: assignTopicPartitions adds them and removeTopicPartitions
	// drops them. Records of any other partition, or of a partition assigned
	// again after they were polled, are discarded by addRecords, see there
	// for why.
	groupManaged bool
	// epoch counts the calls to assignTopicPartitions.
	epoch uint64

	commitFn func(r *kgo.Record)
	log      *service.Logger
}

func newPartitionState(releaseFn func(r *kgo.Record)) *partitionState {
	return &partitionState{
		topics:   map[string]map[int32]*partitionCache{},
		commitFn: releaseFn,
	}
}

func (c *partitionState) pop() *batchWithAckFn {
	c.mut.Lock()
	defer c.mut.Unlock()

	for _, v := range c.topics {
		for _, p := range v {
			if b := p.pop(); b != nil {
				return b
			}
		}
	}
	return nil
}

// addRecords caches records polled when the assignment epoch was epoch.
func (c *partitionState) addRecords(topic string, partition int32, batch *batchWithRecords, epoch, bufferSize, maxBatchSize uint64) (pauseFetch bool) {
	c.mut.Lock()
	defer c.mut.Unlock()

	partCache := c.topics[topic][partition]
	if c.groupManaged && (partCache == nil || partCache.assignedEpoch > epoch) {
		// The records were polled before their partition was revoked or
		// lost, and the rebalance callback ran before they got here. Caching
		// them would put them in a cache that is not flagged as revoked:
		// either a new one for a partition that another member may already
		// own, or the one of a later assignment of the partition to this
		// member, where their ack could commit past records still in flight
		// in the revoked cache. The records were never committed, so whoever
		// owns the partition now reads them again.
		//
		// franz-go drops buffered fetches of revoked partitions, so a poll
		// that returns after an assignment holds only records of it. What
		// remains is a rebalance that completes between a poll returning and
		// assignmentEpoch, which this does not cover.
		if batch != nil && len(batch.b) > 0 {
			reason := "the partition is not assigned to this member"
			if partCache != nil {
				reason = "the partition was assigned again after the records were polled"
			}
			c.log.Debugf("Dropping %v records of topic %v partition %v from offset %v: %v", len(batch.b), topic, partition, batch.b[0].r.Offset, reason)
		}
		return false
	}

	if partCache == nil {
		topicTracker := c.topics[topic]
		if topicTracker == nil {
			topicTracker = map[int32]*partitionCache{}
			c.topics[topic] = topicTracker
		}
		partCache = newPartitionCache(c.commitFn)
		topicTracker[partition] = partCache
	}

	if batch != nil {
		return partCache.push(bufferSize, maxBatchSize, batch)
	}
	return partCache.pauseFetch(bufferSize)
}

// assignTopicPartitions starts tracking partitions the consumer group assigned
// to this member under a new epoch, and from then on restricts addRecords to
// assigned partitions. It must be called from the OnPartitionsAssigned
// callback, which franz-go runs before it fetches from the new partitions. A
// partition that is still assigned keeps its cache and epoch, as its records
// in flight remain valid.
func (c *partitionState) assignTopicPartitions(m map[string][]int32) {
	c.mut.Lock()
	defer c.mut.Unlock()

	c.groupManaged = true
	c.epoch++
	for topic, parts := range m {
		topicTracker := c.topics[topic]
		if topicTracker == nil {
			topicTracker = map[int32]*partitionCache{}
			c.topics[topic] = topicTracker
		}
		for _, part := range parts {
			if topicTracker[part] == nil {
				partCache := newPartitionCache(c.commitFn)
				partCache.assignedEpoch = c.epoch
				topicTracker[part] = partCache
			}
		}
		if len(topicTracker) == 0 {
			delete(c.topics, topic)
		}
	}
}

// assignmentEpoch is taken right after a poll returns and passed to
// addRecords for its records. Taking it before the poll would be wrong:
// PollFetches can block across an assignment and return records of the new
// partitions, which addRecords would then drop.
func (c *partitionState) assignmentEpoch() uint64 {
	c.mut.Lock()
	defer c.mut.Unlock()
	return c.epoch
}

func (c *partitionState) pauseFetch(topic string, partition int32, limit uint64) bool {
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

func (c *partitionState) removeTopicPartitions(m map[string][]int32) {
	c.mut.Lock()
	defer c.mut.Unlock()

	for topicName, lostTopic := range m {
		trackedTopic, exists := c.topics[topicName]
		if !exists {
			continue
		}
		for _, lostPartition := range lostTopic {
			if partCache, exists := trackedTopic[lostPartition]; exists {
				partCache.markRevoked()
			}
			delete(trackedTopic, lostPartition)
		}
		if len(trackedTopic) == 0 {
			delete(c.topics, topicName)
		}
	}
}

func (c *partitionState) tallyActivePartitions(pausedPartitions map[string][]int32) (tally int) {
	c.mut.Lock()
	defer c.mut.Unlock()

	// This may not be 100% accurate, and perhaps even flakey, but as long as
	// we're able to detect 0 active partitions then we're happy.
	for topic, parts := range c.topics {
		tally += (len(parts) - len(pausedPartitions[topic]))
	}
	return
}

//------------------------------------------------------------------------------

// ConnectionTest attempts to test the connection configuration of this input
// without actually consuming data. The connection, if successful, is then
// closed.
func (f *FranzReaderOrdered) ConnectionTest(ctx context.Context) service.ConnectionTestResults {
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
func (f *FranzReaderOrdered) Connect(ctx context.Context) error {
	if f.partState != nil {
		return nil
	}

	if f.shutSig.IsSoftStopSignalled() {
		f.shutSig.TriggerHasStopped()
		return service.ErrEndOfInput
	}

	clientOpts, err := f.clientOpts()
	if err != nil {
		return err
	}

	commitFn := func(*kgo.Record) {}
	if f.consumerGroup != "" {
		commitFn = func(r *kgo.Record) {
			if f.Client == nil {
				return
			}
			f.Client.MarkCommitRecords(r)
		}
	}

	checkpoints := newPartitionState(commitFn)
	checkpoints.groupManaged = f.consumerGroup != ""
	checkpoints.log = f.log
	starts := newFetchStarts(f.consumerGroup, f.uncommittedFromLogStart)

	if f.consumerGroup != "" {
		clientOpts = append(clientOpts,
			kgo.OnPartitionsRevoked(func(rctx context.Context, c *kgo.Client, m map[string][]int32) {
				if commitErr := c.CommitMarkedOffsets(rctx); commitErr != nil {
					f.log.Errorf("Commit error on partition revoke: %v", commitErr)
				}
				checkpoints.removeTopicPartitions(m)
				starts.forget(m)
			}),
			kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
				// No point trying to commit our offsets, just clean up our topic map
				checkpoints.removeTopicPartitions(m)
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

	if f.Client, err = NewFranzClient(ctx, clientOpts...); err != nil {
		return err
	}

	noActivePartitionsBackOff := backoff.NewExponentialBackOff()
	noActivePartitionsBackOff.InitialInterval = time.Microsecond * 50
	noActivePartitionsBackOff.MaxInterval = time.Second
	noActivePartitionsBackOff.MaxElapsedTime = 0

	connErrBackOff := backoff.NewExponentialBackOff()
	connErrBackOff.InitialInterval = time.Millisecond * 100
	connErrBackOff.MaxInterval = time.Second
	connErrBackOff.MaxElapsedTime = 0

	go func() {
		var consumerLag *ConsumerLag
		if f.consumerGroup != "" {
			topicLagGauge := f.res.Metrics().NewGauge(f.lagMetricName, "topic", "partition")
			pendingGauge := f.res.Metrics().NewGauge(InputPendingMetricName)
			consumerLag = NewConsumerLag(f.Client, f.consumerGroup, f.res.Logger(), topicLagGauge, pendingGauge, f.topicLagRefreshPeriod, starts)
			consumerLag.Start()
			defer consumerLag.Stop()
		}
		defer func() {
			f.Client.Close()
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
			fetches := f.Client.PollFetches(stallCtx)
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

			pauseTopicPartitions := map[string][]int32{}
			fetches.EachPartition(func(p kgo.FetchTopicPartition) {
				if len(p.Records) == 0 {
					return
				}
				starts.note(startsGen, p.Topic, p.Partition, p.Records[0].Offset)

				batch := recordsToBatch(p.Records, consumerLag)
				if len(batch.b) == 0 {
					return
				}

				if checkpoints.addRecords(p.Topic, p.Partition, &batch, assignEpoch, f.cacheLimit, f.batchMaxSize) {
					pauseTopicPartitions[p.Topic] = append(pauseTopicPartitions[p.Topic], p.Partition)
				}
			})

			pausedPartitionTopics := f.Client.PauseFetchPartitions(pauseTopicPartitions)
			noActivePartitionsBackOff.Reset()

		noActivePartitions:
			for {
				// Walk all the disabled topic partitions and check whether any
				// of them can be resumed.
				resumeTopicPartitions := map[string][]int32{}
				for pausedTopic, pausedPartitions := range pausedPartitionTopics {
					for _, pausedPartition := range pausedPartitions {
						if !checkpoints.pauseFetch(pausedTopic, pausedPartition, f.cacheLimit) {
							resumeTopicPartitions[pausedTopic] = append(resumeTopicPartitions[pausedTopic], pausedPartition)
						}
					}
				}
				if len(resumeTopicPartitions) > 0 {
					f.Client.ResumeFetchPartitions(resumeTopicPartitions)
				}

				if len(f.consumerGroup) == 0 || len(resumeTopicPartitions) > 0 || checkpoints.tallyActivePartitions(pausedPartitionTopics) > 0 {
					break noActivePartitions
				}

				select {
				case <-time.After(noActivePartitionsBackOff.NextBackOff()):
				case <-closeCtx.Done():
					return
				}

				// Unfortunately we need to re-allocate this in order to
				// correctly analyse paused topic partitions against our active
				// counts. This is because it's possible that were lost our
				// allocation to partitions of a topic, but gained others, since
				// the last call.
				pausedPartitionTopics = f.Client.PauseFetchPartitions(nil)
			}
		}
	}()

	f.partState = checkpoints
	return nil
}

// ReadBatch attempts to extract a batch of messages from the target topics.
func (f *FranzReaderOrdered) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	if f.partState == nil {
		return nil, nil, service.ErrNotConnected
	}

	for {
		if mAck := f.partState.pop(); mAck != nil {
			f.readBackOff.Reset()
			return mAck.batch, func(context.Context, error) error {
				// Res will always be nil because we initialize with service.AutoRetryNacks
				mAck.onAck()
				return nil
			}, nil
		}
		select {
		case <-time.After(f.readBackOff.NextBackOff()):
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

// Close underlying connections.
func (f *FranzReaderOrdered) Close(ctx context.Context) error {
	go func() {
		f.shutSig.TriggerSoftStop()
		if f.partState == nil {
			// We haven't connected, so force the shutdown complete signal.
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
