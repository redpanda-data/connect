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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// ConnectCacheResource is a TransactionCache that decorates a service.Cache
// resource, serializing in-flight transactions as JSON to offload the buffer
// from process memory. Use when large or long-running transactions would
// otherwise exhaust connector memory.
type ConnectCacheResource struct {
	resources          *service.Resources
	cacheName          string
	keyPrefix          string
	maxEvents          int
	discarded          map[sqlredo.TransactionID]struct{}
	log                *service.Logger
	transactionsMetric *service.MetricGauge
	eventsMetric       *service.MetricGauge
	// startSCNs tracks the start SCN of each open transaction. It is used by
	// LowWatermarkSCN to compute a safe checkpoint on commit without scanning
	// the external cache. Bounded by the number of concurrent open transactions.
	// Whilst strictly not needed for durable caches like Redis, it saves a little overhead
	// and is easier to apply to all caches than making them cache specific (given users can
	// configure in-memory cache as part of a cache_resource).
	startSCNs map[sqlredo.TransactionID]uint64
	// runID identifies this instance. Each metadata key stores the runID that
	// wrote it. After a restart, a durable backend (for example Redis) still has
	// the keys of the previous run, and the connector mines their events again.
	// readMetadata deletes those keys, so that the commit does not publish the
	// events two times. If a transaction that this instance has open gets
	// another runID, another running input took over its keys.
	runID string
	// eventless tracks the start SCN of each open transaction that has no
	// events yet, for RangeEventless. After a restart, a transaction is tracked
	// again when its START is mined again. Entries are removed on the first
	// event, commit, rollback or discard.
	eventless map[sqlredo.TransactionID]uint64
}

// NewConnectCacheResource creates a ConnectCacheResource backed by the named
// cache resource.
func NewConnectCacheResource(resources *service.Resources, cfg TransactionCacheConfig, metrics *service.Metrics, log *service.Logger) *ConnectCacheResource {
	return &ConnectCacheResource{
		resources:          resources,
		cacheName:          cfg.CacheName,
		keyPrefix:          cfg.CacheKey,
		maxEvents:          cfg.MaxEvents,
		discarded:          make(map[sqlredo.TransactionID]struct{}),
		startSCNs:          make(map[sqlredo.TransactionID]uint64),
		runID:              uuid.NewString(),
		eventless:          make(map[sqlredo.TransactionID]uint64),
		log:                log,
		transactionsMetric: metrics.NewGauge("oracledb_cdc_transactions_active"),
		eventsMetric:       metrics.NewGauge("oracledb_cdc_transactions_events_inflight"),
	}
}

// StartTransaction initializes a new transaction in the cache. If the transaction
// already exists its accumulated events are left untouched.
func (c *ConnectCacheResource) StartTransaction(ctx context.Context, txnID sqlredo.TransactionID, scn uint64) error {
	if _, discarded := c.discarded[txnID]; discarded {
		return nil
	}

	var (
		existing *serializedTransactionMetadata
		err      error
	)
	if existing, err = c.readMetadata(ctx, txnID); err != nil {
		return fmt.Errorf("checking for existing transaction %s: %w", txnID, err)
	} else if existing != nil {
		if _, tracked := c.startSCNs[txnID]; tracked {
			return nil
		}
		if existing.EventCount > 0 {
			c.startSCNs[txnID] = existing.SCN
			return nil
		}
		// Metadata of this run that is no longer tracked, as after a commit
		// that could not delete its keys: track it so it is replayed and holds
		// the checkpoint. The gauge counts it here because the commit or
		// rollback decrements it.
		if _, tracked := c.eventless[txnID]; !tracked {
			c.eventless[txnID] = existing.SCN
			c.transactionsMetric.Incr(1)
		}
		return nil
	}

	metaData := &serializedTransactionMetadata{ID: txnID, SCN: scn, EventCount: 0, RunID: c.runID}
	data, err := json.Marshal(metaData)
	if err != nil {
		return fmt.Errorf("serializing transaction metadata %s: %w", txnID, err)
	}

	var setErr error
	if err := c.resources.AccessCache(ctx, c.cacheName, func(cache service.Cache) {
		setErr = cache.Set(ctx, c.toMetaKey(txnID), data, nil)
	}); err != nil {
		return fmt.Errorf("accessing cache for transaction %s: %w", txnID, err)
	}
	if setErr != nil {
		return fmt.Errorf("storing transaction metadata %s: %w", txnID, setErr)
	}
	c.eventless[txnID] = scn
	c.transactionsMetric.Incr(1)
	return nil
}

// AddEvent writes a DML event to its own cache key and updates the transaction
// metadata counter. Each call is O(1): one constant-size event key write plus
// one constant-size metadata key update, regardless of how many events the
// transaction has already accumulated.
func (c *ConnectCacheResource) AddEvent(ctx context.Context, txnID sqlredo.TransactionID, scn uint64, event *sqlredo.DMLEvent) error {
	if _, discarded := c.discarded[txnID]; discarded {
		return nil
	}

	var (
		m   *serializedTransactionMetadata
		err error
	)
	if m, err = c.readMetadata(ctx, txnID); err != nil {
		return fmt.Errorf("reading transaction metadata %s: %w", txnID, err)
	}

	if m == nil {
		// Expected after a restart (see InMemoryCache.AddEvent).
		c.log.Debugf("Starting transaction %s at SCN %d, its START is before the resume position", txnID, scn)
		m = &serializedTransactionMetadata{ID: txnID, SCN: scn, EventCount: 0, RunID: c.runID}
		c.startSCNs[txnID] = scn
		c.transactionsMetric.Incr(1)
	} else {
		if _, exists := c.startSCNs[txnID]; !exists {
			c.startSCNs[txnID] = m.SCN
		}
	}

	evData, err := marshalEvent(event)
	if err != nil {
		return fmt.Errorf("serializing event for transaction %s: %w", txnID, err)
	}
	var setErr error
	if err := c.resources.AccessCache(ctx, c.cacheName, func(cache service.Cache) {
		setErr = cache.Set(ctx, c.toEventKey(txnID, m.EventCount), evData, nil)
	}); err != nil {
		return fmt.Errorf("accessing cache for event %d of transaction %s: %w", m.EventCount, txnID, err)
	}
	if setErr != nil {
		return fmt.Errorf("writing event %d for transaction %s: %w", m.EventCount, txnID, setErr)
	}

	// The check comes before any state or gauge change. If the discard fails
	// the cycle is retried with the metadata still at the old count, so the
	// retry writes this event key again and discards once. The key written
	// above is deleted by that discard (and by a replay reset, or overwritten
	// when the replay reaches the same index).
	if m.EventCount++; c.maxEvents > 0 && m.EventCount > c.maxEvents {
		// The gauge has not counted the new event; discard still deletes its key.
		if err := c.discard(ctx, txnID, m.EventCount-1); err != nil {
			return fmt.Errorf("discarding transaction %s over the event limit: %w", txnID, err)
		}
		// Logged after the discard succeeds so a retry does not repeat it.
		c.log.Warnf("Transaction %s exceeded max event buffer of %d events, discarded", txnID, c.maxEvents)
		return nil
	}
	c.eventsMetric.Incr(1)
	delete(c.eventless, txnID)

	metaData, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("serializing updated metadata for transaction %s: %w", txnID, err)
	}

	var updateErr error
	if err := c.resources.AccessCache(ctx, c.cacheName, func(cache service.Cache) {
		updateErr = cache.Set(ctx, c.toMetaKey(txnID), metaData, nil)
	}); err != nil {
		return fmt.Errorf("accessing cache to update metadata for transaction %s: %w", txnID, err)
	}
	if updateErr != nil {
		return fmt.Errorf("updating metadata for transaction %s: %w", txnID, updateErr)
	}
	return nil
}

// GetTransaction retrieves the transaction with the given ID by reading the
// metadata key for the event count and then fetching each event key in order.
// Returns (nil, nil) if the transaction is not found.
// Returns (nil, err) on a cache backend error or unmarshal failure.
func (c *ConnectCacheResource) GetTransaction(ctx context.Context, txnID sqlredo.TransactionID) (*Transaction, error) {
	var (
		m   *serializedTransactionMetadata
		err error
	)
	if m, err = c.readMetadata(ctx, txnID); err != nil {
		return nil, fmt.Errorf("reading transaction metadata %s: %w", txnID, err)
	}
	if m == nil {
		return nil, nil
	}

	events := make([]*sqlredo.DMLEvent, m.EventCount)
	var readErr error
	if err := c.resources.AccessCache(ctx, c.cacheName, func(cache service.Cache) {
		for i := range m.EventCount {
			data, err := cache.Get(ctx, c.toEventKey(txnID, i))
			if err != nil {
				if errors.Is(err, service.ErrKeyNotFound) {
					readErr = fmt.Errorf("event %d of transaction %s not found (cache eviction?)", i, txnID)
				} else {
					readErr = fmt.Errorf("reading event %d of transaction %s: %w", i, txnID, err)
				}
				return
			}
			ev, err := unmarshalEvent(data)
			if err != nil {
				readErr = fmt.Errorf("deserializing event %d of transaction %s: %w", i, txnID, err)
				return
			}
			events[i] = ev
		}
	}); err != nil {
		return nil, err
	}
	if readErr != nil {
		return nil, readErr
	}

	return &Transaction{ID: m.ID, SCN: m.SCN, Events: events}, nil
}

// DiscardTransaction deletes the stored events of the transaction and ignores
// its later events until it commits or rolls back. Like the event limit, the
// discard is remembered in memory only.
//
// It returns an error if the keys cannot be read or deleted. The transaction is
// then not marked discarded and the in-memory state and gauges are as they
// were, so a retry deletes the same keys.
func (c *ConnectCacheResource) DiscardTransaction(ctx context.Context, txnID sqlredo.TransactionID) error {
	m, err := c.readMetadata(ctx, txnID)
	if err != nil {
		return fmt.Errorf("reading metadata for discarding transaction %s: %w", txnID, err)
	}
	if m == nil {
		delete(c.startSCNs, txnID)
		delete(c.eventless, txnID)
		c.discarded[txnID] = struct{}{}
		return nil
	}
	if err := c.discard(ctx, txnID, m.EventCount); err != nil {
		return fmt.Errorf("discarding transaction %s: %w", txnID, err)
	}
	return nil
}

// IsDiscarded reports whether the transaction was discarded and has not yet
// committed or rolled back. It does no I/O.
func (c *ConnectCacheResource) IsDiscarded(txnID sqlredo.TransactionID) bool {
	_, discarded := c.discarded[txnID]
	return discarded
}

// discard deletes the keys of the transaction, then drops its in-memory state
// and marks it discarded. eventCount is the number of events the gauge counts
// for it.
//
// If the key deletion fails it returns the error and changes nothing else. The
// discarded mark is the only thing that stops the buffered events from being
// published at COMMIT, so it must not be set while the metadata can survive.
func (c *ConnectCacheResource) discard(ctx context.Context, txnID sqlredo.TransactionID, eventCount int) error {
	if err := c.deleteTransactionKeys(ctx, txnID, eventCount); err != nil {
		return fmt.Errorf("deleting keys of transaction %s: %w", txnID, err)
	}
	c.eventsMetric.Decr(int64(eventCount))
	delete(c.startSCNs, txnID)
	delete(c.eventless, txnID)
	c.transactionsMetric.Decr(1)
	c.discarded[txnID] = struct{}{}
	return nil
}

// CommitTransaction removes the committed transaction from the cache. If it
// returns an error, the in-memory state and gauges are as they were.
func (c *ConnectCacheResource) CommitTransaction(ctx context.Context, txnID sqlredo.TransactionID) error {
	var (
		m   *serializedTransactionMetadata
		err error
	)
	if m, err = c.readMetadata(ctx, txnID); err != nil {
		return fmt.Errorf("reading metadata for committing transaction %s: %w", txnID, err)
	} else if m == nil {
		c.forget(txnID)
		return nil
	}
	c.eventsMetric.Decr(int64(m.EventCount))
	c.forget(txnID)
	if err := c.deleteTransactionKeys(ctx, txnID, m.EventCount); err != nil {
		c.log.Errorf("Failed to delete keys of committed transaction %s: %v", txnID, err)
	}
	c.transactionsMetric.Decr(1)

	return nil
}

// forget drops the in-memory state of a transaction that ended.
func (c *ConnectCacheResource) forget(txnID sqlredo.TransactionID) {
	delete(c.discarded, txnID)
	delete(c.startSCNs, txnID)
	delete(c.eventless, txnID)
}

// RollbackTransaction removes the rolled-back transaction from the cache,
// discarding all buffered events. It returns an error if the keys cannot be
// deleted. The in-memory state and gauges are then left as they were, so a
// retry deletes the same keys.
func (c *ConnectCacheResource) RollbackTransaction(ctx context.Context, txnID sqlredo.TransactionID) error {
	var (
		meta *serializedTransactionMetadata
		err  error
	)
	if meta, err = c.readMetadata(ctx, txnID); err != nil {
		return fmt.Errorf("reading metadata for rolling back transaction %s: %w", txnID, err)
	}
	if meta != nil {
		if err := c.deleteTransactionKeys(ctx, txnID, meta.EventCount); err != nil {
			return fmt.Errorf("deleting keys for rolling back transaction %s: %w", txnID, err)
		}
		c.eventsMetric.Decr(int64(meta.EventCount))
		c.transactionsMetric.Decr(1)
	}
	delete(c.discarded, txnID)
	delete(c.startSCNs, txnID)
	delete(c.eventless, txnID)
	return nil
}

// LowWatermarkSCN returns the lowest start SCN among all currently open
// (uncommitted) transactions, excluding excludeTxnID. Returns math.MaxUint64
// if no other open transactions exist.
func (c *ConnectCacheResource) LowWatermarkSCN(excludeTxnID sqlredo.TransactionID) uint64 {
	lowestOpenSCN := uint64(math.MaxUint64)
	for id, scn := range c.startSCNs {
		if id != excludeTxnID {
			lowestOpenSCN = min(lowestOpenSCN, scn)
		}
	}
	return lowestOpenSCN
}

// OpenTransactions returns the start SCNs of the transactions that
// LowWatermarkSCN counts.
func (c *ConnectCacheResource) OpenTransactions() map[sqlredo.TransactionID]uint64 {
	return maps.Clone(c.startSCNs)
}

// RangeEventless calls fn for each open transaction with no events. After a
// restart, a transaction is tracked again once its START is mined, which the
// checkpoint held below it makes happen.
func (c *ConnectCacheResource) RangeEventless(fn func(txnID sqlredo.TransactionID, scn uint64)) {
	for id, scn := range c.eventless {
		fn(id, scn)
	}
}

// IncludeInLowWatermark starts tracking the start SCN of an open transaction
// so that LowWatermarkSCN counts it even without DML events.
func (c *ConnectCacheResource) IncludeInLowWatermark(ctx context.Context, txnID sqlredo.TransactionID) error {
	if _, discarded := c.discarded[txnID]; discarded {
		return nil
	}
	if _, tracked := c.startSCNs[txnID]; tracked {
		return nil
	}
	m, err := c.readMetadata(ctx, txnID)
	if err != nil {
		return fmt.Errorf("reading transaction metadata %s: %w", txnID, err)
	}
	if m == nil {
		return nil
	}
	c.startSCNs[txnID] = m.SCN
	return nil
}

func (c *ConnectCacheResource) toMetaKey(txnID sqlredo.TransactionID) string {
	return c.keyPrefix + ":meta:" + string(txnID)
}

func (c *ConnectCacheResource) toEventKey(txnID sqlredo.TransactionID, seqno int) string {
	return c.keyPrefix + ":evt:" + string(txnID) + ":" + strconv.Itoa(seqno)
}

// readMetadata fetches and deserializes the metadata key for txnID.
// Returns (nil, nil) if the key does not exist or an earlier run wrote it (see
// runID). Returns an error, and deletes nothing, if this instance has the
// transaction open and another input wrote the key.
func (c *ConnectCacheResource) readMetadata(ctx context.Context, txnID sqlredo.TransactionID) (*serializedTransactionMetadata, error) {
	var (
		meta   *serializedTransactionMetadata
		getErr error
	)
	if err := c.resources.AccessCache(ctx, c.cacheName, func(cache service.Cache) {
		data, err := cache.Get(ctx, c.toMetaKey(txnID))
		if err != nil {
			getErr = err
			return
		}
		meta, getErr = unmarshalMetadata(data)
	}); err != nil {
		return nil, err
	}
	if getErr != nil {
		if errors.Is(getErr, service.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, getErr
	}
	if meta.RunID != c.runID {
		// This instance deleted its keys when it discarded the transaction and
		// has written none since, so these belong to another running input.
		if _, discarded := c.discarded[txnID]; discarded {
			return nil, nil
		}
		// This instance wrote the key when it opened the transaction, so
		// another input replaced it later. If both continued, each could
		// delete the events of the other, and no input would publish them. An
		// error restarts this input from a checkpoint below the START.
		_, hasEvents := c.startSCNs[txnID]
		_, isEventless := c.eventless[txnID]
		if hasEvents || isEventless {
			return nil, fmt.Errorf("another running oracledb_cdc input uses the same transaction_cache %q and transaction_cache_key %q and replaced the stored data of open transaction %s",
				c.cacheName, c.keyPrefix, txnID)
		}
		// Keys from an earlier run (see runID). Metadata from a version
		// without RunID has "" and is also dropped.
		c.log.Debugf("Deleting transaction %s with %d events left in the cache by an earlier run", txnID, meta.EventCount)
		if err := c.deleteTransactionKeys(ctx, txnID, meta.EventCount); err != nil {
			return nil, fmt.Errorf("deleting keys left by an earlier run: %w", err)
		}
		return nil, nil
	}
	return meta, nil
}

// deleteTransactionKeys deletes the event keys 0..eventCount plus the metadata
// key for txnID in a single AccessCache call. Index eventCount is included
// because AddEvent writes an event key before it updates the metadata, so a
// failure in between leaves a key there that no count covers. The metadata key
// goes last, so after a partial failure a retry still knows the event count. A
// missing key is not an error.
func (c *ConnectCacheResource) deleteTransactionKeys(ctx context.Context, txnID sqlredo.TransactionID, eventCount int) error {
	var delErr error
	if err := c.resources.AccessCache(ctx, c.cacheName, func(cache service.Cache) {
		for i := 0; i <= eventCount; i++ {
			if err := deleteKey(ctx, cache, c.toEventKey(txnID, i)); err != nil {
				delErr = fmt.Errorf("deleting event key %d: %w", i, err)
				return
			}
		}
		if err := deleteKey(ctx, cache, c.toMetaKey(txnID)); err != nil {
			delErr = fmt.Errorf("deleting metadata key: %w", err)
		}
	}); err != nil {
		return fmt.Errorf("accessing cache: %w", err)
	}
	return delErr
}

// deleteKey deletes key and treats a missing key as success. Caches disagree
// on the error Delete returns for a missing key (file returns the filesystem
// error, gcp_cloud_storage and couchbase their client's not-found error), but
// Get returns service.ErrKeyNotFound on all of them, so a failed delete is
// confirmed with a Get.
func deleteKey(ctx context.Context, cache service.Cache, key string) error {
	err := cache.Delete(ctx, key)
	if err == nil || errors.Is(err, service.ErrKeyNotFound) {
		return nil
	}
	if _, getErr := cache.Get(ctx, key); errors.Is(getErr, service.ErrKeyNotFound) {
		return nil
	}
	return err
}

// Serialise DLMEvent.Data and OldValues to ensure the types survive
// plain encoding/json roundtrip by wrapping them in a typedVal.

const (
	typeString = "s"
	typeInt64  = "i"
	typeNumber = "n" // json.Number — stored as its string representation
	typeBytes  = "b" // base64-encoded
	typeTime   = "t" // RFC3339Nano
	typeNull   = "z"
)

type typedVal struct {
	T string `json:"t"`
	V any    `json:"v,omitempty"`
}

func encodeVal(v any) typedVal {
	switch val := v.(type) {
	case string:
		return typedVal{T: typeString, V: val}
	case int64:
		// Store as string to avoid float64 precision loss during JSON round-trip:
		// values above 2^53 cannot be represented exactly as float64.
		return typedVal{T: typeInt64, V: strconv.FormatInt(val, 10)}
	case json.Number:
		return typedVal{T: typeNumber, V: string(val)}
	case []byte:
		return typedVal{T: typeBytes, V: base64.StdEncoding.EncodeToString(val)}
	case time.Time:
		return typedVal{T: typeTime, V: val.Format(time.RFC3339Nano)}
	case nil:
		return typedVal{T: typeNull}
	default:
		// Fallback for any future types; loses fidelity but doesn't panic.
		return typedVal{T: typeString, V: fmt.Sprintf("%v", val)}
	}
}

func decodeVal(tv typedVal) (any, error) {
	var (
		val string
		ok  bool
	)
	switch tv.T {
	case typeNull:
		return nil, nil
	case typeString:
		if val, ok = tv.V.(string); !ok {
			return nil, fmt.Errorf("expected string, got %T", tv.V)
		}
		return val, nil
	case typeInt64:
		if val, ok = tv.V.(string); !ok {
			return nil, fmt.Errorf("expected string for int64, got %T", tv.V)
		}
		return strconv.ParseInt(val, 10, 64)
	case typeNumber:
		if val, ok = tv.V.(string); !ok {
			return nil, fmt.Errorf("expected string for json.Number, got %T", tv.V)
		}
		return json.Number(val), nil
	case typeBytes:
		if val, ok = tv.V.(string); !ok {
			return nil, fmt.Errorf("expected string for bytes, got %T", tv.V)
		}
		return base64.StdEncoding.DecodeString(val)
	case typeTime:
		if val, ok = tv.V.(string); !ok {
			return nil, fmt.Errorf("expected string for time, got %T", tv.V)
		}
		return time.Parse(time.RFC3339Nano, val)
	default:
		return nil, fmt.Errorf("unknown type tag %q", tv.T)
	}
}

type serializedMap map[string]typedVal

func encodeMap(m map[string]any) serializedMap {
	if m == nil {
		return nil
	}
	out := make(serializedMap, len(m))
	for k, v := range m {
		out[k] = encodeVal(v)
	}
	return out
}

func decodeMap(sm serializedMap) (map[string]any, error) {
	if sm == nil {
		return nil, nil
	}
	out := make(map[string]any, len(sm))
	for k, tv := range sm {
		v, err := decodeVal(tv)
		if err != nil {
			return nil, fmt.Errorf("decoding key %q: %w", k, err)
		}
		out[k] = v
	}
	return out, nil
}

type serializedDMLEvent struct {
	Operation     sqlredo.Operation     `json:"op"`
	Schema        string                `json:"schema"`
	Table         string                `json:"table"`
	SQLRedo       string                `json:"sql"`
	Data          serializedMap         `json:"data"`
	OldValues     serializedMap         `json:"old"`
	Timestamp     time.Time             `json:"ts"`
	TransactionID sqlredo.TransactionID `json:"txn_id"`
	Username      string                `json:"username"`
	RSID          string                `json:"rs_id,omitempty"`
	SSN           int64                 `json:"ssn,omitempty"`
}

type serializedTransactionMetadata struct {
	ID         sqlredo.TransactionID `json:"id"`
	SCN        uint64                `json:"scn"`
	EventCount int                   `json:"count"`
	// RunID is the ConnectCacheResource.runID of the instance that wrote the
	// key.
	RunID string `json:"run,omitempty"`
}

func unmarshalMetadata(data []byte) (*serializedTransactionMetadata, error) {
	var m serializedTransactionMetadata
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func marshalEvent(ev *sqlredo.DMLEvent) ([]byte, error) {
	se := serializedDMLEvent{
		Operation:     ev.Operation,
		Schema:        ev.Schema,
		Table:         ev.Table,
		SQLRedo:       ev.SQLRedo,
		Data:          encodeMap(ev.Data),
		OldValues:     encodeMap(ev.OldValues),
		Timestamp:     ev.Timestamp,
		TransactionID: ev.TransactionID,
		Username:      ev.Username,
		RSID:          ev.RSID,
		SSN:           ev.SSN,
	}
	return json.Marshal(se)
}

func unmarshalEvent(data []byte) (*sqlredo.DMLEvent, error) {
	var se serializedDMLEvent
	if err := json.Unmarshal(data, &se); err != nil {
		return nil, err
	}
	dataMap, err := decodeMap(se.Data)
	if err != nil {
		return nil, fmt.Errorf("event data: %w", err)
	}
	oldMap, err := decodeMap(se.OldValues)
	if err != nil {
		return nil, fmt.Errorf("event old_values: %w", err)
	}
	return &sqlredo.DMLEvent{
		Operation:     se.Operation,
		Schema:        se.Schema,
		Table:         se.Table,
		SQLRedo:       se.SQLRedo,
		Data:          dataMap,
		OldValues:     oldMap,
		Timestamp:     se.Timestamp,
		TransactionID: se.TransactionID,
		Username:      se.Username,
		RSID:          se.RSID,
		SSN:           se.SSN,
	}, nil
}
