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

package exports_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// decodeErrorText is in the error schema_registry_decode gives a record that
// is not schema-registry framed.
const decodeErrorText = "magic byte"

// processed is one message as it leaves a set of the config's processors.
type processed struct {
	content []byte
	err     error
	meta    map[string]string
}

// record is one Kafka record handed to the processors, with the metadata the
// redpanda input sets that the config reads.
type record struct {
	value     []byte
	timestamp time.Time
}

// TestPipelineProcessors runs the config's processors in-process, with an
// in-memory schema registry and no broker or bucket, over the fixtures and
// over records the fixtures do not contain.
func TestPipelineProcessors(t *testing.T) {
	md, schema := compileAuditEvent(t)
	const schemaID = 1
	srURL := runMockSchemaRegistry(t, schemaID, schema)
	encode := auditEventEncoder(t, md, schemaID)
	inputs := map[string]string{
		"REDPANDA_SCHEMA_REGISTRY_URL":            srURL,
		"secrets.AUDIT_LOG_EXPORT_KAFKA_USERNAME": kafkaUser,
		"secrets.AUDIT_LOG_EXPORT_KAFKA_PASSWORD": kafkaPass,
	}
	pipeline, batching := configProcessorGroups(t)

	fixtures := loadFixtures(t, "testdata/events.jsonl")
	expected := loadNDJSON(t, "testdata/expected.ndjson")
	produced := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)

	// withTime returns a copy of the first fixture with its time replaced
	// (or removed, for nil) and a metadata.uid of its own.
	withTime := func(t *testing.T, uid string, at *time.Time) []byte {
		t.Helper()
		var ev map[string]any
		require.NoError(t, json.Unmarshal(fixtures[0].Event, &ev))
		ev["metadata"].(map[string]any)["uid"] = uid
		delete(ev, "time")
		if at != nil {
			ev["time"] = strconv.FormatInt(at.UnixMilli(), 10)
		}
		raw, err := json.Marshal(ev)
		require.NoError(t, err)
		return encode(raw)
	}

	t.Run("fixtures", func(t *testing.T) {
		var in []record
		for _, fx := range fixtures {
			in = append(in, record{value: encode(fx.Event), timestamp: produced})
		}
		out := runProcessors(t, pipeline, inputs, in)
		require.Len(t, out, 1)
		var got []map[string]any
		for _, msg := range out[0] {
			require.NoError(t, msg.err)
			rec := decodeRecord(t, msg.content)
			assert.Equal(t, eventDate(t, rec), msg.meta["event_date"], "record %s", recordUID(t, rec))
			got = append(got, rec)
		}
		assertSameRecords(t, expected, got)
	})

	t.Run("undecodable record among good ones", func(t *testing.T) {
		out := runProcessors(t, pipeline, inputs, []record{
			{value: encode(fixtures[0].Event), timestamp: produced},
			{value: []byte("not a protobuf audit event"), timestamp: produced},
			{value: encode(fixtures[1].Event), timestamp: produced},
		})
		require.Len(t, out, 1)
		require.Len(t, out[0], 3)
		require.NoError(t, out[0][0].err)
		require.NoError(t, out[0][2].err)
		// The decode error, not an error from the mapping that would
		// otherwise run on the undecoded bytes.
		require.ErrorContains(t, out[0][1].err, decodeErrorText)
		assert.Equal(t, "not a protobuf audit event", string(out[0][1].content), "a failed record is left as it arrived")
	})

	t.Run("event without time", func(t *testing.T) {
		out := runProcessors(t, pipeline, inputs, []record{{value: withTime(t, "no-time", nil), timestamp: produced}})
		require.Len(t, out, 1)
		require.Len(t, out[0], 1)
		require.NoError(t, out[0][0].err)
		assert.NotContains(t, decodeRecord(t, out[0][0].content), "time", "the event is exported as produced")
		assert.Equal(t, "2026/11/02", out[0][0].meta["event_date"], "filed under the date the record was produced")
	})

	t.Run("batch spanning midnight", func(t *testing.T) {
		// Interleaved, as a batch that mixes partitions is.
		before := time.Date(2026, 11, 2, 23, 59, 59, 999e6, time.UTC)
		after := time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)
		out := runProcessors(t, append(pipeline, batching...), inputs, []record{
			{value: withTime(t, "before-1", &before), timestamp: produced},
			{value: withTime(t, "after-1", &after), timestamp: produced},
			{value: withTime(t, "before-2", &before), timestamp: produced},
			{value: withTime(t, "after-2", &after), timestamp: produced},
			{value: withTime(t, "after-3", &after), timestamp: produced},
		})
		// One object per date, each holding only that date's events.
		uidsByDate := map[string][]string{}
		for _, batch := range out {
			require.Len(t, batch, 1, "each date's events are archived into one message")
			msg := batch[0]
			require.NoError(t, msg.err)
			gz, err := gzip.NewReader(bytes.NewReader(msg.content))
			require.NoError(t, err)
			records := decodeNDJSON(t, gz, "object")
			date := msg.meta["event_date"]
			assert.Equal(t, strconv.Itoa(len(records)), msg.meta["batch_count"], "date %s", date)
			assert.NotEmpty(t, msg.meta["batch_hash"])
			for _, rec := range records {
				assert.Equal(t, date, eventDate(t, rec), "record %s", recordUID(t, rec))
				uidsByDate[date] = append(uidsByDate[date], recordUID(t, rec))
			}
		}
		assert.Equal(t, map[string][]string{
			"2026/11/02": {"before-1", "before-2"},
			"2026/11/03": {"after-1", "after-2", "after-3"},
		}, uidsByDate)
	})
}

// runProcessors pushes the records as one batch through the given processors
// and returns the batches that come out.
func runProcessors(t *testing.T, processors []string, inputs map[string]string, records []record) [][]processed {
	t.Helper()
	sb := service.NewStreamBuilder()
	sb.SetLogger(slog.New(slog.DiscardHandler))
	sb.SetEnvVarLookupFunc(func(key string) (string, bool) {
		v, ok := inputs[key]
		return v, ok
	})
	push, err := sb.AddBatchProducerFunc()
	require.NoError(t, err)
	for _, p := range processors {
		require.NoError(t, sb.AddProcessorYAML(p))
	}
	var (
		mu  sync.Mutex
		out [][]processed
	)
	require.NoError(t, sb.AddBatchConsumerFunc(func(_ context.Context, batch service.MessageBatch) error {
		got := make([]processed, len(batch))
		for i, m := range batch {
			content, err := m.AsBytes()
			if err != nil {
				return err
			}
			got[i] = processed{content: content, err: m.GetError(), meta: map[string]string{}}
			_ = m.MetaWalk(func(k, v string) error {
				got[i].meta[k] = v
				return nil
			})
		}
		mu.Lock()
		defer mu.Unlock()
		out = append(out, got)
		return nil
	}))
	stream, err := sb.Build()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- stream.Run(ctx) }()

	batch := make(service.MessageBatch, len(records))
	for i, r := range records {
		batch[i] = service.NewMessage(r.value)
		batch[i].MetaSetMut("kafka_topic", topic)
		batch[i].MetaSetMut("kafka_partition", 0)
		batch[i].MetaSetMut("kafka_offset", i)
		batch[i].MetaSetMut("kafka_timestamp_ms", r.timestamp.UnixMilli())
	}
	require.NoError(t, push(ctx, batch))
	require.NoError(t, stream.StopWithin(30*time.Second))
	cancel()
	requireCleanRun(t, <-runErr)

	mu.Lock()
	defer mu.Unlock()
	return out
}

func decodeRecord(t *testing.T, content []byte) map[string]any {
	t.Helper()
	var rec map[string]any
	require.NoError(t, json.Unmarshal(content, &rec), "not JSON: %s", content)
	return rec
}
