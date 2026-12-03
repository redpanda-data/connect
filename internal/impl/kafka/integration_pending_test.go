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

package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/kafka"
)

// pendingRecorder is a metrics exporter that records every value set on the
// input pending gauge and ignores everything else.
type pendingRecorder struct {
	mut  sync.Mutex
	sets []int64
}

type pendingRecorderStat struct{ r *pendingRecorder }

func (pendingRecorderStat) Incr(int64)   {}
func (pendingRecorderStat) Timing(int64) {}
func (s pendingRecorderStat) Set(v int64) {
	if s.r != nil {
		s.r.record(v)
	}
}

func (r *pendingRecorder) record(v int64) {
	r.mut.Lock()
	defer r.mut.Unlock()
	r.sets = append(r.sets, v)
}

func (r *pendingRecorder) values() []int64 {
	r.mut.Lock()
	defer r.mut.Unlock()
	return slices.Clone(r.sets)
}

func (*pendingRecorder) NewCounterCtor(string, ...string) service.MetricsExporterCounterCtor {
	return func(...string) service.MetricsExporterCounter { return pendingRecorderStat{} }
}

func (*pendingRecorder) NewTimerCtor(string, ...string) service.MetricsExporterTimerCtor {
	return func(...string) service.MetricsExporterTimer { return pendingRecorderStat{} }
}

func (r *pendingRecorder) NewGaugeCtor(name string, _ ...string) service.MetricsExporterGaugeCtor {
	if name != kafka.InputPendingMetricName {
		return func(...string) service.MetricsExporterGauge { return pendingRecorderStat{} }
	}
	return func(...string) service.MetricsExporterGauge { return pendingRecorderStat{r: r} }
}

func (*pendingRecorder) Close(context.Context) error { return nil }

// pendingFromLatest is a redpanda input on a new consumer group that starts
// at the end of a topic already holding 50 records, which the input never
// reads and so must never show as pending.
type pendingFromLatest struct {
	t        *testing.T
	topic    string
	group    string
	producer *kgo.Client
	adm      *kadm.Client
	recorder *pendingRecorder
}

const recordsBeforeStart = 50

func startPendingFromLatest(t *testing.T, unordered bool, output string) *pendingFromLatest {
	t.Helper()

	brokerAddr, _ := sharedRedpanda(t)
	id := fmt.Sprintf("%s-%d", strings.NewReplacer("/", "-", "=", "-").Replace(t.Name()), time.Now().UnixNano())
	p := &pendingFromLatest{t: t, topic: "topic-" + id, group: "group-" + id, recorder: &pendingRecorder{}}
	require.NoError(t, createKafkaTopic(t.Context(), brokerAddr, id, 1))

	var err error
	p.producer, err = kgo.NewClient(kgo.SeedBrokers(brokerAddr), kgo.DefaultProduceTopic(p.topic))
	require.NoError(t, err)
	t.Cleanup(p.producer.Close)
	p.adm = kadm.NewClient(p.producer)
	require.NoError(t, p.produce(recordsBeforeStart))

	env := service.NewEnvironment()
	require.NoError(t, env.RegisterMetricsExporter("pending_recorder", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
			return p.recorder, nil
		}))
	sb := env.NewStreamBuilder()
	require.NoError(t, sb.SetYAML(fmt.Sprintf(`
input:
  redpanda:
    seed_brokers: [ %s ]
    topics: [ %s ]
    consumer_group: %s
    start_offset: latest
    commit_period: 100ms
    topic_lag_refresh_period: 100ms
    unordered_processing:
      enabled: %t
output:
  %s
metrics:
  pending_recorder: {}
`, brokerAddr, p.topic, p.group, unordered, output)))
	require.NoError(t, sb.SetLoggerYAML(`level: OFF`))
	stream, err := sb.Build()
	require.NoError(t, err)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := stream.Run(context.Background()); err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("stream exited unexpectedly: %v", err)
		}
	}()
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		assert.NoError(t, stream.Stop(stopCtx))
		<-done
	})

	require.Eventually(t, func() bool {
		groups, err := p.adm.DescribeGroups(t.Context(), p.group)
		if err != nil {
			return false
		}
		g := groups[p.group]
		return g.State == "Stable" && len(g.Members) == 1
	}, 30*time.Second, 50*time.Millisecond, "the input joins the group")
	require.Eventually(t, func() bool {
		return len(p.recorder.values()) > 0
	}, 10*time.Second, 50*time.Millisecond, "the pending gauge is set before the first commit")
	assert.Equal(t, []int64{0}, slices.Compact(p.recorder.values()), "nothing is pending before the input fetched a record")
	return p
}

func (p *pendingFromLatest) produce(n int) error {
	for i := range n {
		if err := p.producer.ProduceSync(p.t.Context(), &kgo.Record{Value: fmt.Appendf(nil, "%d", i)}).FirstErr(); err != nil {
			return err
		}
	}
	return nil
}

func (p *pendingFromLatest) last() int64 {
	v := p.recorder.values()
	if len(v) == 0 {
		return -1
	}
	return v[len(v)-1]
}

// settled waits for the gauge to hold one value over several refreshes, as
// it trails the records produced by up to a refresh, and returns that value.
func (p *pendingFromLatest) settled() int64 {
	p.t.Helper()
	var v int64
	require.Eventually(p.t, func() bool {
		v = p.last()
		time.Sleep(500 * time.Millisecond)
		return p.last() == v
	}, 10*time.Second, 50*time.Millisecond, "the pending gauge settles")
	return v
}

// produceUntil produces one record at a time until cond holds. The input
// resolves its start offset some time after the join and skips any record
// produced before that, so a fixed number of records is not enough.
func (p *pendingFromLatest) produceUntil(cond func() bool, msg string) {
	p.t.Helper()
	var produceErr error
	require.Eventually(p.t, func() bool {
		if produceErr = p.produce(1); produceErr != nil {
			return false
		}
		return cond()
	}, 30*time.Second, 200*time.Millisecond, msg)
	require.NoError(p.t, produceErr)
}

func (p *pendingFromLatest) assertNeverOldRecords() {
	p.t.Helper()
	for _, v := range p.recorder.values() {
		assert.Less(p.t, v, int64(recordsBeforeStart), "the records before the start are never pending: %v", p.recorder.values())
	}
}

func TestIntegrationPendingFromLatestWithoutCommit(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	t.Run("output delivers", func(t *testing.T) {
		t.Parallel()

		t.Log("Given: a topic with 50 records and a new group that starts at the latest offset")
		p := startPendingFromLatest(t, false, "drop: {}")

		t.Log("When: the input commits a record produced after its start")
		p.produceUntil(func() bool {
			offsets, err := p.adm.FetchOffsets(t.Context(), p.group)
			if err != nil {
				return false
			}
			o, ok := offsets.Lookup(p.topic, 0)
			return ok && o.At > recordsBeforeStart
		}, "the input commits a record produced after its start")

		t.Log("Then: the gauge reaches zero and never counts the old records")
		// Only a refresh after the commit shows the input caught up.
		seen := len(p.recorder.values())
		require.Eventually(t, func() bool {
			v := p.recorder.values()
			return len(v) > seen && v[len(v)-1] == 0
		}, 10*time.Second, 50*time.Millisecond, "the input is caught up")
		p.assertNeverOldRecords()
	})

	// An output that rejects every write keeps the input from committing, as a
	// wrong credential does. The records it fetched and cannot deliver are
	// pending, and the ones before its start are not.
	for _, unordered := range []bool{false, true} {
		t.Run(fmt.Sprintf("output rejects unordered=%t", unordered), func(t *testing.T) {
			t.Parallel()

			t.Log("Given: a topic with 50 records, a new group that starts at the latest offset and an output that rejects every write")
			p := startPendingFromLatest(t, unordered, `reject: "nope"`)

			t.Log("When: records are produced after the start")
			p.produceUntil(func() bool { return p.last() > 0 }, "the records the input fetched are pending")

			t.Log("Then: each new record adds one to the gauge, which never counts the old records")
			before := p.settled()
			require.NoError(t, p.produce(5))
			require.Eventually(t, func() bool { return p.last() == before+5 }, 10*time.Second, 50*time.Millisecond,
				"each new record adds one to %d", before)
			p.assertNeverOldRecords()

			offsets, err := p.adm.FetchOffsets(t.Context(), p.group)
			require.NoError(t, err)
			_, committed := offsets.Lookup(p.topic, 0)
			assert.False(t, committed, "the partition has no commit throughout")
		})
	}
}
