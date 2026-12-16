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

package servicetest

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// metricsRecorderName is the metrics exporter name that NewMetricsResources
// registers on the environment.
const metricsRecorderName = "servicetest_metrics_recorder"

// MetricsRecorder is an in-memory service.MetricsExporter. It keeps the total
// of each counter, and the last value and the sum of all values of each
// gauge, keyed by metric name and label values. It ignores timers. Tests read
// it to check the metrics that a component emits. Get one from
// NewMetricsResources. It is safe for concurrent use. Its zero value is not
// usable, because its maps are nil.
//
// The values live on the recorder and not on the counter and gauge handles,
// because benthos calls the constructor of a handle again for each update.
type MetricsRecorder struct {
	mu        sync.Mutex
	counters  map[string]int64
	gauges    map[string]int64
	gaugeSums map[string]int64
}

var _ service.MetricsExporter = (*MetricsRecorder)(nil)

// NewMetricsResources builds service resources from env whose metrics go to
// a new MetricsRecorder, and returns both. It registers the recorder and a
// no-op "none" tracer on env, because the resource builder needs the "none"
// tracer and it lives in a plugin package that a test binary may not import.
// If configure is not nil, it is called on the builder before the build, for
// example to set a logger or add a cache. The recorder replaces any metrics
// that configure sets. The resources close when the test ends, and the test
// fails if they do not close.
func NewMetricsResources(
	t testing.TB,
	env *service.Environment,
	configure func(*service.ResourceBuilder),
) (*service.Resources, *MetricsRecorder) {
	t.Helper()
	rec := &MetricsRecorder{
		counters:  map[string]int64{},
		gauges:    map[string]int64{},
		gaugeSums: map[string]int64{},
	}
	require.NoError(t, env.RegisterMetricsExporter(metricsRecorderName, service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) { return rec, nil }))
	require.NoError(t, env.RegisterOtelTracerProvider("none", service.NewConfigSpec(),
		func(*service.ParsedConfig) (trace.TracerProvider, error) { return noop.NewTracerProvider(), nil }))

	b := env.NewResourceBuilder()
	if configure != nil {
		configure(b)
	}
	require.NoError(t, b.SetMetricsYAML(metricsRecorderName+": {}"))
	res, closeFn, err := b.Build()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, closeFn(context.Background())) })
	return res, rec
}

// Counter returns the total of the counter with this name and these label
// values. It returns 0 if the counter was never incremented.
func (r *MetricsRecorder) Counter(name string, labelValues ...string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counters[metricKey(name, labelValues)]
}

// Counters returns the total of each label value set of the counter with this
// name. A key is the label values joined with commas, so the key of a counter
// without labels is "". Use it to check that a counter has no other label
// values than the expected ones.
func (r *MetricsRecorder) Counters(name string) map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int64{}
	for key, v := range r.counters {
		gotName, labels, _ := strings.Cut(key, "\x00")
		if gotName == name {
			out[strings.ReplaceAll(labels, "\x00", ",")] = v
		}
	}
	return out
}

// Gauge returns the last value set on the gauge with this name and these
// label values. ok is false if the gauge was never set. Use it for a gauge
// that the component changes with Set. After an Incr or Decr, it returns only
// that step, see GaugeSum.
func (r *MetricsRecorder) Gauge(name string, labelValues ...string) (value int64, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, ok = r.gauges[metricKey(name, labelValues)]
	return value, ok
}

// GaugeSum returns the sum of all values set on the gauge with this name and
// these label values. Use it for a gauge that the component changes only with
// Incr and Decr: benthos passes each step alone to Set, so the sum is the
// running value of the gauge.
func (r *MetricsRecorder) GaugeSum(name string, labelValues ...string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gaugeSums[metricKey(name, labelValues)]
}

// NewCounterCtor implements service.MetricsExporter.
func (r *MetricsRecorder) NewCounterCtor(name string, _ ...string) service.MetricsExporterCounterCtor {
	return func(labelValues ...string) service.MetricsExporterCounter {
		return recordedCounter{r: r, key: metricKey(name, labelValues)}
	}
}

// NewTimerCtor implements service.MetricsExporter. Timers are not recorded.
func (*MetricsRecorder) NewTimerCtor(string, ...string) service.MetricsExporterTimerCtor {
	return func(...string) service.MetricsExporterTimer { return ignoredTimer{} }
}

// NewGaugeCtor implements service.MetricsExporter.
func (r *MetricsRecorder) NewGaugeCtor(name string, _ ...string) service.MetricsExporterGaugeCtor {
	return func(labelValues ...string) service.MetricsExporterGauge {
		return recordedGauge{r: r, key: metricKey(name, labelValues)}
	}
}

// Close implements service.MetricsExporter.
func (*MetricsRecorder) Close(context.Context) error { return nil }

func (r *MetricsRecorder) addCounter(key string, count int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[key] += count
}

func (r *MetricsRecorder) setGauge(key string, value int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[key] = value
	r.gaugeSums[key] += value
}

// metricKey joins the name and the label values with a NUL byte, which does
// not occur in metric names or label values.
func metricKey(name string, labelValues []string) string {
	return strings.Join(append([]string{name}, labelValues...), "\x00")
}

// recordedCounter adds each increment to the recorder. benthos casts float
// increments to int64 before it calls Incr.
type recordedCounter struct {
	r   *MetricsRecorder
	key string
}

func (c recordedCounter) Incr(count int64) { c.r.addCounter(c.key, count) }

// recordedGauge stores each value on the recorder. benthos casts float values
// to int64 before it calls Set.
type recordedGauge struct {
	r   *MetricsRecorder
	key string
}

func (g recordedGauge) Set(value int64) { g.r.setGauge(g.key, value) }

type ignoredTimer struct{}

func (ignoredTimer) Timing(int64) {}
