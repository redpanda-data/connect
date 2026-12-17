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

package servicetest_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

func TestMetricsRecorderCounters(t *testing.T) {
	res, rec := servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), nil)
	plain := res.Metrics().NewCounter("plain")
	labelled := res.Metrics().NewCounter("labelled", "topic", "partition")

	plain.Incr(2)
	plain.Incr(3)
	plain.IncrFloat64(1.9)
	labelled.Incr(4, "foo", "0")
	labelled.Incr(5, "foo", "1")

	assert.Equal(t, int64(6), rec.Counter("plain"))
	assert.Equal(t, int64(4), rec.Counter("labelled", "foo", "0"))
	assert.Equal(t, int64(5), rec.Counter("labelled", "foo", "1"))
	assert.Equal(t, int64(0), rec.Counter("labelled", "foo"))
	assert.Equal(t, int64(0), rec.Counter("missing"))
}

func TestMetricsRecorderGauges(t *testing.T) {
	res, rec := servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), nil)
	plain := res.Metrics().NewGauge("plain")
	labelled := res.Metrics().NewGauge("labelled", "collection")

	plain.Set(7)
	plain.Set(3)
	labelled.Set(0, "a")
	labelled.SetFloat64(3.9, "b")

	v, ok := rec.Gauge("plain")
	assert.True(t, ok)
	assert.Equal(t, int64(3), v)

	v, ok = rec.Gauge("labelled", "a")
	assert.True(t, ok, "a gauge set to 0 is set")
	assert.Equal(t, int64(0), v)

	v, ok = rec.Gauge("labelled", "b")
	assert.True(t, ok)
	assert.Equal(t, int64(3), v)

	_, ok = rec.Gauge("missing")
	assert.False(t, ok)
}

func TestNewMetricsResourcesConfigure(t *testing.T) {
	called := false
	servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), func(*service.ResourceBuilder) {
		called = true
	})
	assert.True(t, called)
}

func TestMetricsRecorderConcurrentUpdates(t *testing.T) {
	res, rec := servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), nil)
	counter := res.Metrics().NewCounter("counter")
	gauge := res.Metrics().NewGauge("gauge")

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				counter.Incr(1)
				gauge.Set(1)
				rec.Counter("counter")
				rec.Gauge("gauge")
			}
		})
	}
	wg.Wait()

	assert.Equal(t, int64(800), rec.Counter("counter"))
}

func TestMetricsRecorderCountersByLabels(t *testing.T) {
	res, rec := servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), nil)
	res.Metrics().NewCounter("plain").Incr(1)
	labelled := res.Metrics().NewCounter("labelled", "topic", "partition")
	labelled.Incr(4, "foo", "0")
	labelled.Incr(5, "foo", "1")
	res.Metrics().NewCounter("labelled_other", "topic").Incr(6, "foo")

	assert.Equal(t, map[string]int64{"": 1}, rec.Counters("plain"))
	assert.Equal(t, map[string]int64{"foo,0": 4, "foo,1": 5}, rec.Counters("labelled"))
	assert.Equal(t, map[string]int64{}, rec.Counters("missing"))
}

func TestMetricsRecorderGaugeSum(t *testing.T) {
	res, rec := servicetest.NewMetricsResources(t, service.NewEmptyEnvironment(), nil)
	gauge := res.Metrics().NewGauge("gauge")

	gauge.Incr(3)
	gauge.Decr(1)
	gauge.Incr(5)

	assert.Equal(t, int64(7), rec.GaugeSum("gauge"))
	assert.Equal(t, int64(0), rec.GaugeSum("missing"))
}
