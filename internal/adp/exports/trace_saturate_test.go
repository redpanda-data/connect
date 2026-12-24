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
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/adp/exports"
)

// TestSaturateTraceExport is the memory sizing harness for the trace export
// configs. It is TestSaturateAuditLogExport's harness pointed at one of them:
// the real cloud binary in a container with the pod's memory and CPU limits,
// started against two topics that already hold a backlog. See that test for
// what is sampled and what is written to the output directory.
//
// It is opt-in the same way and takes the same SATURATE_* variables, with
// these differences:
//
//	SATURATE=1 go test ./internal/adp/exports -run '^TestSaturateTraceExport$' -v -timeout 2h
//
//	SATURATE_TARGET            which config to run: s3 or http (s3)
//	SATURATE_EVENTS            topic records to pre-load, split across both topics (8000)
//	SATURATE_EVENT_BYTES       mean encoded record size to pad the fixtures to (30000; 0 = as they are)
//	SATURATE_PARTITIONS        partitions of each topic (3)
//	SATURATE_BATCH_COUNT       TRACE_EXPORT_S3_BATCH_COUNT or TRACE_EXPORT_HTTP_BATCH_COUNT (config default)
//	SATURATE_BATCH_PERIOD      TRACE_EXPORT_S3_BATCH_PERIOD or TRACE_EXPORT_HTTP_BATCH_PERIOD (config default)
//	SATURATE_BATCH_BYTES       the output's batching byte_size (config value)
//	SATURATE_MAX_IN_FLIGHT     s3 only: the output's max_in_flight (config value)
//	SATURATE_COMPRESSION       http only: TRACE_EXPORT_HTTP_COMPRESSION (config default)
//	SATURATE_OUT               output directory ($TMPDIR/trace-export-saturate/<time>)
//
// What is counted as exported is spans: for s3, the counts the config writes
// into object keys; for http, the spans received by a sink the harness runs
// in a second container, with no limits of its own. The http target needs an
// enterprise license at /etc/redpanda/redpanda.license.
//
// Padding replaces a record's first prompt attribute with filler of the
// wanted size, which is where the bulk of a real span lives. The filler is
// random words, so it compresses on the wire about as prose does; a run of
// one character would compress a thousandfold and overstate what a fetch
// decompresses to. One string decodes to one Go string, so read the per-span
// heap cost as a lower bound for records that are big because they hold more
// spans.
func TestSaturateTraceExport(t *testing.T) {
	integration.CheckSkip(t)
	if os.Getenv("SATURATE") == "" {
		t.Skip("set SATURATE=1 to run the saturation harness")
	}
	target := os.Getenv("SATURATE_TARGET")
	if target == "" {
		target = "s3"
	}
	require.Contains(t, []string{"s3", "http"}, target, "SATURATE_TARGET")
	k := loadSaturateKnobs(t, "trace-export-saturate", 8000, 30000)
	require.NoError(t, os.MkdirAll(k.out, 0o755))
	t.Logf("output directory: %s", k.out)

	docker, err := testcontainers.NewDockerClientWithOpts(t.Context())
	require.NoError(t, err)
	info, err := docker.Info(t.Context(), client.InfoOptions{})
	require.NoError(t, err)
	binary := k.binary
	if binary == "" {
		binary = buildLinuxBinary(t, info.Info.Architecture, "./cmd/redpanda-connect-cloud", filepath.Join(k.out, "redpanda-connect-cloud"))
	}

	env := startEnv(t)
	seed := env.seedTraceBacklog(t, k)

	id := fmt.Sprintf("trace-saturate-%d", time.Now().Unix())
	inputs := env.traceInputs(id)
	r := &saturateRun{
		t: t, k: k, env: env, docker: docker, binary: binary, inputs: inputs,
		title: "Trace export saturation run (" + target + ")",
		unit:  "spans",
		total: seed.spans,
		seedLine: fmt.Sprintf("%d records of ~%d bytes holding %d spans (%.0f MB) pre-loaded on two topics of %d partitions",
			seed.records, seed.meanBytes, seed.spans, float64(seed.bytes)/1e6, k.partitions),
		perRecord: float64(seed.spans) / float64(seed.records),
		knobRows:  [][2]string{{"target", target}},
	}

	var config string
	var batchBytes, maxInFlight []string
	switch target {
	case "s3":
		config = exports.TraceExportS3Config
		batchBytes = []string{"output", "reject_errored", "aws_s3", "batching", "byte_size"}
		maxInFlight = []string{"output", "reject_errored", "aws_s3", "max_in_flight"}
		maps.Copy(inputs, map[string]string{
			"secrets.TRACE_EXPORT_S3_BUCKET":             bucket,
			"secrets.TRACE_EXPORT_S3_REGION":             s3Region,
			"secrets.TRACE_EXPORT_S3_PREFIX":             id,
			"secrets.TRACE_EXPORT_S3_ENDPOINT":           "http://localhost:" + env.s3Port,
			"secrets.TRACE_EXPORT_S3_FORCE_PATH_STYLE":   "true",
			"secrets.TRACE_EXPORT_AWS_ACCESS_KEY_ID":     "xxxxx",
			"secrets.TRACE_EXPORT_AWS_SECRET_ACCESS_KEY": "xxxxx",
		})
		setIfGiven(inputs, "secrets.TRACE_EXPORT_S3_BATCH_COUNT", k.batchCount)
		setIfGiven(inputs, "secrets.TRACE_EXPORT_S3_BATCH_PERIOD", k.batchPeriod)
		r.group = "trace-export-s3-" + id
		r.countExported = func() int { return env.countRecordsInKeysMatching(t, id, traceObjectKeyRE) }
		r.exportedNote = "In flight is the pipeline's `input_received` times the mean spans per record, minus the spans in S3: spans read from the topics that are not yet in an object."
	case "http":
		_, err := os.Stat("/etc/redpanda/redpanda.license")
		require.NoError(t, err, "the otlp_http output needs an enterprise license at /etc/redpanda/redpanda.license")
		config = exports.TraceExportOTLPHTTPConfig
		// max_in_flight sits inside the broker's list of outputs, which a
		// path of mapping keys cannot reach; SATURATE_MAX_IN_FLIGHT does not
		// apply to this target.
		batchBytes = []string{"output", "reject_errored", "broker", "batching", "byte_size"}
		sinkBinary := buildLinuxBinary(t, info.Info.Architecture, "./internal/adp/exports/testdata/traces/sink", filepath.Join(k.out, "sink"))
		sink := startTraceSink(t, sinkBinary)
		maps.Copy(inputs, map[string]string{
			"secrets.TRACE_EXPORT_HTTP_ENDPOINT":      sink.url,
			"secrets.TRACE_EXPORT_HTTP_AUTHORIZATION": traceAuthorization,
		})
		setIfGiven(inputs, "secrets.TRACE_EXPORT_HTTP_BATCH_COUNT", k.batchCount)
		setIfGiven(inputs, "secrets.TRACE_EXPORT_HTTP_BATCH_PERIOD", k.batchPeriod)
		setIfGiven(inputs, "secrets.TRACE_EXPORT_HTTP_COMPRESSION", os.Getenv("SATURATE_COMPRESSION"))
		r.group = "trace-export-http-" + id
		r.countExported = sink.count
		r.exportedNote = "In flight is the pipeline's `input_received` times the mean spans per record, minus the spans the sink has received."
	}

	r.confPath = filepath.Join(k.out, "connect.yaml")
	require.NoError(t, os.WriteFile(r.confPath, saturateConfig(t, k, config, batchBytes, maxInFlight), 0o644))

	r.openSamples()
	defer r.samples.Flush()
	r.run()
	r.report()
}

func setIfGiven(inputs map[string]string, key, value string) {
	if value != "" {
		inputs[key] = value
	}
}

type traceSeedStats struct {
	records, spans int
	bytes          int64
	meanBytes      int
}

// seedTraceBacklog recreates both trace topics with the wanted partition
// count and loads them with the fixtures, padded to the wanted mean record
// size, each fixture to its own topic.
func (e *testEnv) seedTraceBacklog(t *testing.T, k saturateKnobs) traceSeedStats {
	t.Helper()
	admin := kadm.NewClient(e.kafka)
	_, err := admin.DeleteTopics(t.Context(), gatewayTopic, agentTopic)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		resp, err := admin.CreateTopics(t.Context(), int32(k.partitions), 1, map[string]*string{"max.message.bytes": new("6291456")}, gatewayTopic, agentTopic)
		if err != nil {
			return false
		}
		for _, r := range resp {
			if r.Err != nil {
				return false
			}
		}
		return len(resp) == 2
	}, 30*time.Second, 200*time.Millisecond, "recreating the trace topics")

	md, schema := compileExportRequest(t)
	encoders := map[string]func(json.RawMessage) []byte{}
	for _, topic := range []string{gatewayTopic, agentTopic} {
		ss, err := e.sr.CreateSchema(t.Context(), topic+"-value", sr.Schema{Schema: schema, Type: sr.TypeProtobuf})
		require.NoError(t, err)
		encoders[topic] = exportRequestEncoder(t, md, ss.ID)
	}
	fixtures := append(
		loadTraceFixtures(t, "testdata/traces/gateway-requests.jsonl", gatewayTopic),
		loadTraceFixtures(t, "testdata/traces/agent-requests.jsonl", agentTopic)...,
	)
	var baseTotal int
	for _, fx := range fixtures {
		baseTotal += len(encoders[fx.topic](fx.Value))
	}
	pad := 0
	if k.eventBytes > 0 && k.eventBytes*len(fixtures) > baseTotal {
		// Every record grows by the same amount.
		pad = k.eventBytes - baseTotal/len(fixtures)
	}
	records := make([]traceBenchRecord, len(fixtures))
	var total int
	for i, fx := range fixtures {
		spans := countSpans(t, fx.Value)
		if pad > 0 {
			fx = withAttribute(t, fx, "gen_ai.input.messages", fillerText(pad, int64(i)))
		}
		records[i] = traceBenchRecord{topic: fx.topic, key: []byte(fx.Key), value: encoders[fx.topic](fx.Value), spans: spans}
		total += len(records[i].value)
	}
	stats := traceSeedStats{records: k.events, meanBytes: total / len(records)}
	t.Logf("fixtures: %d, mean encoded size %d bytes before padding, %d after (pad %d)", len(fixtures), baseTotal/len(fixtures), stats.meanBytes, pad)

	producer, err := kgo.NewClient(e.kafkaOpts(kgo.RecordPartitioner(kgo.RoundRobinPartitioner()), kgo.ProducerBatchMaxBytes(6<<20))...)
	require.NoError(t, err)
	defer producer.Close()
	start := time.Now()
	const chunk = 500
	for sent := 0; sent < k.events; sent += chunk {
		recs := make([]*kgo.Record, min(chunk, k.events-sent))
		for i := range recs {
			src := records[(sent+i)%len(records)]
			recs[i] = &kgo.Record{Topic: src.topic, Key: src.key, Value: src.value}
			stats.spans += src.spans
			stats.bytes += int64(len(src.value))
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		err := producer.ProduceSync(ctx, recs...).FirstErr()
		cancel()
		require.NoError(t, err, "producing records %d-%d of the backlog", sent, sent+len(recs))
	}
	t.Logf("seeded %d records holding %d spans (%.1f MB of protobuf) on two topics of %d partitions in %s",
		stats.records, stats.spans, float64(stats.bytes)/1e6, k.partitions, time.Since(start).Round(time.Second))
	return stats
}

// traceSink is the OTLP/HTTP destination for the http target: the sink
// program in testdata/traces/sink, in a container on the host network like
// the pipeline, so the pipeline reaches it on localhost.
type traceSink struct {
	url   string
	count func() int
}

func startTraceSink(t *testing.T, binary string) traceSink {
	t.Helper()
	port := freePort(t)
	ctx := context.Background()
	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:      "busybox",
		Entrypoint: []string{"/sink"},
		Cmd:        []string{"-addr", "0.0.0.0:" + strconv.Itoa(port)},
		Files:      []testcontainers.ContainerFile{{HostFilePath: binary, ContainerFilePath: "/sink", FileMode: 0o755}},
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.NetworkMode = "host"
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	base := "http://127.0.0.1:" + strconv.Itoa(port)
	last := 0
	return traceSink{
		url: base,
		count: func() int {
			// A read that fails keeps the last count: the sink only counts up.
			if n, err := strconv.Atoi(strings.TrimSpace(string(wget(ctx, ctr, base+"/count")))); err == nil {
				last = n
			}
			return last
		},
	}
}
