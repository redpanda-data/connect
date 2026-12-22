// Copyright 2024 Redpanda Data, Inc.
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
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestRedpandaInputFranzConsumerFieldLintRules(t *testing.T) {
	tests := []struct {
		name    string
		conf    string
		lintErr string
	}{
		{
			name: "valid_config_with_topics",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
    - bar
  consumer_group: test
`,
			lintErr: "",
		},
		{
			name: "valid_config_with_regexp_topics_include",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  regexp_topics_include:
    - "logs_.*"
  consumer_group: test
`,
			lintErr: "",
		},
		{
			name: "valid_config_with_topic_partitions",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo:0
    - bar:1
`,
			lintErr: "",
		},
		{
			name: "valid_config_with_regexp_topics_exclude",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  regexp_topics_include:
    - "logs_.*"
  regexp_topics_exclude:
    - "logs_debug_.*"
  consumer_group: test
`,
			lintErr: "",
		},
		{
			name: "both_topics_and_regexp_topics_include",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
    - bar
  regexp_topics_include:
    - "logs_.*"
  consumer_group: test
`,
			lintErr: "(3,1) cannot specify both topics and regexp_topics_include, use one or the other",
		},
		{
			name: "topic_partitions_with_consumer_group",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo:0
    - bar:1
  consumer_group: test
`,
			lintErr: "(3,1) this input does not support both a consumer group and explicit topic partitions",
		},
		{
			name: "topic_partitions_with_regexp_topics",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo:0
    - bar:1
  regexp_topics: true
`,
			lintErr: "(3,1) this input does not support both regular expression topics and explicit topic partitions",
		},
		{
			name: "no_consumer_group_without_topic_partitions",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
    - bar
`,
			lintErr: "(3,1) a consumer group is mandatory when not using explicit topic partitions",
		},
		{
			name: "neither_topics_nor_regexp_topics_include",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  consumer_group: test
`,
			lintErr: "(3,1) either topics or regexp_topics_include must be specified",
		},
		{
			name: "regexp_topics_exclude_without_regex_mode",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  regexp_topics_exclude:
    - "bar_.*"
  consumer_group: test
`,
			lintErr: "(3,1) regexp_topics_exclude can only be used when regexp_topics is set to true or regexp_topics_include is specified",
		},
		{
			name: "start_from_oldest_false_with_start_offset_earliest",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  consumer_group: test
  start_from_oldest: false
  start_offset: earliest
`,
			lintErr: "(3,1) start_from_oldest cannot be set to false when start_offset is set to earliest",
		},
		{
			name: "start_offset_timestamp",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  consumer_group: test
  start_offset: timestamp
  start_timestamp: "2026-12-07T10:00:00Z"
`,
			lintErr: "",
		},
		{
			name: "start_offset_timestamp_without_start_timestamp",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  consumer_group: test
  start_offset: timestamp
`,
			lintErr: "(3,1) start_timestamp must be set when start_offset is set to timestamp",
		},
		{
			name: "start_timestamp_without_start_offset_timestamp",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  consumer_group: test
  start_offset: earliest
  start_timestamp: "2026-12-07T10:00:00Z"
`,
			lintErr: "(3,1) start_timestamp can only be set when start_offset is set to timestamp",
		},
		{
			name: "empty_start_timestamp_with_start_offset_earliest",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  consumer_group: test
  start_offset: earliest
  start_timestamp: ""
`,
			lintErr: "",
		},
		{
			name: "start_offset_invalid",
			conf: `
redpanda:
  seed_brokers: ["localhost:9092"]
  topics:
    - foo
  consumer_group: test
  start_offset: bogus
`,
			lintErr: "(7,1) value bogus is not a valid option for this field",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := service.NewEnvironment()
			linter := env.NewComponentConfigLinter()

			lints, err := linter.LintInputYAML([]byte(test.conf))
			require.NoError(t, err)
			if test.lintErr != "" {
				assert.Len(t, lints, 1)
				assert.Equal(t, test.lintErr, lints[0].Error())
			} else {
				assert.Empty(t, lints)
			}
		})
	}
}

func TestRedpandaInputPartitionAssignment(t *testing.T) {
	tests := []struct {
		name          string
		config        string
		wantProtocols []string
		wantErr       string
	}{
		{
			name:          "default",
			config:        `topics: [ foo ]`,
			wantProtocols: []string{"cooperative-sticky"},
		},
		{
			name: "range",
			config: `
topics: [ foo ]
partition_assignment_strategy: [ range ]
`,
			wantProtocols: []string{"range"},
		},
		{
			name: "migration_list",
			config: `
topics: [ foo ]
partition_assignment_strategy: [ cooperative-sticky, roundrobin ]
`,
			wantProtocols: []string{"cooperative-sticky", "roundrobin"},
		},
		{
			name: "all_supported",
			config: `
topics: [ foo ]
partition_assignment_strategy: [ sticky, range, roundrobin, cooperative-sticky ]
`,
			wantProtocols: []string{"sticky", "range", "roundrobin", "cooperative-sticky"},
		},
		{
			name: "empty",
			config: `
topics: [ foo ]
partition_assignment_strategy: []
`,
			wantErr: "must list at least one strategy",
		},
		{
			name: "unknown",
			config: `
topics: [ foo ]
partition_assignment_strategy: [ cooperative_sticky ]
`,
			wantErr: `unsupported strategy "cooperative_sticky"`,
		},
		{
			name: "duplicate",
			config: `
topics: [ foo ]
partition_assignment_strategy: [ range, range ]
`,
			wantErr: `lists strategy "range" more than once`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pConf, err := redpandaInputConfig().ParseYAML(tc.config, service.NewEnvironment())
			require.NoError(t, err)

			got, err := redpandaPartitionAssignmentFromConfig(pConf)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)

			protocols := make([]string, 0, len(got))
			for _, b := range got {
				protocols = append(protocols, b.ProtocolName())
			}
			assert.Equal(t, tc.wantProtocols, protocols)
		})
	}
}

func TestRedpandaInputStartsAtTimestamp(t *testing.T) {
	const (
		topic        = "foo"
		pastEndTopic = "past_end"
		trimmedTopic = "trimmed"
	)

	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, topic, pastEndTopic, trimmedTopic))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	addr := cluster.ListenAddrs()[0]

	client, err := kgo.NewClient(kgo.SeedBrokers(addr))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	start := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	produce := func(topic, value string, timestamp time.Time) {
		t.Helper()
		record := &kgo.Record{Topic: topic, Value: []byte(value), Timestamp: timestamp}
		require.NoError(t, client.ProduceSync(t.Context(), record).FirstErr())
	}
	for _, topic := range []string{topic, pastEndTopic, trimmedTopic} {
		produce(topic, "a", start.Add(-time.Hour))
		produce(topic, "b", start)
		produce(topic, "c", start.Add(time.Hour))
	}

	// run runs the input until done reports true for the values delivered so
	// far, then stops it and returns them.
	run := func(t *testing.T, conf string, done func(got []string) bool) []string {
		t.Helper()

		builder := service.NewStreamBuilder()
		require.NoError(t, builder.SetLoggerYAML("level: OFF"))
		require.NoError(t, builder.AddInputYAML(fmt.Sprintf("redpanda:\n  seed_brokers: [ %q ]\n%s", addr, conf)))

		var mu sync.Mutex
		var got []string
		require.NoError(t, builder.AddConsumerFunc(func(_ context.Context, msg *service.Message) error {
			value, err := msg.AsBytes()
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			got = append(got, string(value))
			return nil
		}))

		stream, err := builder.Build()
		require.NoError(t, err)

		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			_ = stream.Run(t.Context())
		}()

		assert.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return done(slices.Clone(got))
		}, 30*time.Second, 20*time.Millisecond)

		require.NoError(t, stream.Stop(t.Context()))
		<-stopped

		mu.Lock()
		defer mu.Unlock()
		return got
	}

	read := func(t *testing.T, conf string, want ...string) {
		t.Helper()
		got := run(t, conf, func(got []string) bool { return len(got) >= len(want) })
		assert.Equal(t, want, got)
	}

	const atStart = "  start_offset: timestamp\n  start_timestamp: 2026-12-07T10:00:00Z\n"

	t.Run("group with no commit", func(t *testing.T) {
		read(t, "  topics: [ foo ]\n  consumer_group: fresh\n"+atStart, "b", "c")
	})

	t.Run("explicit partition", func(t *testing.T) {
		read(t, "  topics: [ \"foo:0\" ]\n"+atStart, "b", "c")
	})

	t.Run("explicit offset wins", func(t *testing.T) {
		read(t, "  topics: [ \"foo:0:0\" ]\n"+atStart, "a", "b", "c")
	})

	t.Run("committed offset wins", func(t *testing.T) {
		const group = "  topics: [ foo ]\n  consumer_group: resumed\n"
		read(t, group+atStart, "b", "c")
		produce(topic, "d", start.Add(2*time.Hour))
		read(t, group+"  start_offset: timestamp\n  start_timestamp: 2026-12-07T09:00:00Z\n", "d")
	})

	t.Run("timestamp past every record starts at the end", func(t *testing.T) {
		// A record older than the timestamp is only read if the input is
		// already at the end of the partition when it is produced.
		got := run(t, "  topics: [ past_end ]\n  consumer_group: past_end\n  start_offset: timestamp\n  start_timestamp: 2030-01-01T00:00:00Z\n", func(got []string) bool {
			if len(got) > 0 {
				return true
			}
			record := &kgo.Record{Topic: pastEndTopic, Value: []byte("late"), Timestamp: start}
			err := client.ProduceSync(t.Context(), record).FirstErr()
			return !assert.NoError(t, err)
		})
		require.NotEmpty(t, got)
		for _, value := range got {
			assert.Equal(t, "late", value)
		}
	})

	t.Run("committed offset out of range", func(t *testing.T) {
		const conf = "  topics: [ trimmed ]\n  consumer_group: trimmed\n" + atStart
		read(t, conf, "b", "c")

		// Trim the log past the committed offset, so the next fetch is out of
		// range and the input has to reset.
		produce(trimmedTopic, "d", start.Add(2*time.Hour))
		produce(trimmedTopic, "e", start.Add(3*time.Hour))
		var trim kadm.Offsets
		trim.AddOffset(trimmedTopic, 0, 4, -1)
		resp, err := kadm.NewClient(client).DeleteRecords(t.Context(), trim)
		require.NoError(t, err)
		require.NoError(t, resp.Error())

		read(t, conf, "e")
	})
}
