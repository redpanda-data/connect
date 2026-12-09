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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestFranzConsumerDetailsFromConfig(t *testing.T) {
	tests := []struct {
		name          string
		config        string
		wantTopics    []string
		wantRegexMode bool
		wantExclude   []string
	}{
		{
			name: "topics_only",
			config: `
topics:
  - foo
  - bar
`,
			wantTopics:    []string{"foo", "bar"},
			wantRegexMode: false,
		},
		{
			name: "regexp_topics_include",
			config: `
regexp_topics_include:
  - "logs_.*"
  - "metrics_.*"
`,
			wantTopics:    []string{"logs_.*", "metrics_.*"},
			wantRegexMode: true,
		},
		{
			name: "regexp_include_with_exclude",
			config: `
regexp_topics_include:
  - "logs_.*"
regexp_topics_exclude:
  - "logs_debug_.*"
`,
			wantTopics:    []string{"logs_.*"},
			wantRegexMode: true,
			wantExclude:   []string{"logs_debug_.*"},
		},
		{
			name: "deprecated_regexp_topics_true",
			config: `
topics:
  - "logs_.*"
regexp_topics: true
`,
			wantTopics:    []string{"logs_.*"},
			wantRegexMode: true,
		},
		{
			name: "deprecated_regexp_topics_with_exclude",
			config: `
topics:
  - "logs_.*"
regexp_topics: true
regexp_topics_exclude:
  - "logs_debug_.*"
`,
			wantTopics:    []string{"logs_.*"},
			wantRegexMode: true,
			wantExclude:   []string{"logs_debug_.*"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := service.NewEnvironment()

			spec := service.NewConfigSpec().
				Fields(FranzConsumerFields()...)

			pConf, err := spec.ParseYAML(tc.config, env)
			require.NoError(t, err)

			got, err := FranzConsumerDetailsFromConfig(pConf)
			require.NoError(t, err)

			assert.Equal(t, tc.wantTopics, got.Topics)
			assert.Equal(t, tc.wantRegexMode, got.RegexPattern)
			if tc.wantExclude != nil {
				assert.Equal(t, tc.wantExclude, got.ExcludeTopics)
			}
		})
	}
}

func TestParseStartOffset(t *testing.T) {
	tests := []struct {
		name        string
		mode        string
		timestamp   string
		want        kgo.Offset
		errContains string
	}{
		{name: "earliest", mode: "earliest", want: kgo.NewOffset().AtStart()},
		{name: "latest", mode: "latest", want: kgo.NewOffset().AtEnd()},
		{name: "committed", mode: "committed", want: kgo.NewOffset().AtCommitted()},
		{name: "timestamp", mode: "timestamp", timestamp: "2026-12-07T10:00:00Z", want: kgo.NewOffset().AfterMilli(1796637600000)},
		{name: "timestamp with fraction and zone", mode: "timestamp", timestamp: "2026-12-07T10:00:00.123+01:00", want: kgo.NewOffset().AfterMilli(1796634000123)},
		{name: "timestamp without value", mode: "timestamp", errContains: "start_timestamp must be set when start_offset is set to timestamp"},
		{name: "timestamp not a time", mode: "timestamp", timestamp: "bogus", errContains: "start_timestamp must be an RFC 3339 timestamp"},
		{name: "timestamp date only", mode: "timestamp", timestamp: "2026-12-07", errContains: "start_timestamp must be an RFC 3339 timestamp"},
		{name: "timestamp plain number", mode: "timestamp", timestamp: "1796637600000", errContains: "start_timestamp must be an RFC 3339 timestamp"},
		{name: "timestamp at unix epoch", mode: "timestamp", timestamp: "1970-01-01T00:00:00Z", errContains: "timestamp must be after the Unix epoch"},
		{name: "timestamp with latest", mode: "latest", timestamp: "2026-12-07T10:00:00Z", errContains: "start_timestamp can only be set when start_offset is set to timestamp"},
		{name: "unknown mode", mode: "bogus", errContains: "invalid start offset type: bogus"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseStartOffset(test.mode, test.timestamp)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestFranzConsumerDetailsStartOffset(t *testing.T) {
	timestamp := kgo.NewOffset().AfterMilli(1796637600000)

	tests := []struct {
		name           string
		config         string
		wantOffset     kgo.Offset
		wantPartitions map[string]map[int32]kgo.Offset
		errContains    string
	}{
		{
			name:       "quoted timestamp",
			config:     "topics: [ foo ]\nstart_offset: timestamp\nstart_timestamp: \"2026-12-07T10:00:00Z\"",
			wantOffset: timestamp,
		},
		{
			name:       "unquoted timestamp",
			config:     "topics: [ foo ]\nstart_offset: timestamp\nstart_timestamp: 2026-12-07T10:00:00Z",
			wantOffset: timestamp,
		},
		{
			name:       "timestamp with explicit partitions",
			config:     "topics: [ \"foo:0\", \"foo:1:10\" ]\nstart_offset: timestamp\nstart_timestamp: 2026-12-07T10:00:00Z",
			wantOffset: timestamp,
			wantPartitions: map[string]map[int32]kgo.Offset{
				"foo": {0: timestamp, 1: kgo.NewOffset().At(10)},
			},
		},
		{
			name:       "latest with explicit partitions",
			config:     "topics: [ \"foo:0\", \"foo:1:10\" ]\nstart_offset: latest",
			wantOffset: kgo.NewOffset().AtEnd(),
			wantPartitions: map[string]map[int32]kgo.Offset{
				"foo": {0: kgo.NewOffset().At(-1), 1: kgo.NewOffset().At(10)},
			},
		},
		{
			name:        "timestamp without start_timestamp",
			config:      "topics: [ foo ]\nstart_offset: timestamp",
			errContains: "start_timestamp must be set when start_offset is set to timestamp",
		},
		{
			name:        "unquoted date only",
			config:      "topics: [ foo ]\nstart_offset: timestamp\nstart_timestamp: 2026-12-07",
			errContains: "start_timestamp must be an RFC 3339 timestamp",
		},
		{
			name:       "empty start_timestamp with earliest",
			config:     "topics: [ foo ]\nstart_offset: earliest\nstart_timestamp: \"\"",
			wantOffset: kgo.NewOffset().AtStart(),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spec := service.NewConfigSpec().Fields(FranzConsumerFields()...)
			pConf, err := spec.ParseYAML(test.config, nil)
			require.NoError(t, err)

			got, err := FranzConsumerDetailsFromConfig(pConf)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.wantOffset, got.StartOffset)
			if test.wantPartitions != nil {
				assert.Equal(t, test.wantPartitions, got.TopicPartitions)
			}
		})
	}
}
