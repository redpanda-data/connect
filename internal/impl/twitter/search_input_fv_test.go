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

package twitter

import (
	"context"
	"encoding/json"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvTemplate is the part of search_input.tmpl.yaml that the tests read.
type fvTemplate struct {
	Fields []struct {
		Name    string `yaml:"name"`
		Default any    `yaml:"default"`
	} `yaml:"fields"`
	Mapping string `yaml:"mapping"`
	Tests   []struct {
		Name     string         `yaml:"name"`
		Config   map[string]any `yaml:"config"`
		Expected map[string]any `yaml:"expected"`
	} `yaml:"tests"`
}

func fvParseTemplate(t *testing.T, raw []byte) fvTemplate {
	t.Helper()
	var tmpl fvTemplate
	require.NoError(t, yaml.Unmarshal(raw, &tmpl))
	return tmpl
}

// fvRender runs the mapping of the template on conf, with the field
// defaults of the template, as the template engine does.
func fvRender(t *testing.T, tmpl fvTemplate, conf map[string]any) map[string]any {
	t.Helper()
	full := map[string]any{}
	for _, f := range tmpl.Fields {
		if f.Default != nil {
			full[f.Name] = f.Default
		}
	}
	maps.Copy(full, conf)
	exec, err := bloblang.Parse(tmpl.Mapping)
	require.NoError(t, err)
	out, err := exec.Query(full)
	require.NoError(t, err)
	return out.(map[string]any)
}

// fvStoredID runs the processors of the template raw after the http
// processor on one search response, with a memory cache, and gives the
// tweet ID that the cache holds after the response.
func fvStoredID(t *testing.T, raw []byte, response string) string {
	t.Helper()
	tmpl := fvParseTemplate(t, raw)
	procs := fvRender(t, tmpl, map[string]any{"query": "q", "cache": "c", "api_key": "k", "api_secret": "s"})["processors"].([]any)

	b := service.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML("level: none"))
	require.NoError(t, b.AddCacheYAML("label: c\nmemory: {}"))
	produce, err := b.AddProducerFunc()
	require.NoError(t, err)
	// The processors after http: switch, bloblang, unarchive, cache set, catch, split.
	for _, p := range procs[4:] {
		j, err := json.Marshal(p)
		require.NoError(t, err)
		require.NoError(t, b.AddProcessorYAML(string(j)))
	}
	require.NoError(t, b.AddProcessorYAML(`cache: {resource: c, operator: get, key: last_tweet_id}`))
	var mu sync.Mutex
	stored := ""
	require.NoError(t, b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		v, err := m.AsBytes()
		if err != nil {
			return err
		}
		mu.Lock()
		stored = string(v)
		mu.Unlock()
		return nil
	}))
	stream, err := b.Build()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx) }()
	require.NoError(t, produce(ctx, service.NewMessage([]byte(response))))
	require.NoError(t, stream.Stop(ctx))
	require.NoError(t, <-done)
	mu.Lock()
	defer mu.Unlock()
	return stored
}

// TestSearchTemplateTests renders the config of each test of the template
// and compares it with the expected config, as `template lint` does.
func TestSearchTemplateTests(t *testing.T) {
	tmpl := fvParseTemplate(t, searchInputTemplate)
	require.NotEmpty(t, tmpl.Tests)
	for _, tc := range tmpl.Tests {
		t.Run(tc.Name, func(t *testing.T) {
			want, err := json.Marshal(tc.Expected)
			require.NoError(t, err)
			got, err := json.Marshal(fvRender(t, tmpl, tc.Config))
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(got))
		})
	}
}

// TestFV_Finding_K76: the recent search API returns the newest tweet first;
// the next since_id must be the newest tweet ID, or the next poll emits the
// same tweets again.
func TestFV_Finding_K76(t *testing.T) {
	resp := `{"data":[{"id":"1003","text":"c"},{"id":"1002","text":"b"},{"id":"1001","text":"a"}],"meta":{"newest_id":"1003","oldest_id":"1001","result_count":3}}`
	require.Equal(t, "1003", fvStoredID(t, searchInputTemplate, resp))
}

// TestFV_Finding_K76Meta: the template keeps the newest tweet ID in the
// metadata key tweet_newest_id only to write the cache, so no emitted tweet
// has it (an output that forwards metadata, such as Kafka headers, would
// send it).
func TestFV_Finding_K76Meta(t *testing.T) {
	tmpl := fvParseTemplate(t, searchInputTemplate)
	procs := fvRender(t, tmpl, map[string]any{"query": "q", "cache": "c", "api_key": "k", "api_secret": "s"})["processors"].([]any)

	b := service.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML("level: none"))
	require.NoError(t, b.AddCacheYAML("label: c\nmemory: {}"))
	produce, err := b.AddProducerFunc()
	require.NoError(t, err)
	for _, p := range procs[4:] {
		j, err := json.Marshal(p)
		require.NoError(t, err)
		require.NoError(t, b.AddProcessorYAML(string(j)))
	}
	var mu sync.Mutex
	var emitted, withKey int
	require.NoError(t, b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		mu.Lock()
		defer mu.Unlock()
		emitted++
		if _, ok := m.MetaGet("tweet_newest_id"); ok {
			withKey++
		}
		return nil
	}))
	stream, err := b.Build()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx) }()
	resp := `{"data":[{"id":"1003","text":"c"},{"id":"1002","text":"b"}],"meta":{"newest_id":"1003","result_count":2}}`
	require.NoError(t, produce(ctx, service.NewMessage([]byte(resp))))
	require.NoError(t, stream.Stop(ctx))
	require.NoError(t, <-done)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 2, emitted)
	require.Zero(t, withKey, "emitted tweets carry the metadata key tweet_newest_id")
}
