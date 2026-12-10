// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// recordingExporter is a metrics exporter that keeps counter values in memory,
// so a test can read what the output emitted. A key is the metric name
// followed by its label pairs, for example
// iceberg_commits_total{outcome=success}.
type recordingExporter struct {
	mu       sync.Mutex
	counters map[string]int64
}

func (r *recordingExporter) NewCounterCtor(name string, labelKeys ...string) service.MetricsExporterCounterCtor {
	return func(labelValues ...string) service.MetricsExporterCounter {
		pairs := make([]string, len(labelKeys))
		for i, k := range labelKeys {
			pairs[i] = k + "=" + labelValues[i]
		}
		key := name
		if len(pairs) > 0 {
			key += "{" + strings.Join(pairs, ",") + "}"
		}
		return &recordingCounter{exporter: r, key: key}
	}
}

func (*recordingExporter) NewTimerCtor(string, ...string) service.MetricsExporterTimerCtor {
	return func(...string) service.MetricsExporterTimer { return noopMetric{} }
}

func (*recordingExporter) NewGaugeCtor(string, ...string) service.MetricsExporterGaugeCtor {
	return func(...string) service.MetricsExporterGauge { return noopMetric{} }
}

func (*recordingExporter) Close(context.Context) error { return nil }

func (r *recordingExporter) add(key string, n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[key] += n
}

// countersWithPrefix returns a copy of the counter values, limited to keys
// that start with prefix.
func (r *recordingExporter) countersWithPrefix(prefix string) map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int64{}
	for k, v := range r.counters {
		if strings.HasPrefix(k, prefix) {
			out[k] = v
		}
	}
	return out
}

type recordingCounter struct {
	exporter *recordingExporter
	key      string
}

func (c *recordingCounter) Incr(n int64) { c.exporter.add(c.key, n) }

type noopMetric struct{}

func (noopMetric) Timing(int64)       {}
func (noopMetric) Set(int64)          {}
func (noopMetric) SetFloat64(float64) {}

// newRecordingOpMetrics returns opMetrics backed by a recordingExporter.
func newRecordingOpMetrics(tb testing.TB) (*opMetrics, *recordingExporter) {
	tb.Helper()
	rec := &recordingExporter{counters: map[string]int64{}}
	env := service.NewEnvironment()
	require.NoError(tb, env.RegisterMetricsExporter("recording", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) { return rec, nil }))
	b := env.NewResourceBuilder()
	require.NoError(tb, b.SetMetricsYAML("recording: {}"))
	res, stop, err := b.Build()
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = stop(context.Background()) })
	return newOpMetrics(res.Metrics()), rec
}

// dropConnection is a commitResponse status that makes the fake REST server
// close the connection without a response, like a timeout or a reset.
const dropConnection = -1

// commitResponse scripts one CommitTable call of restStatusCatalog.
type commitResponse struct {
	// status is the HTTP status the fake REST server returns, or
	// dropConnection. Zero means the commit succeeds without a REST call.
	status int
	// lands applies the commit to the table before the failure is returned,
	// like a server that commits and then loses the response.
	lands bool
}

// restStatusCatalog is a memCatalog whose failed commits get their error from
// iceberg-go's REST client, pointed at a fake server that returns the scripted
// status. The committer then sees the same error a real REST catalog gives for
// that status. Calls beyond the script succeed.
type restStatusCatalog struct {
	*memCatalog
	rest      *rest.Catalog
	responses []commitResponse
	calls     int
	// status is what the fake server returns for the request in flight.
	status atomic.Int64
}

func newRESTStatusCatalog(t *testing.T, responses []commitResponse) *restStatusCatalog {
	t.Helper()
	_, mem := newTestTable(t)
	c := &restStatusCatalog{memCatalog: mem, responses: responses}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/config" {
			_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
			return
		}
		status := int(c.status.Load())
		if status == dropConnection {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"error":{"message":"scripted","type":"TestException","code":%d}}`, status)
	}))
	t.Cleanup(srv.Close)
	cat, err := rest.NewCatalog(t.Context(), "test", srv.URL)
	require.NoError(t, err)
	c.rest = cat
	return c
}

func (c *restStatusCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	var resp commitResponse
	if c.calls < len(c.responses) {
		resp = c.responses[c.calls]
	}
	c.calls++
	if resp.status == 0 || resp.lands {
		if _, _, err := c.memCatalog.CommitTable(ctx, ident, reqs, updates); err != nil {
			return nil, "", err
		}
	}
	if resp.status == 0 {
		return c.meta, c.metadataLocation, nil
	}
	c.status.Store(int64(resp.status))
	if _, _, err := c.rest.CommitTable(ctx, ident, reqs, updates); err != nil {
		return nil, "", err
	}
	// Not reached: the fake server never returns a success.
	return nil, "", errors.New("fake REST server returned success")
}

func (c *restStatusCatalog) snapshot() *table.Table { return tableBoundTo(c.memCatalog, c) }

// TestCommitOutcomeLabelFollowsRESTSpec checks the outcome label that
// iceberg_commits_total gets for each response code that the Iceberg REST spec
// defines for a table commit, and for a dropped connection:
// https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/open-api/rest-catalog-open-api.yaml#L1122
// The errors come from iceberg-go's REST client, so the test also fails when
// that client stops following the spec. Each Commit call counts once, whatever
// number of attempts it makes. iceberg_commit_failures_total counts each
// failed call.
func TestCommitOutcomeLabelFollowsRESTSpec(t *testing.T) {
	tests := []struct {
		name      string
		responses []commitResponse
		want      map[string]int64
	}{
		{
			name:      "200",
			responses: nil,
			want: map[string]int64{
				"iceberg_commits_total{outcome=success}": 1,
			},
		},
		{
			name:      "409 then 200",
			responses: []commitResponse{{status: 409}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=success}": 1,
			},
		},
		{
			name:      "409 until the retry budget is used up",
			responses: []commitResponse{{status: 409}, {status: 409}, {status: 409}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=conflict}": 1,
				"iceberg_commit_failures_total":           1,
			},
		},
		{
			name:      "400",
			responses: []commitResponse{{status: 400}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=rejected}": 1,
				"iceberg_commit_failures_total":           1,
			},
		},
		{
			name:      "401",
			responses: []commitResponse{{status: 401}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=rejected}": 1,
				"iceberg_commit_failures_total":           1,
			},
		},
		{
			name:      "403",
			responses: []commitResponse{{status: 403}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=rejected}": 1,
				"iceberg_commit_failures_total":           1,
			},
		},
		{
			name:      "404",
			responses: []commitResponse{{status: 404}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=rejected}": 1,
				"iceberg_commit_failures_total":           1,
			},
		},
		{
			name:      "419",
			responses: []commitResponse{{status: 419}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=rejected}": 1,
				"iceberg_commit_failures_total":           1,
			},
		},
		{
			name:      "500 until the retry budget is used up",
			responses: []commitResponse{{status: 500}, {status: 500}, {status: 500}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
		{
			name:      "502 until the retry budget is used up",
			responses: []commitResponse{{status: 502}, {status: 502}, {status: 502}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
		{
			name:      "503 until the retry budget is used up",
			responses: []commitResponse{{status: 503}, {status: 503}, {status: 503}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
		{
			name:      "504 until the retry budget is used up",
			responses: []commitResponse{{status: 504}, {status: 504}, {status: 504}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
		{
			name:      "other 5XX until the retry budget is used up",
			responses: []commitResponse{{status: 507}, {status: 507}, {status: 507}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
		{
			name:      "dropped connection until the retry budget is used up",
			responses: []commitResponse{{status: dropConnection}, {status: dropConnection}, {status: dropConnection}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
		{
			name:      "503 that landed, found on reload",
			responses: []commitResponse{{status: 503, lands: true}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=success}": 1,
			},
		},
		{
			name:      "503 then 400",
			responses: []commitResponse{{status: 503}, {status: 400}},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cat := newRESTStatusCatalog(t, tt.responses)
			c, err := NewCommitter(cat.snapshot(), cat, CommitConfig{MaxRetries: 3},
				func(context.Context) (*table.Table, error) { return cat.snapshot(), nil },
				service.MockResources().Logger())
			require.NoError(t, err)
			t.Cleanup(c.Close)
			m, rec := newRecordingOpMetrics(t)
			c.metrics = m

			df := synthDataFile(t, cat.snapshot().Spec(), fmt.Sprintf("%s/data/file.parquet", cat.location))
			_ = c.Commit(t.Context(), CommitInput{Files: []iceberg.DataFile{df}, SchemaID: c.currentSchemaID()})
			assert.Equal(t, tt.want, rec.countersWithPrefix("iceberg_commit"))
		})
	}
}

// TestCommitMetricsCountStageFailure checks the label of a commit call whose
// staging fails, before the commit reaches the catalog. Such an error can be
// transient, for example a failed manifest write to object storage, so it
// must not count as a catalog rejection. When an earlier attempt of the call
// may have landed, unknown_state wins.
func TestCommitMetricsCountStageFailure(t *testing.T) {
	tests := []struct {
		name     string
		outcomes []commitOutcome
		want     map[string]int64
	}{
		{
			name:     "first attempt fails to stage",
			outcomes: nil,
			want: map[string]int64{
				"iceberg_commits_total{outcome=stage_failed}": 1,
				"iceberg_commit_failures_total":               1,
			},
		},
		{
			name:     "ambiguous attempt, then the retry fails to stage",
			outcomes: []commitOutcome{commitUnknownNoLand},
			want: map[string]int64{
				"iceberg_commits_total{outcome=unknown_state}": 1,
				"iceberg_commit_failures_total":                1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, cat := newScriptedCommitter(t, tt.outcomes...)
			m, rec := newRecordingOpMetrics(t)
			c.metrics = m
			df := synthDataFile(t, cat.snapshot().Spec(), fmt.Sprintf("%s/data/file.parquet", cat.location))

			// The first stage succeeds only when the script has a catalog
			// outcome for it. Every other stage fails.
			stages := 0
			c.commitMu.Lock()
			_, err := c.commitLocked(t.Context(), "id", true, func(txn *table.Transaction, props iceberg.Properties, _ bool) error {
				stages++
				if stages <= len(tt.outcomes) {
					return txn.AddDataFiles(t.Context(), []iceberg.DataFile{df}, props)
				}
				return errors.New("writing manifest: connection reset")
			})
			c.commitMu.Unlock()
			require.Error(t, err)
			assert.Equal(t, "writing manifest: connection reset", strings.SplitN(err.Error(), "\n", 2)[0],
				"the stage error text must not change")
			assert.Equal(t, tt.want, rec.countersWithPrefix("iceberg_commit"))
		})
	}
}

// TestCommitOutcomeLabel checks the outcome label for each error class that a
// commit call can return. It fails when an iceberg-go upgrade changes which
// sentinel an error wraps.
func TestCommitOutcomeLabel(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "nil",
			err:  nil,
			want: "success",
		},
		{
			name: "REST 409",
			err:  rest.ErrCommitFailed,
			want: "conflict",
		},
		{
			name: "conflict after the retry budget",
			err:  fmt.Errorf("committing transaction after 3 attempts: %w", rest.ErrCommitFailed),
			want: "conflict",
		},
		{
			name: "client-side conflicting data files",
			err:  table.ErrConflictingDataFiles,
			want: "conflict",
		},
		{
			name: "client-side conflicting delete files",
			err:  table.ErrConflictingDeleteFiles,
			want: "conflict",
		},
		{
			name: "client-side data files missing",
			err:  table.ErrDataFilesMissing,
			want: "conflict",
		},
		{
			name: "unknown-state sentinel",
			err:  rest.ErrCommitStateUnknown,
			want: "unknown_state",
		},
		{
			name: "normalized transport failure",
			err:  fmt.Errorf("%w: %w", rest.ErrCommitStateUnknown, errors.New("unexpected EOF")),
			want: "unknown_state",
		},
		{
			name: "unknown state wins over a conflict",
			err:  fmt.Errorf("%w: %w", rest.ErrCommitStateUnknown, table.ErrCommitFailed),
			want: "unknown_state",
		},
		{
			name: "earlier unknown state joined into a bad request",
			err:  errors.Join(rest.ErrBadRequest, rest.ErrCommitStateUnknown),
			want: "unknown_state",
		},
		{
			name: "bad request",
			err:  rest.ErrBadRequest,
			want: "rejected",
		},
		{
			name: "no such table",
			err:  catalog.ErrNoSuchTable,
			want: "rejected",
		},
		{
			name: "diverged branch",
			err:  fmt.Errorf("%w: branch main moved", table.ErrCommitDiverged),
			want: "rejected",
		},
		{
			name: "stage failure",
			err:  &stageError{err: errors.New("writing manifest: connection reset")},
			want: "stage_failed",
		},
		{
			name: "stage failure that wraps a conflict sentinel",
			err:  &stageError{err: fmt.Errorf("checking files: %w", table.ErrCommitFailed)},
			want: "stage_failed",
		},
		{
			name: "earlier unknown state joined into a stage failure",
			err:  errors.Join(&stageError{err: errors.New("writing manifest: connection reset")}, rest.ErrCommitStateUnknown),
			want: "unknown_state",
		},
		{
			name: "error without a catalog verdict",
			err:  errors.New("something else"),
			want: "stage_failed",
		},
		{
			name: "context canceled before the commit was sent",
			err:  context.Canceled,
			want: "stage_failed",
		},
		{
			name: "catalog prohibits a reserved table property",
			err:  fmt.Errorf("catalog prohibits table properties [redpanda.x], which this connector depends on: %w", fmt.Errorf("%w: prohibited keys", rest.ErrBadRequest)),
			want: "rejected",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, commitOutcomeLabel(tt.err))
		})
	}
}
