// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"time"
)

// Result is the canonical per-run artefact, written as JSON and rendered to
// markdown.
type Result struct {
	// SessionID is the bench session ID the sweep ran under. It is also the
	// sweep's catalogue entry ID, so `catalog import` can recognise a run the
	// runner has already catalogued.
	SessionID    string `json:"session_id,omitempty"`
	Scenario     string `json:"scenario"`
	ScenarioHash string `json:"scenario_hash"`
	GitSHA       string `json:"git_sha"`
	// ConnectVersion is the git-describe string of the build under test.
	ConnectVersion string        `json:"connect_version,omitempty"`
	StartedAt      time.Time     `json:"started_at"`
	FinishedAt     time.Time     `json:"finished_at"`
	Infra          ResultInfra   `json:"infra"`
	Dataset        ResultDataset `json:"dataset"`
	Points         []PointResult `json:"points"`
}

type ResultInfra struct {
	RunnerInstanceType  string `json:"runner_instance_type"`
	SourceInstanceClass string `json:"source_instance_class"`
	SourceStorageGB     int    `json:"source_storage_gb"`
	Region              string `json:"region"`
}

type ResultDataset struct {
	Rows         int64 `json:"rows"`
	RowSizeBytes int   `json:"row_size_bytes"`
	TotalBytes   int64 `json:"total_bytes"`
}

type PointResult struct {
	VCPU      int         `json:"vcpu"`
	Engine    string      `json:"engine"`
	Samples   []Sample    `json:"samples"`
	Summary   Summary     `json:"summary"`
	Anomalies []Anomaly   `json:"anomalies,omitempty"`
	Prom      []PromPoint `json:"prom,omitempty"`

	// Arm is the matrix.arms id this point measured; empty for arm-less sweeps.
	Arm string `json:"arm,omitempty"`
	// Binary is the logical binary name (see Arm.Binary) this point
	// launched, or "" for the scenario's single default staged binary. Set
	// for a soak base-vs-PR run's points, empty for every other scenario.
	Binary string `json:"binary,omitempty"`
	// GOMAXPROCS is the runtime P count measured at this point. Equal to VCPU
	// unless an arm oversubscribed it.
	GOMAXPROCS int `json:"gomaxprocs,omitempty"`
	// Streams is the number of pipelines launched for this point (1 for a
	// single-config run, >1 for a streams-mode arm). Populated for every
	// point, arm-less included (where it is always 1, matching the
	// GOMAXPROCS field's existing precedent of always carrying the measured
	// value rather than omitting it for arm-less rows) — see finding #5 of
	// the final whole-branch review for why this was chosen over keeping
	// arm-less rows byte-identical to pre-arms JSON.
	Streams int `json:"streams,omitempty"`

	// BrokerSeries is the broker-side throughput at this vCPU point — the
	// canonical fairness instrument Summary is derived from. It also serves
	// as a cross-check against the rolling-stats-derived samples above.
	BrokerSeries []TopicPoint `json:"broker_series,omitempty"`

	// Backlog is the end-to-end backlog proxy (see ComputeBacklog), present
	// only when the scenario set an expected write rate (soak scenarios).
	// Empty for every non-soak point.
	Backlog []BacklogPoint `json:"backlog,omitempty"`

	// ProducerRateMsgPerSec is a stack-none point's achieved producer rate:
	// the source topic's high-watermark growth over the window.
	ProducerRateMsgPerSec float64 `json:"producer_rate_msg_s,omitempty"`
	// AchievedWorkloadRatePerSec is the CDC writer's median reported rate
	// over the window, in rows/s; 0 when it reported none.
	AchievedWorkloadRatePerSec float64 `json:"achieved_workload_rate_per_sec,omitempty"`
	// ConsumerLagEnd is a stack-none point's consumer group lag at window
	// end, in records. Nil for every other scenario.
	ConsumerLagEnd *int64 `json:"consumer_lag_end,omitempty"`
}

// WriteResultJSON writes the result to <dir>/<connector>/<scenario>/<timestamp>.json.
// Connector and scenario are inferred from r.Scenario (format "connector/scenario").
func WriteResultJSON(dir string, r *Result) (string, error) {
	parts := strings.SplitN(r.Scenario, "/", 2)
	if len(parts) != 2 {
		return "", fmt.Errorf("scenario %q is not connector/scenario", r.Scenario)
	}
	outDir := filepath.Join(dir, parts[0], parts[1])
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", err
	}
	stamp := r.StartedAt.UTC().Format("2006-01-02T15-04-05Z")
	out := filepath.Join(outDir, stamp+".json")
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(out, raw, 0o644); err != nil {
		return "", err
	}
	return out, nil
}

//go:embed templates/result.md.tmpl
var resultMarkdownTmpl string

type markdownView struct {
	ScenarioShort string
	Date          string
	Description   string
	GitSHA        string
	GitShortSHA   string
	Infra         ResultInfra
	Dataset       ResultDataset
	WorkloadLine  string
	Rows          []markdownRow
	Anomalies     []anomalyView
	JSONPath      string
}

type markdownRow struct {
	VCPU           int
	GOMAXPROCS     int
	Arm            string
	Engine         string
	MedianMB       string
	MeanMB         string
	MeanMsg        string
	BrokerMedianMB string
	P5MB           string
	P95MB          string
	MedianMsgFC    string
}

type anomalyView struct {
	VCPU        int
	DurationSec int
	MinRatio    float64
	StartT      int
	// Dip is true for a throughput dip; other anomalies (Kind set) print
	// Note instead of the dip sentence.
	Dip  bool
	Note string
}

// AppendMarkdown appends a results section to the target file.
// The description argument is the scenario's prose description.
func AppendMarkdown(target string, r *Result, description string) error {
	parts := strings.SplitN(r.Scenario, "/", 2)
	if len(parts) != 2 {
		return fmt.Errorf("scenario %q is not connector/scenario", r.Scenario)
	}

	// One row per point, in result order (arm-less sweeps: one per vCPU;
	// arm sweeps: one per vCPU × arm).
	var rows []markdownRow
	var anomalies []anomalyView
	for _, p := range r.Points {
		var brokerMedian float64
		if len(p.BrokerSeries) > 0 {
			rates := make([]float64, len(p.BrokerSeries))
			for j, b := range p.BrokerSeries {
				rates[j] = b.MBPerSec
			}
			sort.Float64s(rates)
			brokerMedian = rates[len(rates)/2]
		}
		rows = append(rows, markdownRow{
			VCPU:           p.VCPU,
			GOMAXPROCS:     p.GOMAXPROCS,
			Arm:            p.Arm,
			Engine:         p.Engine,
			MedianMB:       fmt.Sprintf("%12.0f", p.Summary.MedianMBPerSec),
			MeanMB:         fmt.Sprintf("%12.3f", p.Summary.MeanMBPerSec),
			MeanMsg:        formatThousands(int64(p.Summary.MeanMsgPerSec)),
			BrokerMedianMB: fmt.Sprintf("%12.0f", brokerMedian),
			P5MB:           fmt.Sprintf("%11.0f", p.Summary.P5MBPerSec),
			P95MB:          fmt.Sprintf("%12.0f", p.Summary.P95MBPerSec),
			MedianMsgFC:    formatThousands(int64(p.Summary.MedianMsgPerSec)),
		})
		for _, a := range p.Anomalies {
			anomalies = append(anomalies, anomalyView{
				VCPU: p.VCPU, DurationSec: a.DurationSec, MinRatio: a.MinRatio, StartT: a.StartT,
				Dip: a.Kind == "", Note: a.Note,
			})
		}
	}

	workload := ""
	if r.Dataset.Rows > 0 {
		workload = fmt.Sprintf("%s rows × %d B = ~%d GB",
			formatThousands(r.Dataset.Rows), r.Dataset.RowSizeBytes, r.Dataset.TotalBytes/(1<<30))
	}

	gitShort := r.GitSHA
	if len(gitShort) > 9 {
		gitShort = gitShort[:9]
	}

	view := markdownView{
		ScenarioShort: parts[1],
		Date:          r.StartedAt.UTC().Format("2006-01-02"),
		Description:   description,
		GitSHA:        r.GitSHA,
		GitShortSHA:   gitShort,
		Infra:         r.Infra,
		Dataset:       r.Dataset,
		WorkloadLine:  workload,
		Rows:          rows,
		Anomalies:     anomalies,
		JSONPath:      fmt.Sprintf("results/%s/%s/%s.json", parts[0], parts[1], r.StartedAt.UTC().Format("2006-01-02T15-04-05Z")),
	}

	t, err := template.New("result").Parse(resultMarkdownTmpl)
	if err != nil {
		return err
	}
	var sb strings.Builder
	if err := t.Execute(&sb, view); err != nil {
		return err
	}

	f, err := os.OpenFile(target, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteString("\n\n"); err != nil {
		return err
	}
	_, err = f.WriteString(sb.String())
	return err
}

func formatThousands(n int64) string {
	in := strconv.FormatInt(n, 10)
	if len(in) <= 3 {
		return in
	}
	var sb strings.Builder
	pre := len(in) % 3
	if pre > 0 {
		sb.WriteString(in[:pre])
		if len(in) > pre {
			sb.WriteString(",")
		}
	}
	for i := pre; i < len(in); i += 3 {
		sb.WriteString(in[i : i+3])
		if i+3 < len(in) {
			sb.WriteString(",")
		}
	}
	return sb.String()
}
