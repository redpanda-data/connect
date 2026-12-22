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

package main

import (
	"flag"
	"io"
)

// cmdParse summarises a Connect log that was captured some other way, such as
// a run of a suite that has no manifest yet.
func cmdParse(args []string, stdin io.Reader, stdout io.Writer) error {
	fs := flag.NewFlagSet("parse", flag.ExitOnError)
	withSamples := fs.Bool("samples", false, "Include every sample, not only the summary")
	_ = fs.Parse(args)

	stats, err := parseStats(stdin)
	if err != nil {
		return err
	}
	out := struct {
		Messages int64    `json:"messages"`
		Summary  Summary  `json:"summary"`
		Total    *Total   `json:"total,omitempty"`
		Samples  []Sample `json:"samples,omitempty"`
	}{Messages: messageCount(stats.samples), Summary: summarise(stats.samples), Total: stats.total}
	if *withSamples {
		out.Samples = stats.samples
	}
	return writeJSON(stdout, out)
}
