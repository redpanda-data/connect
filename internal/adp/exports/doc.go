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

// Package exports holds Redpanda Connect pipelines that export data from
// Redpanda topics, together with the tests that pin their behaviour:
//
//   - An OCSF audit log, read as schema-registry-framed protobuf, to an S3
//     bucket as gzipped NDJSON. See README.md.
//   - OpenTelemetry traces, read as schema-registry-framed OTLP export
//     requests, to an OTLP/HTTP endpoint and to an S3 bucket as gzipped
//     NDJSON. See TRACE_EXPORT.md.
package exports

import _ "embed"

// Config is the pipeline configuration, verbatim. It contains no templating:
// everything deployment-specific is a ${VAR} reference resolved by
// Connect at start from the variables Redpanda Cloud injects into pipeline
// pods and from fixed-name dataplane secrets.
//
//go:embed audit-log-export.yaml
var Config string

// TraceExportOTLPHTTPConfig is the pipeline configuration that exports traces
// to an OTLP/HTTP endpoint, verbatim. Like Config it contains no templating.
//
//go:embed trace-export-otlp-http.yaml
var TraceExportOTLPHTTPConfig string

// TraceExportS3Config is the pipeline configuration that exports traces to an
// S3 bucket, verbatim. Like Config it contains no templating.
//
//go:embed trace-export-s3.yaml
var TraceExportS3Config string
