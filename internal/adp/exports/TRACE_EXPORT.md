# Trace export pipelines

Two configs export OpenTelemetry traces from a pair of Redpanda topics, one
written by a gateway and one by agents. Each record on either topic is one
OTLP `ExportTraceServiceRequest`, as schema-registry-framed protobuf.

| Config | Destination |
|---|---|
| `trace-export-otlp-http.yaml` | An OTLP/HTTP endpoint, as OTLP JSON. Set up for Langfuse. |
| `trace-export-s3.yaml` | An S3 bucket, as gzipped NDJSON, one span per line. |

Each file is submitted unchanged to the Redpanda Cloud pipeline API and runs
as its own pipeline with its own consumer group, so one can lag or stall
without affecting the other. The tests here run both against the real wire
format.

Flow: `redpanda` input (SASL/SCRAM, TLS) → `schema_registry_decode`
(protobuf, proto names) → Bloblang and `unarchive` (one message per span,
with its resource and scope copied onto it) → Bloblang (remove internal
attributes and, in metadata mode, content) → batches of spans → `otlp_http`
or `aws_s3`. The processors run inside a `try`, so a record that fails one
step skips the rest and keeps that first error.

## Inputs

Variables Redpanda Cloud injects into every pipeline pod:
`REDPANDA_BROKERS`, `REDPANDA_SCHEMA_REGISTRY_URL`, `REDPANDA_TLS_ENABLED`
and `REDPANDA_PIPELINE_ID`. The consumer groups are
`trace-export-http-<id>` and `trace-export-s3-<id>`.

Secrets both configs read:

| Secret | Default | Meaning |
|---|---|---|
| `TRACE_EXPORT_GATEWAY_TOPIC` | required | topic the gateway writes to |
| `TRACE_EXPORT_AGENT_TOPIC` | required | topic agents write to |
| `TRACE_EXPORT_KAFKA_USERNAME` | required | SCRAM user that can read both topics and their schemas |
| `TRACE_EXPORT_KAFKA_PASSWORD` | required | |
| `TRACE_EXPORT_START_OFFSET` | `earliest` | where a new pipeline starts: `earliest` exports everything the topics retain, `latest` only what arrives after it starts |
| `TRACE_EXPORT_CONTENT_MODE` | `full` | `metadata` removes prompts, responses, tool call arguments and results, and span events. Any other value fails every record |
| `TRACE_EXPORT_INTERNAL_ATTRIBUTE_PREFIXES` | `redpanda.,aigw.` | attributes whose key starts with one of these, separated by commas, are removed. A lone `,` removes none: an empty value means the default |

`trace-export-otlp-http.yaml`:

| Secret | Default | Meaning |
|---|---|---|
| `TRACE_EXPORT_HTTP_ENDPOINT` | required | base URL; the output appends `/v1/traces` |
| `TRACE_EXPORT_HTTP_AUTHORIZATION` | required | whole `Authorization` header value, sent as text. Malformed `${!` syntax in it stops the pipeline from starting |
| `TRACE_EXPORT_HTTP_CONTENT_TYPE` | `json` | `json` or `protobuf` |
| `TRACE_EXPORT_HTTP_COMPRESSION` | `none` | `none` or `gzip`. The target must accept `Content-Encoding: gzip` |
| `TRACE_EXPORT_HTTP_ROOT_CAS` | empty | PEM certificate blocks only, of the authority that signed the target's certificate, for a private one. When set, the system authorities are not trusted |
| `TRACE_EXPORT_HTTP_BATCH_COUNT` | `500` | most spans in one request |
| `TRACE_EXPORT_HTTP_BATCH_PERIOD` | `5s` | longest wait before a request is sent |
| `TRACE_EXPORT_RESOURCE_ATTRIBUTES` | empty | resource attributes to set on every span, as `key=value` pairs separated by commas |

`trace-export-s3.yaml`:

| Secret | Default | Meaning |
|---|---|---|
| `TRACE_EXPORT_S3_BUCKET` | required | |
| `TRACE_EXPORT_S3_REGION` | required | |
| `TRACE_EXPORT_S3_PREFIX` | `traces` | key prefix, no trailing slash |
| `TRACE_EXPORT_AWS_ACCESS_KEY_ID`, `TRACE_EXPORT_AWS_SECRET_ACCESS_KEY` | empty | static credentials |
| `TRACE_EXPORT_AWS_ROLE_ARN`, `TRACE_EXPORT_AWS_ROLE_EXTERNAL_ID` | empty | role to assume |
| `TRACE_EXPORT_S3_OBJECT_ACL` | `bucket-owner-full-control` | |
| `TRACE_EXPORT_S3_SSE`, `TRACE_EXPORT_S3_KMS_KEY_ID` | empty | server-side encryption |
| `TRACE_EXPORT_S3_ENDPOINT`, `TRACE_EXPORT_S3_FORCE_PATH_STYLE` | empty, `false` | for S3-compatible stores |
| `TRACE_EXPORT_S3_BATCH_COUNT` | `500` | most spans in one object |
| `TRACE_EXPORT_S3_BATCH_PERIOD` | `60s` | longest wait before an object is written |

## Behaviour

Both:

- A new pipeline reads both topics from the start, so it exports everything
  the topics retain, unless `TRACE_EXPORT_START_OFFSET` is `latest`.
- A record that fails a processing step exports none of its spans. It is
  logged at ERROR with its topic, partition and offset and retried without
  end, and nothing behind it on its partition is committed. That covers a
  record that cannot be decoded, one that is not an export request, one
  holding a span without a `trace_id` or `span_id`, and a write the
  destination rejects, apart from the cases below for OTLP/HTTP. The retry
  is the `redpanda` input's, so a restart exports the records behind it
  again. Delivery is at least once per span: a record's spans can go out in
  different batches, and if one batch fails the whole record is retried.
- The input has no batching, and must not be given any. With input batching
  a rejected record is not the one retried, and the pipeline commits past it.
- A request with no spans exports nothing.
- Internal attributes are removed from spans, resources, scopes, events and
  links. Metadata mode also removes the content attributes and all span
  events.
- `unordered_processing` is on. Without it a batching output that is not
  Kafka is limited to one small batch per partition per flush.

`trace-export-otlp-http.yaml`:

- The `otlp_http` output turns each batch of spans into one OTLP request. It
  needs an enterprise license. It has no batching of its own, so it sits
  inside a `broker` output that has.
- A batch the target answers with 400, 413 or 422 is sent again as one
  request per span. A span that gets one of those answers again is dropped
  and logged at ERROR with the target's message, and the rest are exported.
  A target that answers 400 to everything, such as one that cannot read the
  requests, therefore loses every span. The check for the status reads the
  error text of `otlp_http`.
- Any other failure, such as an outage, a timeout, 401 or 429, drops
  nothing. The batch is sent again about once a second until the target
  takes it.
- A 2xx answer that reports rejected spans (a partial success) is not sent
  again. Those spans are lost, with a warning at most once a minute.
- A request holds up to 500 spans or 1 MiB of spans, or whatever arrived in
  5 s. A span larger than that goes in a request of its own.
- It sends two headers: `Authorization` and `x-langfuse-ingestion-version: 4`.
  A target that needs other headers needs the `headers` block edited.
- `TRACE_EXPORT_RESOURCE_ATTRIBUTES` is for a target that routes on a
  resource attribute, such as `openinference.project.name=my-project`. A
  pair replaces the attribute of the same key, the last pair for a key wins,
  and a pair with no key is ignored. Keys and values are percent-decoded, as
  in `OTEL_RESOURCE_ATTRIBUTES`: write a comma as `%2C` and an apostrophe as
  `%27`. A comma that is not encoded ends the value. An apostrophe that is
  not encoded can stop the config loading or cut the value short. The
  pipeline reads the pairs as
  data through a cache, not as part of a mapping, so text a customer typed
  cannot change what the pipeline does.
- Some targets take only protobuf: set `TRACE_EXPORT_HTTP_CONTENT_TYPE` to
  `protobuf`. Arize Phoenix answers 415 to JSON. Langfuse must stay on
  `json`: it accepts a protobuf request but answers with a body the output
  cannot read as protobuf, so the request counts as failed and is sent
  again without end.
- The output fails a batch that holds a span with a field it does not know.
  Every field in `testdata/traces/rawtraces.proto` has a counterpart today.
  A field added to the topics' schema would stall this pipeline for every
  record that carries it.
- The other secrets that reach a mapping (content mode, internal prefixes)
  are substituted into it as text, inside raw string literals. Treat them as
  configuration: do not put text from outside in them.

`trace-export-s3.yaml`:

- Each line is the span's fields under their protobuf names, with ids as hex
  (a link's too) and times as nanosecond strings, plus `resource`, `scope`
  and `source_topic`.
- Objects go under `<prefix>/year=YYYY/month=MM/day=DD/hour=HH/` in UTC, by
  each span's end time, or its start time if it has not ended. An object
  holds the spans of one topic and one hour.
- Both topics share the prefix. A commented `path` line in the config shows
  one prefix per topic.

## Throughput and memory

`BenchmarkTraceProcessors` runs a config's processors in-process, with no
broker or destination. `BenchmarkIntegrationTraceExport` runs the whole
config against Redpanda and a real destination. On an 11-core laptop, with
the fixtures as they are (about 3.4 KB and 3 spans a record):

| Benchmark | Config | Spans/s | Peak live heap |
|---|---|---|---|
| Processors, one core | S3 | 14,000 | 21 MB |
| Processors, one core | OTLP/HTTP | 15,000 | 21 MB |
| Processors, all cores | S3 | 46,000 | 160 MB |
| Processors, all cores | OTLP/HTTP | 54,000 | 114 MB |
| End to end, 20,000 records | S3 | 12,000 | 138 MB |
| End to end, 20,000 records | OTLP/HTTP | 12,000 | 182 MB |

Heap figures are for the whole test binary, so they are upper bounds. The
OTLP/HTTP figure end to end includes the in-process target.

```
go test ./internal/adp/exports -run '^$' -bench '^BenchmarkTraceProcessors$' -benchtime 20000x
go test ./internal/adp/exports -run '^BenchmarkIntegrationTraceExport$' -bench '^BenchmarkIntegrationTraceExport$' -benchtime 20000x
```

### Sizing for a 400 MB pod

Measured on 0.1 CPU and 400 MB, draining a backlog, with no `GOMEMLIMIT`
unless stated:

| Pipeline | Records | Peak memory | Throughput |
|---|---|---|---|
| S3 | 8,000 of 30 KB, 24,762 spans | 255 MiB | 185 spans/s |
| OTLP/HTTP | 8,000 of 30 KB, 24,762 spans | 194 MiB | 185 spans/s |
| S3 | 400 of 1 MB, 1,228 spans | 329 MiB | 13 spans/s |
| OTLP/HTTP | 400 of 1 MB, 1,228 spans | 374 MiB | 16 spans/s |
| OTLP/HTTP, `GOMEMLIMIT=300MiB` | 400 of 1 MB, 1,228 spans | 304 MiB | 16 spans/s |
| OTLP/HTTP, gzip | 8,000 of 30 KB, 24,762 spans | 205 MiB | 193 spans/s |
| OTLP/HTTP, gzip, `GOMEMLIMIT=300MiB` | 400 of 1 MB, 1,228 spans | 303 MiB | 7 to 10 spans/s |

Set `GOMEMLIMIT` to about `300MiB` on the pod. Without it the OTLP/HTTP
pipeline is sometimes OOM killed on 1 MB records, and with gzip it was
every time. Most of what it holds at the peak is garbage the Go runtime has
not collected yet.

Memory also depends on how well the records compress. `fetch_max_bytes` is a
compressed size, and what a fetch decompresses to is held on the heap.

`TestSaturateTraceExport` produced these. It runs the cloud binary in a
container with the pod's limits against a backlog, and records memory, CPU,
the Go heap and progress every second:

```
SATURATE=1 SATURATE_TARGET=http go test ./internal/adp/exports -run '^TestSaturateTraceExport$' -v -timeout 2h
```

`checkpoint_limit` counts records, not bytes.

## Tests

- `TestTraceConfigsBuildWithRequiredInputsOnly`: each config lints and builds
  with only its required inputs, for each S3 credential mechanism.
- `TestTraceConfigsUseOnlyCloudComponents`: every component used is in the
  Redpanda Cloud distribution.
- `TestTraceResourceAttributes`: the OTLP/HTTP config sets the configured
  resource attributes on every span, in place of any it had. Covers
  duplicate and keyless pairs, percent-encoded keys and values, metadata
  mode, and values holding quotes, backslashes, interpolation syntax and
  mapping code, which must arrive as text.
- `TestTraceHTTPRejectedSpans`: the OTLP/HTTP config's processors and
  output against a target that rejects requests. A span answered 400 or 422
  is dropped alone and every other span arrives once, with and without
  gzip. A batch answered 413 arrives span by span. A single span that fails
  is retried without the batch being sent again. A 503 is retried as a
  batch, 401 and 429 drop nothing, and a partial success is not sent again.
- `TestTraceHTTPBothTriesHaveTheSameSettings`: the two `otlp_http` outputs
  of the OTLP/HTTP config differ only in `drop_on_status`.
- `TestTraceProcessors`: each config's processors in-process, with an
  in-memory schema registry, in full and metadata mode. Every fixture span
  comes out as the fixtures say it should. Also: a span with nothing optional
  on it, internal attributes on the scope, events and links, a span without
  an id (its whole record fails), a mistyped content mode (every record
  fails), a request with no spans, an undecodable
  record between good ones (flagged with the decode error, left untouched)
  and a record under another schema.
- `TestIntegrationTraceExport`: both configs against Redpanda with SASL and
  schema-registry basic auth, localstack S3 and an in-process OTLP/HTTP
  target. It produces `testdata/traces` in the producers' wire format and
  checks:
  - every span reaches each destination exactly once, equal to what the
    fixtures say it should be, with internal attributes removed;
  - object keys follow the key scheme, under the default prefix when none is
    given, and every span in an object is from the key's topic and hour;
  - requests go to `<endpoint>/v1/traces` as uncompressed JSON with the two
    headers;
  - metadata mode removes the content attributes and events;
  - configured resource attributes arrive on every span at the target;
  - with the content type set to protobuf, every span arrives exactly once;
  - Arize Phoenix, run in a container, files every span under the project
    named by `openinference.project.name` and none under its default;
  - with the target answering 503 to its first requests, every span still
    arrives;
  - a span the target answers 400 to is dropped alone: every other span
    arrives once and the pipeline commits past it;
  - a pipeline stopped and started again under the same id exports only what
    is new;
  - with the start offset set to `latest`, a new pipeline exports only what
    is produced after it starts;
  - a record with a 4 MiB span, about the most the producers allow, goes
    through both;
  - with an undecodable record in a topic, neither destination receives it,
    the good spans around it are still exported, and neither pipeline ever
    commits past it.

Run the integration test with `task test:integration -- exports`.

## Not covered

Role-based S3 auth, AWS S3 itself, `https` targets, and OTLP services other
than Arize Phoenix.
