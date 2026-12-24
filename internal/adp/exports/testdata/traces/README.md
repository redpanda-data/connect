# Trace test data

- `rawtraces.proto`: the OTLP trace schema both producers register in the
  Schema Registry under their topic's `-value` subject, as the registry
  returns it. `ExportTraceServiceRequest` is its first message.
- `gateway-requests.jsonl`: 35 records from the gateway's topic, holding 97
  spans.
- `agent-requests.jsonl`: 17 records from the agents' topic, holding 64
  spans.
- `sink/`: a small OTLP/HTTP endpoint that counts the spans it is sent. The
  saturation harness runs it as the OTLP/HTTP pipeline's destination.

Each line is one record as `{"key", "headers", "value"}`: the Kafka record
key (`<tenant id>/<trace id>`), its headers, and the value decoded to
protojson with proto field names.

The spans come from a traffic simulator that mirrors the span shapes and
attributes the producers emit: gateway requests, LLM proxy calls and MCP
calls on the gateway side; agent runs, chat calls and tool calls on the agent
side. It uses scripted personas and a fake model, so identifiers and message
text are illustrative. The agent records are the simulator's output as
written to the topic. The gateway records were written by the gateway's own
trace exporter, fed the simulator's gateway spans, so their grouping, keys
and headers are what the gateway produces.

Differences from production traffic: span durations are milliseconds or
less, message bodies are short, and the gateway spans went through a single
export batch.
