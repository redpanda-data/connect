// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package otlp

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/klauspost/compress/gzip"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"golang.org/x/time/rate"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "buf.build/gen/go/redpandadata/otel/protocolbuffers/go/redpanda/otel/v1"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/utils/netutil"
	"github.com/redpanda-data/benthos/v4/public/utils/redact"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp/otlpconv"
	"github.com/redpanda-data/connect/v4/internal/license"
	"github.com/redpanda-data/connect/v4/internal/oauth2"
)

const (
	hoFieldEndpoint        = "endpoint"
	hoFieldContentType     = "content_type"
	hoFieldCompression     = "compression"
	hoFieldHeaders         = "headers"
	hoFieldTimeout         = "timeout"
	hoFieldProxyURL        = "proxy_url"
	hoFieldFollowRedirects = "follow_redirects"
	hoFieldDisableHTTP2    = "disable_http2"
	hoFieldTLS             = "tls"
	hoFieldDropOnStatus    = "drop_on_status"

	defaultContentType = "protobuf"

	hoCompressionNone = "none"
	hoCompressionGzip = "gzip"

	maxErrorBodySize = 1024
	// maxResponseBodySize is the most that is read of a 2xx response body.
	// The OTLP specification recommends this limit.
	maxResponseBodySize = 4 << 20
)

type httpOutputConfig struct {
	Endpoint    string
	ContentType string
	Gzip        bool
	Headers     map[string]*service.InterpolatedString
	// StaticHeaders is set in place of Headers when the header values are
	// not interpolated.
	StaticHeaders   http.Header
	DropOnStatus    []int
	AuthToken       string
	Timeout         time.Duration
	ProxyURL        string
	FollowRedirects bool
	DisableHTTP2    bool
	AuthSigner      func(*http.Request) error
	OAuth2          oauth2.Config
	TLS             tlsClientConfig
	DialerConfig    netutil.DialerConfig
}

// HTTPOutputSpec returns the configuration spec for the OTLP HTTP output.
func HTTPOutputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Stable().
		Categories("Services").
		Version("4.78.0").
		Summary("Send OpenTelemetry traces, logs, and metrics via OTLP/HTTP protocol.").
		Description(`
Sends OpenTelemetry telemetry data to a remote collector via OTLP/HTTP protocol.

Accepts batches of Redpanda OTEL v1 messages (spans, log records, or metrics) and converts them to OTLP format for transmission to OpenTelemetry collectors.

== Input format

This output expects messages in Redpanda OTEL v1 format (protobuf or JSON, detected automatically) with the following metadata:

- `+"`otel_signal_type`"+`: The signal type (`+"`trace`"+`, `+"`log`"+`, or `+"`metric`"+`)

Messages produced by the `+"`otlp_grpc`"+` and `+"`otlp_http`"+` inputs already include this metadata.

A field or enum value name in a JSON message that the Redpanda OTEL v1 format does not have is dropped, and the rest of the message is sent. A JSON message with no known field fails every message of its signal type. Other signal types in the same batch are still sent.

A batch can contain messages of more than one signal type. The messages of each signal type are converted to a single OTLP export request and sent using HTTP POST.

== Endpoints

The output automatically appends the signal type path to the base endpoint:

- Traces: `+"`{endpoint}/v1/traces`"+`
- Logs: `+"`{endpoint}/v1/logs`"+`
- Metrics: `+"`{endpoint}/v1/metrics`"+`

== Content types

The `+"`content_type`"+` field supports two content types:

- `+"`protobuf`"+` (default): `+"`application/x-protobuf`"+`
- `+"`json`"+`: `+"`application/json`"+`

== Responses

A 2xx response is treated as success, apart from the two cases in this section that can fail the batch: a partial success, and a body that cannot be decoded. The response body is only read for a partial success, where the collector reports rejected spans, log records or data points. The `+"`partial_success`"+` field sets whether that fails the batch.

The body is decoded according to the `+"`Content-Type`"+` header of the response, which can differ from the content type of the request. If the header is missing or is neither JSON nor protobuf, a body that starts a JSON object is decoded as JSON. Any other body is decoded as the content type of the request. An empty body is treated as success. A body that cannot be read, or is larger than 4MiB, is treated as success and logs a warning, at most once a minute. A body that cannot be decoded fails the batch. The exception is a response that declares JSON or protobuf: it is then treated as success and logs a warning, at most once a minute.

Any other response fails the batch, and the batch is sent again. A collector answers some requests the same way every time, such as a 400 for a span it cannot accept. The `+"`drop_on_status`"+` field lists the status codes for which the batch is dropped instead.

== Authentication

This output supports the following authentication methods:

- Basic authentication
- OAuth v1
- OAuth v2 (requires TLS to be enabled)
- JWT
`).
		Fields(
			service.NewStringField(hoFieldEndpoint).
				Description("The HTTP endpoint of the remote OTLP collector (without the signal path)."),
			service.NewStringEnumField(hoFieldContentType, "protobuf", "json").
				Description("Content type for HTTP requests. Options: 'protobuf' or 'json'. The response is decoded according to its own `Content-Type` header, so a collector can answer in either.").
				Default(defaultContentType).
				Advanced(),
			service.NewStringEnumField(hoFieldCompression, hoCompressionNone, hoCompressionGzip).
				Description("How to compress the body of each request. With `gzip` the request has the header `Content-Encoding: gzip`, which the collector must support.").
				Default(hoCompressionNone).
				Advanced().
				Version("4.122.0"),
			service.NewInterpolatedStringMapField(hoFieldHeaders).
				Description("A map of headers to add to the request.").
				Example(map[string]any{
					"X-Custom-Header": "value",
					"traceparent":     `${! tracing_span().traceparent }`,
				}).
				Default(map[string]any{}).
				Advanced(),
			interpolateHeaderValuesField(),
			partialSuccessField(),
			service.NewIntListField(hoFieldDropOnStatus).
				Description("A list of HTTP status codes of the collector for which the messages of the request are dropped. The output logs an error with the status and the message of the collector, and the messages are not sent again. Use this for a status that the collector repeats for the same request, so that one message it cannot accept does not block the ones behind it. The response does not say which messages caused it, so all messages of the request are lost. Do not list 429, 502, 503 or 504: a collector that is busy or down answers with those, and every batch sent meanwhile would be dropped.").
				Example([]any{400, 413, 422}).
				Default([]any{}).
				Advanced().
				Version("4.122.0"),
			service.NewDurationField(hoFieldTimeout).
				Description("Timeout for HTTP requests.").
				Default("30s").
				Advanced(),
			service.NewStringField(hoFieldProxyURL).
				Description("An optional HTTP proxy URL.").
				Advanced().
				Default(""),
			service.NewBoolField(hoFieldFollowRedirects).
				Description("Whether to follow redirects, which are responses with 300-399 status codes, from the OTLP endpoint. When disabled, the output does not request the URL in the `Location` header, and the write fails with an unexpected status error.").
				ShortDescription("Whether to follow redirects from the OTLP endpoint.").
				Advanced().
				Default(false),
			service.NewBoolField(hoFieldDisableHTTP2).
				Description("Whether or not to disable HTTP/2.").
				Advanced().
				Default(false),
			service.NewObjectField(hoFieldTLS,
				tlsClientConfigFields()...,
			).Description("TLS configuration for HTTP client.").
				Advanced().
				Optional(),
			netutil.DialerConfigSpec(),
		).
		Fields(service.NewHTTPRequestAuthSignerFields()...).
		Fields(service.NewOAuth2Field("oauth2")).
		Fields(service.NewOutputMaxInFlightField())
}

//------------------------------------------------------------------------------

type httpOTLPOutput struct {
	otlpOutput

	conf        httpOutputConfig
	client      *http.Client
	tracesURL   string
	logsURL     string
	metricsURL  string
	contentType string

	// undecodableLog limits the warning for a 2xx response that cannot be
	// decoded, which a collector would otherwise cause for every batch.
	undecodableLog rate.Sometimes
}

// HTTPOutputFromParsed creates an OTLP HTTP output from a parsed config.
func HTTPOutputFromParsed(pConf *service.ParsedConfig, mgr *service.Resources) (service.BatchOutput, error) {
	if err := license.CheckRunningEnterprise(mgr); err != nil {
		return nil, err
	}

	var (
		conf httpOutputConfig
		err  error
	)

	// Parse HTTP-specific config
	if conf.Endpoint, err = pConf.FieldString(hoFieldEndpoint); err != nil {
		return nil, err
	}
	conf.Endpoint = strings.TrimSuffix(conf.Endpoint, "/")

	if conf.ContentType, err = pConf.FieldString(hoFieldContentType); err != nil {
		return nil, err
	}
	compression, err := pConf.FieldString(hoFieldCompression)
	if err != nil {
		return nil, err
	}
	switch compression {
	case hoCompressionNone:
	case hoCompressionGzip:
		conf.Gzip = true
	default:
		return nil, fmt.Errorf("invalid %s: %s", hoFieldCompression, compression)
	}
	interpolateHeaders, err := pConf.FieldBool(fieldInterpolateHeaderValues)
	if err != nil {
		return nil, err
	}
	if interpolateHeaders {
		if conf.Headers, err = pConf.FieldInterpolatedStringMap(hoFieldHeaders); err != nil {
			return nil, err
		}
	} else {
		headers, err := pConf.FieldStringMap(hoFieldHeaders)
		if err != nil {
			return nil, err
		}
		conf.StaticHeaders = make(http.Header, len(headers))
		for k, v := range headers {
			conf.StaticHeaders.Set(k, v)
		}
	}
	if conf.DropOnStatus, err = pConf.FieldIntList(hoFieldDropOnStatus); err != nil {
		return nil, err
	}
	for _, code := range conf.DropOnStatus {
		if code < 300 || code > 599 {
			return nil, fmt.Errorf("%s: %d is not a status code from 300 to 599", hoFieldDropOnStatus, code)
		}
	}
	if conf.Timeout, err = pConf.FieldDuration(hoFieldTimeout); err != nil {
		return nil, err
	}
	if conf.ProxyURL, err = pConf.FieldString(hoFieldProxyURL); err != nil {
		return nil, err
	}
	if conf.FollowRedirects, err = pConf.FieldBool(hoFieldFollowRedirects); err != nil {
		return nil, err
	}
	if conf.DisableHTTP2, err = pConf.FieldBool(hoFieldDisableHTTP2); err != nil {
		return nil, err
	}

	// Parse auth configuration
	authSigner, err := pConf.HTTPRequestAuthSignerFromParsed()
	if err != nil {
		return nil, fmt.Errorf("parse auth config: %w", err)
	}
	conf.AuthSigner = func(req *http.Request) error {
		return authSigner(nil, req)
	}

	// Parse OAuth2 config
	if pConf.Contains("oauth2") {
		if conf.OAuth2, err = oauth2.ParseConfig(pConf.Namespace("oauth2")); err != nil {
			return nil, fmt.Errorf("parse oauth2 config: %w", err)
		}
		if conf.OAuth2.Enabled && !conf.TLS.Enabled {
			return nil, errors.New("oauth2 requires TLS to be enabled")
		}
	}

	// Parse TLS config
	if pConf.Contains(hoFieldTLS) {
		if conf.TLS, err = parseTLSClientConfig(pConf.Namespace(hoFieldTLS)); err != nil {
			return nil, err
		}
	}

	// Parse netutil dialer config
	if pConf.Contains("tcp") {
		if conf.DialerConfig, err = netutil.DialerConfigFromParsed(pConf.Namespace("tcp")); err != nil {
			return nil, fmt.Errorf("parse tcp config: %w", err)
		}
	}

	// Determine paths for each signal type
	endpointURL, err := redact.ParseURL(conf.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse endpoint: %w", err)
	}
	tracesURL := endpointURL.JoinPath("/v1/traces").String()
	logsURL := endpointURL.JoinPath("/v1/logs").String()
	metricsURL := endpointURL.JoinPath("/v1/metrics").String()

	// Determine content type header
	var contentType string
	switch conf.ContentType {
	case "protobuf":
		contentType = pbContentType
	case "json":
		contentType = jsonContentType
	default:
		return nil, fmt.Errorf("invalid content_type: %s", conf.ContentType)
	}

	base, err := newOTLPOutput(pConf, mgr)
	if err != nil {
		return nil, err
	}
	return &httpOTLPOutput{
		otlpOutput: base,
		conf:       conf,

		tracesURL:   tracesURL,
		logsURL:     logsURL,
		metricsURL:  metricsURL,
		contentType: contentType,

		undecodableLog: rate.Sometimes{Interval: time.Minute},
	}, nil
}

func init() {
	service.MustRegisterBatchOutput("otlp_http", HTTPOutputSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (
			o service.BatchOutput,
			batchPolicy service.BatchPolicy,
			maxInFlight int,
			err error,
		) {
			if o, err = HTTPOutputFromParsed(conf, mgr); err != nil {
				return
			}
			if maxInFlight, err = conf.FieldMaxInFlight(); err != nil {
				return
			}

			return
		})
}

//------------------------------------------------------------------------------

// Connect initializes the HTTP client.
func (o *httpOTLPOutput) Connect(_ context.Context) error {
	if o.client != nil {
		return nil
	}

	// Configure custom dialer with TCP options
	var nd net.Dialer
	if err := netutil.DecorateDialer(&nd, o.conf.DialerConfig); err != nil {
		return fmt.Errorf("configure custom dialer: %w", err)
	}

	// Configure HTTP transport
	tr := &http.Transport{
		ForceAttemptHTTP2: !o.conf.DisableHTTP2,
		DialContext:       nd.DialContext,
	}
	if o.conf.TLS.Enabled {
		tlsConf := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: o.conf.TLS.SkipCertVerify,
		}

		// Load client certificate if provided
		if o.conf.TLS.CertFile != "" && o.conf.TLS.KeyFile != "" {
			cert, err := tls.LoadX509KeyPair(o.conf.TLS.CertFile, o.conf.TLS.KeyFile)
			if err != nil {
				return fmt.Errorf("load TLS certificate: %w", err)
			}
			tlsConf.Certificates = []tls.Certificate{cert}
		}

		tr.TLSClientConfig = tlsConf
	}
	if o.conf.ProxyURL != "" {
		proxyURL, err := redact.ParseURL(o.conf.ProxyURL)
		if err != nil {
			return fmt.Errorf("parse proxy_url string: %w", err)
		}
		tr.Proxy = http.ProxyURL(proxyURL)
	}

	// Create HTTP client, OAuth2 wraps the transport but returns a new client
	client := &http.Client{
		Transport: tr,
		Timeout:   o.conf.Timeout,
	}
	if o.conf.OAuth2.Enabled {
		ctx, _ := o.shutSig.SoftStopCtx(context.Background())
		var err error
		if o.client, err = o.conf.OAuth2.HTTPClient(ctx, client); err != nil {
			return fmt.Errorf("configure oauth2: %w", err)
		}
	} else {
		o.client = client
	}

	// Configure HTTP client
	if !o.conf.FollowRedirects {
		o.client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}

	o.log.Infof("Connected to OTLP HTTP endpoint: %s", redact.String(o.conf.Endpoint))
	return nil
}

// WriteBatch converts and sends a batch of messages to the remote collector.
func (o *httpOTLPOutput) WriteBatch(ctx context.Context, batch service.MessageBatch) error {
	return writeBySignalType(batch, func(signalType SignalType, part service.MessageBatch) error {
		switch signalType {
		case SignalTypeTrace:
			return o.sendTraces(ctx, part)
		case SignalTypeLog:
			return o.sendLogs(ctx, part)
		default:
			return o.sendMetrics(ctx, part)
		}
	})
}

func (o *httpOTLPOutput) sendTraces(ctx context.Context, batch service.MessageBatch) error {
	spans, err := unmarshalBatch[pb.Span](batch, "span")
	if err != nil {
		return fmt.Errorf("unmarshal spans: %w", err)
	}

	headers, err := o.headersFrom(batch)
	if err != nil {
		return fmt.Errorf("headers: %w", err)
	}
	body := marshalContentType(otlpconv.TracesFromRedpanda(spans), o.contentType)
	return o.sendHTTPRequest(ctx, SignalTypeTrace, len(batch), headers, body)
}

func (o *httpOTLPOutput) sendLogs(ctx context.Context, batch service.MessageBatch) error {
	logs, err := unmarshalBatch[pb.LogRecord](batch, "log record")
	if err != nil {
		return fmt.Errorf("unmarshal logs: %w", err)
	}

	headers, err := o.headersFrom(batch)
	if err != nil {
		return fmt.Errorf("headers: %w", err)
	}
	body := marshalContentType(otlpconv.LogsFromRedpanda(logs), o.contentType)
	return o.sendHTTPRequest(ctx, SignalTypeLog, len(batch), headers, body)
}

func (o *httpOTLPOutput) sendMetrics(ctx context.Context, batch service.MessageBatch) error {
	metrics, err := unmarshalBatch[pb.Metric](batch, "metric")
	if err != nil {
		return fmt.Errorf("unmarshal metrics: %w", err)
	}

	headers, err := o.headersFrom(batch)
	if err != nil {
		return fmt.Errorf("headers: %w", err)
	}
	body := marshalContentType(otlpconv.MetricsFromRedpanda(metrics), o.contentType)
	return o.sendHTTPRequest(ctx, SignalTypeMetric, len(batch), headers, body)
}

func (o *httpOTLPOutput) headersFrom(batch service.MessageBatch) (http.Header, error) {
	if o.conf.StaticHeaders != nil {
		return o.conf.StaticHeaders, nil
	}
	if len(o.conf.Headers) == 0 {
		return nil, nil
	}

	m := make(http.Header)
	for k, v := range o.conf.Headers {
		hv, err := batch.TryInterpolatedString(0, v)
		if err != nil {
			return nil, fmt.Errorf("header '%s' interpolation error: %w", k, err)
		}
		m.Set(k, hv)
	}
	return m, nil
}

func (o *httpOTLPOutput) sendHTTPRequest(
	ctx context.Context,
	signalType SignalType,
	messages int,
	headers http.Header,
	body []byte,
) error {
	var url string
	switch signalType {
	case SignalTypeTrace:
		url = o.tracesURL
	case SignalTypeLog:
		url = o.logsURL
	case SignalTypeMetric:
		url = o.metricsURL
	default:
		panic("unreachable: invalid signal type")
	}

	if o.conf.Gzip {
		var err error
		if body, err = gzipBody(body); err != nil {
			return fmt.Errorf("compress HTTP request: %w", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create HTTP request: %w", redact.Error(err, redact.Conns(url)))
	}
	for k, vv := range headers {
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Content-Type", o.contentType)
	if o.conf.Gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}

	// Apply authentication
	if o.conf.AuthSigner != nil {
		if err := o.conf.AuthSigner(req); err != nil {
			return fmt.Errorf("sign HTTP request: %w", err)
		}
	}

	resp, err := o.client.Do(req)
	if err != nil {
		return fmt.Errorf("send HTTP request: %w", redact.Error(err, redact.Conns(url)))
	}
	return o.handleResponse(signalType, messages, resp)
}

var gzipWriters = sync.Pool{
	New: func() any { return gzip.NewWriter(io.Discard) },
}

// gzipBody returns body compressed with gzip.
func gzipBody(body []byte) ([]byte, error) {
	w := gzipWriters.Get().(*gzip.Writer)
	defer gzipWriters.Put(w)

	var buf bytes.Buffer
	w.Reset(&buf)
	if _, err := w.Write(body); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// handleResponse returns an error if the collector did not take the request,
// which held the given number of messages.
func (o *httpOTLPOutput) handleResponse(signalType SignalType, messages int, resp *http.Response) error {
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodySize))
		if err != nil {
			o.log.Warnf("Failed to read error response body: %v", err)
		}
		// Drain the rest so the connection can be reused.
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			o.log.Warnf("Failed to discard response body: %v", err)
		}
		err = fmt.Errorf("unexpected HTTP status: %s", resp.Status)
		if s := errorMessage(msg); s != "" {
			err = fmt.Errorf("%w: %s", err, s)
		}
		if slices.Contains(o.conf.DropOnStatus, resp.StatusCode) {
			o.log.Errorf("Dropped %d %s messages, as %s lists this status: %v",
				messages, signalType, hoFieldDropOnStatus, err)
			return nil
		}
		return err
	}

	// The status code has already said that the collector accepted the batch.
	// The body is only read for a partial success, so a body that cannot be
	// read or is too large must not fail the batch: that would redeliver data
	// the collector already has.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodySize+1))
	if err == nil && len(body) > maxResponseBodySize {
		err = fmt.Errorf("the body is larger than %d bytes", maxResponseBodySize)
	}
	if err != nil {
		o.undecodableLog.Do(func() {
			o.log.Warnf("Treating %s export as accepted: the collector answered %d with a body that could not be read, so any rejected items it reported are unknown. This is logged at most once a minute: %v",
				signalType, resp.StatusCode, err)
		})
		return nil
	}
	var obj interface {
		json.Unmarshaler
		UnmarshalProto(data []byte) error
	}
	switch signalType {
	case SignalTypeTrace:
		obj = ptraceotlp.NewExportResponse()
	case SignalTypeLog:
		obj = plogotlp.NewExportResponse()
	case SignalTypeMetric:
		obj = pmetricotlp.NewExportResponse()
	default:
		panic("unreachable")
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	contentType, declared := responseContentType(resp.Header, body, o.contentType)
	switch contentType {
	case pbContentType:
		err = obj.UnmarshalProto(body)
	case jsonContentType:
		err = obj.UnmarshalJSON(body)
	default:
		panic("unreachable")
	}
	if err != nil {
		// A body that is not an export response at all, such as the page of a
		// proxy, means the endpoint is not a collector, so the batch fails. A
		// collector that declares JSON or protobuf and sends a malformed body
		// has still accepted the batch.
		if !declared {
			return fmt.Errorf("export %s: the endpoint answered %d with a body that is not an OTLP response (Content-Type %q): %w",
				signalType, resp.StatusCode, resp.Header.Get("Content-Type"), err)
		}
		o.undecodableLog.Do(func() {
			o.log.Warnf("Treating %s export as accepted: the collector answered %d with a body that could not be decoded (Content-Type %q), so any rejected items it reported are unknown. This is logged at most once a minute: %v",
				signalType, resp.StatusCode, resp.Header.Get("Content-Type"), err)
		})
		return nil
	}

	switch r := obj.(type) {
	case ptraceotlp.ExportResponse:
		s := r.PartialSuccess()
		return o.partialSuccess("traces", "spans", s.RejectedSpans(), s.ErrorMessage())
	case plogotlp.ExportResponse:
		s := r.PartialSuccess()
		return o.partialSuccess("logs", "log records", s.RejectedLogRecords(), s.ErrorMessage())
	case pmetricotlp.ExportResponse:
		s := r.PartialSuccess()
		return o.partialSuccess("metrics", "data points", s.RejectedDataPoints(), s.ErrorMessage())
	default:
		panic("unreachable")
	}
}

// responseContentType returns the content type to decode a response body
// with: the one the response declares when it is JSON or protobuf, otherwise
// JSON when the body starts a JSON object, otherwise fallback. declared is
// true in the first case.
func responseContentType(h http.Header, body []byte, fallback string) (contentType string, declared bool) {
	// A media type with a malformed parameter is still returned.
	mediaType, _, err := mime.ParseMediaType(h.Get("Content-Type"))
	if err == nil || errors.Is(err, mime.ErrInvalidMediaParameter) {
		switch mediaType {
		case pbContentType, "application/protobuf":
			return pbContentType, true
		case jsonContentType:
			return jsonContentType, true
		}
	}
	// No export response encoded as protobuf starts with this byte. The body
	// is not trimmed first: a protobuf partial success starts with a newline.
	if bytes.HasPrefix(body, []byte("{")) {
		return jsonContentType, false
	}
	return fallback, false
}

// errorMessage returns the message of an OTLP error body, which the spec
// defines as a google.rpc.Status. Servers that send another body, such as
// Langfuse, get their text returned as is. body is the start of the response
// body, cut at maxErrorBodySize.
func errorMessage(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	// Servers do not always answer in the encoding of the request, so the
	// body decides: a JSON Status is an object, and no protobuf Status starts
	// with this byte.
	var st spb.Status
	var err error
	if body[0] == '{' {
		err = protojson.Unmarshal(body, &st)
	} else {
		err = proto.Unmarshal(body, &st)
	}
	if err == nil && st.GetMessage() != "" {
		return cleanErrorText(st.GetMessage())
	}
	// The cut can fall inside a multi-byte character. Drop that one
	// character, so that only a body that is not text is left out.
	for i := len(body) - 1; i >= 0 && i >= len(body)-utf8.UTFMax; i-- {
		if utf8.RuneStart(body[i]) {
			if !utf8.FullRune(body[i:]) {
				body = body[:i]
			}
			break
		}
	}
	if !utf8.Valid(body) {
		return ""
	}
	return cleanErrorText(string(body))
}

// cleanErrorText makes text from a server safe for one line of a log: runs of
// whitespace become one space and other control characters are removed.
func cleanErrorText(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && !unicode.IsSpace(r) {
			return -1
		}
		return r
	}, s)
	return strings.Join(strings.Fields(s), " ")
}

// Close closes the HTTP client (no-op for HTTP transport).
func (o *httpOTLPOutput) Close(_ context.Context) error {
	o.shutSig.TriggerSoftStop()
	defer o.shutSig.TriggerHasStopped()

	if o.client != nil {
		o.client.CloseIdleConnections()
	}
	return nil
}
