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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"

	"github.com/gorilla/mux"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/propagation"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/gateway"
	"github.com/redpanda-data/connect/v4/internal/license"
	"github.com/redpanda-data/connect/v4/internal/mcp/metrics"
	"github.com/redpanda-data/connect/v4/internal/mcp/repository"
	"github.com/redpanda-data/connect/v4/internal/mcp/starlark"
	"github.com/redpanda-data/connect/v4/internal/mcp/tools"
	"github.com/redpanda-data/connect/v4/internal/secrets"

	_ "github.com/redpanda-data/connect/v4/public/components/all"
)

type gMux struct {
	m *mux.Router
}

func (g *gMux) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	g.m.Path(pattern).HandlerFunc(handler) // TODO: PathPrefix?
}

// Server runs an mcp server against a target directory, with an optional base
// URL for an HTTP server.
type Server struct {
	base             *mcp.Server
	mux              *mux.Router
	observabilityMux *http.ServeMux
	rpJWT            *gateway.RPJWTMiddleware
	cors             gateway.CORSConfig
	resources        *service.Resources
}

// serverOptions holds optional NewServer configuration.
type serverOptions struct {
	injectTestLicense bool
}

// ServerOption customises optional NewServer behaviour.
type ServerOption func(*serverOptions)

// WithTestLicense injects an enterprise test license into the server's
// resources instead of loading one from the license configuration. It exists
// so tests can exercise enterprise-gated behaviour (such as authorization
// policies) without a real signed license.
func WithTestLicense() ServerOption {
	return func(o *serverOptions) { o.injectTestLicense = true }
}

// NewServer initializes the MCP server.
func NewServer(
	repositoryDir string,
	logger *slog.Logger,
	envVarLookupFunc func(context.Context, string) (string, bool),
	filterFunc func(label string) bool,
	tagFilterFunc func(tags []string) bool,
	licenseConfig license.Config,
	auth *Authorizer,
	opts ...ServerOption,
) (*Server, error) {
	var options serverOptions
	for _, opt := range opts {
		opt(&options)
	}

	// Create MCP server
	s := mcp.NewServer(&mcp.Implementation{
		Name:    "Redpanda Runtime",
		Version: "1.0.0",
	}, nil)

	mux := mux.NewRouter()
	observabilityMux := http.NewServeMux()

	env := service.GlobalEnvironment()

	resWrapper := tools.NewResourcesWrapper(logger, s, filterFunc, tagFilterFunc)
	resWrapper.SetEnvVarLookupFunc(secrets.ForConfig(envVarLookupFunc))
	resWrapper.SetHTTPMultiplexer(&gMux{m: mux})

	repoScanner := repository.NewScanner(os.DirFS(repositoryDir))

	repoScanner.OnTemplateFile(func(_ string, contents []byte) error {
		return env.RegisterTemplateYAML(string(contents))
	})

	repoScanner.OnResourceFile(func(resourceType, filename string, contents []byte) error {
		switch resourceType {
		case "starlark":
			result, err := starlark.Eval(context.Background(), env, logger, filename, contents, envVarLookupFunc)
			if err != nil {
				return err
			}
			for _, v := range result.Processors {
				cfg := map[string]any{
					"label": v.Label,
					v.Name:  v.SerializedConfig,
					"meta": map[string]any{
						"mcp": map[string]any{
							"enabled":     true,
							"description": v.Description,
						},
					},
				}
				b, err := json.Marshal(&cfg)
				if err != nil {
					return err
				}
				if err := resWrapper.AddProcessorYAML(b); err != nil {
					return err
				}
			}
		case "input":
			if err := resWrapper.AddInputYAML(contents); err != nil {
				return err
			}
		case "cache":
			if err := resWrapper.AddCacheYAML(contents); err != nil {
				return err
			}
		case "processor":
			if err := resWrapper.AddProcessorYAML(contents); err != nil {
				return err
			}
		case "output":
			if err := resWrapper.AddOutputYAML(contents); err != nil {
				return err
			}
		default:
			return fmt.Errorf("resource type '%v' is not supported yet", resourceType)
		}
		return nil
	})

	repoScanner.OnMetricsFile(func(_ string, contents []byte) error {
		// TODO: Detect starlark here?
		return resWrapper.SetMetricsYAML(contents)
	})

	repoScanner.OnTracerFile(func(_ string, contents []byte) error {
		// TODO: Detect starlark here?
		return resWrapper.SetTracerYAML(contents)
	})

	if err := repoScanner.Scan("."); err != nil {
		return nil, err
	}

	resources, err := resWrapper.Build()
	if err != nil {
		return nil, err
	}

	// The metrics exporter should have registered itself via SetHTTPMux during Build()
	// If it did, HandleFunc will have been called on our gMux wrapper
	logger.Info("Finished building resources, metrics should be registered if configured")

	// Register metrics endpoints on the observability mux (without authentication)
	// by proxying to the main mux routes
	observabilityMux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r)
	})
	observabilityMux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r)
	})

	if options.injectTestLicense {
		license.InjectTestService(resources)
	} else {
		license.RegisterService(resources, licenseConfig)
	}

	// Add metrics middleware to track all MCP method calls
	mcpMetrics := metrics.NewMetrics(resources.Metrics())
	s.AddReceivingMiddleware(mcpMetrics.ReceivingMiddleware)
	s.AddSendingMiddleware(mcpMetrics.SendingMiddleware)

	if auth != nil {
		if err := license.CheckRunningEnterprise(resources); err != nil {
			return nil, fmt.Errorf("unable to apply authorization policy: %w", err)
		}
		s.AddReceivingMiddleware(auth.Middleware)
	}

	s.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (result mcp.Result, err error) {
			// Propagate tracing using the traceparent header from the request
			if extra := req.GetExtra(); extra != nil && extra.Header != nil {
				w3cTraceContext := propagation.TraceContext{}
				ctx = w3cTraceContext.Extract(ctx, propagation.HeaderCarrier(extra.Header))
			}
			return next(ctx, method, req)
		}
	})

	rpJWT, err := gateway.NewRPJWTMiddleware(resources)
	if err != nil {
		return nil, err
	}

	cors := gateway.NewCORSConfigFromEnv()

	return &Server{
		base:             s,
		mux:              mux,
		observabilityMux: observabilityMux,
		rpJWT:            rpJWT,
		cors:             cors,
		resources:        resources,
	}, nil
}

// Resources returns the server's service resources for testing purposes.
func (m *Server) Resources() *service.Resources {
	return m.resources
}

// ServeStdio attempts to run the MCP server in stdio mode.
func (m *Server) ServeStdio() error {
	return m.base.Run(context.Background(), &mcp.StdioTransport{})
}

func (m *Server) addSSEEndpoints() {
	sseHandler := mcp.NewSSEHandler(func(_ *http.Request) *mcp.Server {
		return m.base
	}, nil)
	m.mux.PathPrefix("/sse").Handler(sseHandler)
	m.mux.PathPrefix("/message").Handler(sseHandler)
}

func (m *Server) addStreamableEndpoints() {
	streamableHandler := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return m.base
	}, nil)
	m.mux.PathPrefix("/mcp").Handler(streamableHandler)
}

// ServeHTTP attempts to run the MCP server over HTTP.
func (m *Server) ServeHTTP(ctx context.Context, l net.Listener) error {
	m.addSSEEndpoints()
	m.addStreamableEndpoints()

	srv := &http.Server{
		Handler: m.cors.WrapHandler(m.rpJWT.Wrap(m.mux)),
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	err := srv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// ServeObservability serves the observability endpoints (metrics, stats) on a separate listener.
// These endpoints are unauthenticated for easy access by monitoring systems.
func (m *Server) ServeObservability(ctx context.Context, l net.Listener) error {
	srv := &http.Server{
		Handler: m.observabilityMux,
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	err := srv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
