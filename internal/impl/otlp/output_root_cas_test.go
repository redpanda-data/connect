// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package otlp_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/otlp"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// testCA is a private certificate authority.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	// pem is the certificate of the authority, PEM encoded.
	pem string
}

func newTestCA(t *testing.T, name string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return testCA{cert: cert, key: key, pem: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}
}

// serverCert returns a certificate for 127.0.0.1 that the authority signed.
func (ca testCA) serverCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "collector"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// countingTraceServer counts the trace export requests it takes.
type countingTraceServer struct {
	ptraceotlp.UnimplementedGRPCServer
	requests atomic.Int64
}

func (s *countingTraceServer) Export(context.Context, ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	s.requests.Add(1)
	return ptraceotlp.NewExportResponse(), nil
}

// rootCAOutputs lists both OTLP outputs, each with a collector that has the
// given certificate. start returns the endpoint of the collector and the
// count of the requests it took.
var rootCAOutputs = []struct {
	name  string
	spec  func() *service.ConfigSpec
	ctor  func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, error)
	start func(t *testing.T, cert tls.Certificate) (endpoint string, requests func() int64)
}{
	{
		name: "otlp_http",
		spec: otlp.HTTPOutputSpec,
		ctor: otlp.HTTPOutputFromParsed,
		start: func(t *testing.T, cert tls.Certificate) (string, func() int64) {
			var requests atomic.Int64
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				requests.Add(1)
			}))
			srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
			// The server would otherwise log each handshake the client gives up.
			srv.Config.ErrorLog = log.New(io.Discard, "", 0)
			srv.StartTLS()
			t.Cleanup(srv.Close)
			return srv.URL, requests.Load
		},
	},
	{
		name: "otlp_grpc",
		spec: otlp.GRPCOutputSpec,
		ctor: otlp.GRPCOutputFromParsed,
		start: func(t *testing.T, cert tls.Certificate) (string, func() int64) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			traces := &countingTraceServer{}
			srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}})))
			ptraceotlp.RegisterGRPCServer(srv, traces)
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			return lis.Addr().String(), traces.requests.Load
		},
	},
}

// rootCAOutput builds an output from the endpoint and the lines of its tls
// block.
func rootCAOutput(t *testing.T, spec *service.ConfigSpec, ctor func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, error), endpoint, tlsLines string) (service.BatchOutput, error) {
	t.Helper()
	conf, err := spec.ParseYAML(fmt.Sprintf("endpoint: %q\ntimeout: 5s\ntls:%s", endpoint, indent(tlsLines)), nil)
	require.NoError(t, err)
	res := service.MockResources()
	license.InjectTestService(res)
	return ctor(conf, res)
}

// inlinePEM gives certificates as the value of root_cas.
func inlinePEM(certs ...string) string {
	return "root_cas: |" + strings.ReplaceAll("\n"+strings.Join(certs, ""), "\n", "\n  ")
}

// TestOutputRootCAs checks which collectors each output trusts: one with a
// certificate from a private authority only when root_cas or root_cas_file
// has that authority.
func TestOutputRootCAs(t *testing.T) {
	ca, otherCA := newTestCA(t, "collector authority"), newTestCA(t, "another authority")
	cert := ca.serverCert(t)

	dir := t.TempDir()
	caFile, otherCAFile := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "other.pem")
	require.NoError(t, os.WriteFile(caFile, []byte(ca.pem), 0o600))
	require.NoError(t, os.WriteFile(otherCAFile, []byte(otherCA.pem), 0o600))

	tests := []struct {
		name string
		tls  string
		// errContains is set when the collector must not be trusted.
		errContains string
	}{
		{name: "system authorities", tls: "enabled: true", errContains: "failed to verify certificate"},
		{name: "blank root_cas", tls: "enabled: true\nroot_cas: \" \\n\"", errContains: "failed to verify certificate"},
		{name: "root_cas", tls: "enabled: true\n" + inlinePEM(ca.pem)},
		{name: "root_cas with more than one authority", tls: "enabled: true\n" + inlinePEM(otherCA.pem, ca.pem)},
		{name: "root_cas_file", tls: "enabled: true\nroot_cas_file: " + caFile},
		{name: "root_cas of another authority", tls: "enabled: true\n" + inlinePEM(otherCA.pem), errContains: "failed to verify certificate"},
		{name: "root_cas_file of another authority", tls: "enabled: true\nroot_cas_file: " + otherCAFile, errContains: "failed to verify certificate"},
		{name: "skip_cert_verify with another authority", tls: "enabled: true\nskip_cert_verify: true\n" + inlinePEM(otherCA.pem)},
	}
	for _, out := range rootCAOutputs {
		for _, test := range tests {
			t.Run(out.name+"/"+test.name, func(t *testing.T) {
				endpoint, requests := out.start(t, cert)
				output, err := rootCAOutput(t, out.spec(), out.ctor, endpoint, test.tls)
				require.NoError(t, err)
				require.NoError(t, output.Connect(t.Context()))
				t.Cleanup(func() { _ = output.Close(context.Background()) })

				msg, err := otlp.NewMessageWithSignalType(createTestSpan(), otlp.SignalTypeTrace, otlp.EncodingJSON)
				require.NoError(t, err)
				err = output.WriteBatch(t.Context(), service.MessageBatch{msg})
				if test.errContains != "" {
					require.ErrorContains(t, err, test.errContains)
					assert.Zero(t, requests(), "a collector that is not trusted is sent nothing")
					return
				}
				require.NoError(t, err)
				assert.EqualValues(t, 1, requests())
			})
		}
	}
}

// TestOutputRootCAsInvalid checks that a root_cas or root_cas_file setting
// that cannot work is refused, and where.
func TestOutputRootCAsInvalid(t *testing.T) {
	ca := newTestCA(t, "collector authority")
	dir := t.TempDir()
	caFile, emptyFile := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "empty.pem")
	require.NoError(t, os.WriteFile(caFile, []byte(ca.pem), 0o600))
	require.NoError(t, os.WriteFile(emptyFile, []byte("not a certificate\n"), 0o600))

	tests := []struct {
		name string
		tls  string
		// One of the two is set: the error of the constructor, or of Connect.
		ctorErr, connectErr string
	}{
		{name: "both fields", tls: "enabled: true\nroot_cas_file: " + caFile + "\n" + inlinePEM(ca.pem), ctorErr: "only one of root_cas and root_cas_file"},
		{name: "root_cas without tls", tls: "enabled: false\n" + inlinePEM(ca.pem), ctorErr: "require TLS to be enabled"},
		{name: "root_cas_file without tls", tls: "enabled: false\nroot_cas_file: " + caFile, ctorErr: "require TLS to be enabled"},
		{name: "root_cas with no certificate", tls: "enabled: true\nroot_cas: not a certificate", ctorErr: "root_cas has no PEM encoded certificate"},
		{name: "root_cas with a damaged certificate", tls: "enabled: true\n" + inlinePEM(strings.Replace(ca.pem, "MII", "AAA", 1)), ctorErr: "root_cas has no PEM encoded certificate"},
		{name: "root_cas_file with no certificate", tls: "enabled: true\nroot_cas_file: " + emptyFile, connectErr: "root_cas_file has no PEM encoded certificate"},
		{name: "root_cas_file that does not exist", tls: "enabled: true\nroot_cas_file: " + caFile + ".missing", connectErr: "read root_cas_file"},
	}
	for _, out := range rootCAOutputs {
		for _, test := range tests {
			t.Run(out.name+"/"+test.name, func(t *testing.T) {
				output, err := rootCAOutput(t, out.spec(), out.ctor, "https://127.0.0.1:1", test.tls)
				if test.ctorErr != "" {
					require.ErrorContains(t, err, test.ctorErr)
					return
				}
				require.NoError(t, err)
				t.Cleanup(func() { _ = output.Close(context.Background()) })
				require.ErrorContains(t, output.Connect(t.Context()), test.connectErr)
			})
		}
	}
}
