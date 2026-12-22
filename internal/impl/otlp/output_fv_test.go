// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package otlp

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/license"
)

// fvOutput builds an OTLP output from yaml with a test license.
func fvOutput(t *testing.T, spec *service.ConfigSpec, ctor func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, error), yaml string) (service.BatchOutput, error) {
	pConf, err := spec.ParseYAML(yaml, nil)
	require.NoError(t, err)
	res := service.MockResources()
	license.InjectTestService(res)
	return ctor(pConf, res)
}

// TestFV_Finding_K62: TLS with server certificate checks and no client
// certificate is refused, so a user must set skip_cert_verify to get TLS.
func TestFV_Finding_K62(t *testing.T) {
	_, err := fvOutput(t, GRPCOutputSpec(), GRPCOutputFromParsed, `
endpoint: collector:4317
tls:
  enabled: true
`)
	assert.NoError(t, err, "TLS that checks the server certificate needs no client certificate")
}

// fvK62Outputs lists both OTLP outputs with an endpoint that fits each.
var fvK62Outputs = []struct {
	name     string
	spec     func() *service.ConfigSpec
	ctor     func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, error)
	endpoint string
}{
	{name: "otlp_grpc", spec: GRPCOutputSpec, ctor: GRPCOutputFromParsed, endpoint: "collector:4317"},
	{name: "otlp_http", spec: HTTPOutputSpec, ctor: HTTPOutputFromParsed, endpoint: "https://collector:4318"},
}

// fvK62KeyPair writes a self-signed client certificate and its key to a
// temporary directory and returns the two paths.
func fvK62KeyPair(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	dir := t.TempDir()
	certFile = filepath.Join(dir, "client.crt")
	keyFile = filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certFile, keyFile
}

// TestFV_Finding_K62_OneFileRefused checks that cert_file without key_file,
// and key_file without cert_file, is still refused when the server
// certificate is checked.
func TestFV_Finding_K62_OneFileRefused(t *testing.T) {
	certFile, keyFile := fvK62KeyPair(t)
	for _, out := range fvK62Outputs {
		for name, field := range map[string]string{
			"cert_file only": "cert_file: " + certFile,
			"key_file only":  "key_file: " + keyFile,
		} {
			t.Run(out.name+"/"+name, func(t *testing.T) {
				_, err := fvOutput(t, out.spec(), out.ctor, fmt.Sprintf(`
endpoint: %s
tls:
  enabled: true
  %s
`, out.endpoint, field))
				require.ErrorContains(t, err, "cert_file and key_file must be provided together")
			})
		}
	}
}

// TestFV_Finding_K62_HTTPNoClientCert checks that the otlp_http output takes
// TLS with server certificate checks and no client certificate.
func TestFV_Finding_K62_HTTPNoClientCert(t *testing.T) {
	out, err := fvOutput(t, HTTPOutputSpec(), HTTPOutputFromParsed, `
endpoint: https://collector:4318
tls:
  enabled: true
`)
	require.NoError(t, err)
	t.Cleanup(func() { _ = out.Close(t.Context()) })
	require.NoError(t, out.Connect(t.Context()))

	tlsConf := out.(*httpOTLPOutput).client.Transport.(*http.Transport).TLSClientConfig
	require.NotNil(t, tlsConf)
	assert.False(t, tlsConf.InsecureSkipVerify)
	assert.Empty(t, tlsConf.Certificates)
}

// TestFV_Finding_K62_BothFilesLoadClientCert checks that cert_file and
// key_file together are still taken when the server certificate is checked,
// and that the client certificate is loaded from them.
func TestFV_Finding_K62_BothFilesLoadClientCert(t *testing.T) {
	certFile, keyFile := fvK62KeyPair(t)
	for _, test := range fvK62Outputs {
		t.Run(test.name, func(t *testing.T) {
			out, err := fvOutput(t, test.spec(), test.ctor, fmt.Sprintf(`
endpoint: %s
tls:
  enabled: true
  cert_file: %s
  key_file: %s
`, test.endpoint, certFile, keyFile))
			require.NoError(t, err)
			t.Cleanup(func() { _ = out.Close(t.Context()) })
			require.NoError(t, out.Connect(t.Context()))

			if ho, ok := out.(*httpOTLPOutput); ok {
				tlsConf := ho.client.Transport.(*http.Transport).TLSClientConfig
				require.NotNil(t, tlsConf)
				assert.False(t, tlsConf.InsecureSkipVerify)
				assert.Len(t, tlsConf.Certificates, 1)
			}

			// Files that do not exist fail at connect, so the files are read.
			missing, err := fvOutput(t, test.spec(), test.ctor, fmt.Sprintf(`
endpoint: %s
tls:
  enabled: true
  cert_file: %s
  key_file: %s
`, test.endpoint, certFile+".missing", keyFile+".missing"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = missing.Close(t.Context()) })
			require.ErrorContains(t, missing.Connect(t.Context()), "load TLS certificate")
		})
	}
}

// TestTLSClientRootCAs checks that root_cas replaces the system certificate
// authorities, and that without it the system ones are used.
func TestTLSClientRootCAs(t *testing.T) {
	certFile, _ := fvK62KeyPair(t)
	certPEM, err := os.ReadFile(certFile)
	require.NoError(t, err)
	want := x509.NewCertPool()
	require.True(t, want.AppendCertsFromPEM(certPEM))

	for name, conf := range map[string]tlsClientConfig{
		"root_cas":      {Enabled: true, RootCAs: string(certPEM)},
		"root_cas_file": {Enabled: true, RootCAsFile: certFile},
	} {
		t.Run(name, func(t *testing.T) {
			tlsConf, err := conf.build()
			require.NoError(t, err)
			require.NotNil(t, tlsConf.RootCAs)
			assert.True(t, want.Equal(tlsConf.RootCAs), "only the given certificates are trusted")
		})
	}

	tlsConf, err := tlsClientConfig{Enabled: true}.build()
	require.NoError(t, err)
	assert.Nil(t, tlsConf.RootCAs, "nil selects the system certificates")
	assert.EqualValues(t, tls.VersionTLS12, tlsConf.MinVersion)
}

// fvOAuth2 is an enabled oauth2 block of an output config.
const fvOAuth2 = `
oauth2:
  enabled: true
  client_key: k
  client_secret: s
  token_url: https://auth.example.com/token
`

// TestFV_Finding_K63: otlp_http checks "oauth2 requires TLS" before it reads
// the tls block, so oauth2 is refused even with TLS on.
func TestFV_Finding_K63(t *testing.T) {
	_, err := fvOutput(t, HTTPOutputSpec(), HTTPOutputFromParsed, `
endpoint: https://collector:4318
tls:
  enabled: true
`+fvOAuth2)
	assert.NoError(t, err, "oauth2 with TLS on is a valid config")
}
