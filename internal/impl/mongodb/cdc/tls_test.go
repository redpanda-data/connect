// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/license"
)

// testCAPEM returns a PEM encoded self-signed CA certificate.
func testCAPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func parseTLSTestConfig(t *testing.T, url, tlsBlock string) (*service.ParsedConfig, error) {
	t.Helper()
	return spec().ParseYAML(`
url: `+url+`
database: foo
collections: [bar]
checkpoint_cache: baz
`+tlsBlock, nil)
}

func indentPEM(pemStr string) string {
	return "      " + strings.ReplaceAll(strings.TrimSpace(pemStr), "\n", "\n      ")
}

func TestTLSBlockDisabledByDefault(t *testing.T) {
	parsed, err := parseTLSTestConfig(t, "mongodb://localhost:27017/?tls=true&tlsInsecure=true", "")
	require.NoError(t, err)
	tlsConf, err := tlsConfigFromParsed(parsed)
	require.NoError(t, err)
	assert.Nil(t, tlsConf, "a disabled block must leave the url's TLS options in charge")
}

func TestTLSBlockRootCAs(t *testing.T) {
	caPEM := testCAPEM(t)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, []byte(caPEM), 0o600))

	for name, block := range map[string]string{
		"inline": "tls:\n  enabled: true\n  root_cas: |\n" + indentPEM(caPEM) + "\n",
		"file":   "tls:\n  enabled: true\n  root_cas_file: " + caFile + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			parsed, err := parseTLSTestConfig(t, "mongodb://localhost:27017", block)
			require.NoError(t, err)
			tlsConf, err := tlsConfigFromParsed(parsed)
			require.NoError(t, err)
			require.NotNil(t, tlsConf)
			require.NotNil(t, tlsConf.RootCAs, "the configured CA must replace the system pool")
			assert.False(t, tlsConf.InsecureSkipVerify)
			assert.Empty(t, tlsConf.ServerName, "the driver sets the server name for each host it dials")
		})
	}
}

func TestTLSBlockSystemCAs(t *testing.T) {
	parsed, err := parseTLSTestConfig(t, "mongodb+srv://cluster.example.com", "tls:\n  enabled: true\n")
	require.NoError(t, err)
	tlsConf, err := tlsConfigFromParsed(parsed)
	require.NoError(t, err)
	require.NotNil(t, tlsConf)
	assert.Nil(t, tlsConf.RootCAs, "no root_cas means the system certificates")
}

func TestTLSBlockMissingRootCAsFile(t *testing.T) {
	parsed, err := parseTLSTestConfig(t, "mongodb://localhost:27017",
		"tls:\n  enabled: true\n  root_cas_file: "+filepath.Join(t.TempDir(), "missing.pem")+"\n")
	require.NoError(t, err)
	_, err = tlsConfigFromParsed(parsed)
	require.Error(t, err)
}

func TestTLSBlockRejectsURLTLSOptions(t *testing.T) {
	for _, tc := range []struct {
		url  string
		want string
	}{
		{"mongodb://localhost:27017/?tls=true&tlsInsecure=true", "tls, tlsInsecure"},
		{"mongodb://localhost:27017/?ssl=true", "ssl"},
		{"mongodb+srv://cluster.example.com/?TLSCAFile=/ca.pem&retryWrites=false", "TLSCAFile"},
		{"mongodb://a:27017,b:27017/db?replicaSet=rs0;tlsAllowInvalidHostnames=true", "tlsAllowInvalidHostnames"},
	} {
		t.Run(tc.url, func(t *testing.T) {
			parsed, err := parseTLSTestConfig(t, tc.url, "tls:\n  enabled: true\n")
			require.NoError(t, err)
			_, err = tlsConfigFromParsed(parsed)
			require.ErrorContains(t, err, "("+tc.want+")")
		})
	}
}

func TestURITLSOptions(t *testing.T) {
	for url, want := range map[string][]string{
		"mongodb://localhost:27017":                                     nil,
		"mongodb://localhost:27017/db?replicaSet=rs0&retryWrites=false": nil,
		"mongodb://localhost:27017/?tls=true&tls=true":                  {"tls"},
		"mongodb://u:p@h/db?authSource=admin&tlsCertificateKeyFile=/k":  {"tlsCertificateKeyFile"},
	} {
		assert.Equal(t, want, uriTLSOptions(url), url)
	}
}

func TestTLSBlockAppliedToEveryClient(t *testing.T) {
	parsed, err := parseTLSTestConfig(t, "mongodb://localhost:27017",
		"tls:\n  enabled: true\n  root_cas: |\n"+indentPEM(testCAPEM(t))+"\n")
	require.NoError(t, err)
	tlsConf, err := tlsConfigFromParsed(parsed)
	require.NoError(t, err)

	m := &mongoCDC{tlsConf: tlsConf}
	opts := options.Client().ApplyURI("mongodb://localhost:27017")
	m.clientOptions(opts)
	assert.Same(t, tlsConf, opts.TLSConfig)

	m = &mongoCDC{}
	opts = options.Client().ApplyURI("mongodb://localhost:27017/?tls=true")
	urlTLS := opts.TLSConfig
	require.NotNil(t, urlTLS)
	m.clientOptions(opts)
	assert.Same(t, urlTLS, opts.TLSConfig, "a disabled block must not touch the url's TLS settings")
}

func TestNewMongoCDCRejectsURLTLSOptionsWithTLSBlock(t *testing.T) {
	res := service.MockResources(service.MockResourcesOptAddCache("baz"))
	license.InjectTestService(res)

	parsed, err := parseTLSTestConfig(t, "mongodb://localhost:27017/?tlsCAFile=/ca.pem", "tls:\n  enabled: true\n")
	require.NoError(t, err)
	_, err = newMongoCDC(parsed, res)
	require.ErrorContains(t, err, "tlsCAFile")

	parsed, err = parseTLSTestConfig(t, "mongodb://localhost:27017", "tls:\n  enabled: true\n")
	require.NoError(t, err)
	_, err = newMongoCDC(parsed, res)
	require.NoError(t, err)
}
