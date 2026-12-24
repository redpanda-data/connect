// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/mongodb"
)

type tlsTestPKI struct {
	caPEM      string // trusted CA that signed the server certificate
	otherCAPEM string // unrelated CA
	serverPEM  string // path to the server certificate and key, for mongod
	caFile     string // path to caPEM, for mongod
}

func newTLSTestCA(t *testing.T, name string) (*x509.Certificate, *ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert, key, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// newTLSTestPKI issues a server certificate for the name localhost only, so
// that dialling 127.0.0.1 exercises hostname verification.
func newTLSTestPKI(t *testing.T) tlsTestPKI {
	t.Helper()
	ca, caKey, caPEM := newTLSTestCA(t, "connect test ca")
	_, _, otherCAPEM := newTLSTestCA(t, "connect other ca")

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	serverPEM := filepath.Join(t.TempDir(), "server.pem")
	require.NoError(t, os.WriteFile(serverPEM, append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...,
	), 0o644))
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, []byte(caPEM), 0o644))
	return tlsTestPKI{caPEM: caPEM, otherCAPEM: otherCAPEM, serverPEM: serverPEM, caFile: caFile}
}

// startTLSMongo starts a single member replica set that only accepts TLS
// connections and returns its host port.
func startTLSMongo(t *testing.T, pki tlsTestPKI) string {
	t.Helper()
	ctr, err := testcontainers.Run(t.Context(), "mongo:7",
		testcontainers.WithExposedPorts("27017/tcp"),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath:      pki.serverPEM,
			ContainerFilePath: "/certs/server.pem",
			FileMode:          0o644,
		}, testcontainers.ContainerFile{
			HostFilePath:      pki.caFile,
			ContainerFilePath: "/certs/ca.pem",
			FileMode:          0o644,
		}),
		testcontainers.WithCmd(
			"mongod", "--replSet", "rs0", "--bind_ip_all",
			"--tlsMode", "requireTLS",
			"--tlsCertificateKeyFile", "/certs/server.pem",
			"--tlsCAFile", "/certs/ca.pem",
			"--tlsAllowConnectionsWithoutCertificates",
		),
		testcontainers.WithWaitStrategy(wait.ForLog("Waiting for connections").WithStartupTimeout(2*time.Minute)),
	)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	port, err := ctr.MappedPort(t.Context(), "27017/tcp")
	require.NoError(t, err)

	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM([]byte(pki.caPEM)))
	client, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://localhost:" + port.Port() + "/?directConnection=true").
		SetTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	admin := client.Database("admin")
	require.NoError(t, admin.RunCommand(t.Context(), bson.D{{Key: "replSetInitiate", Value: bson.M{
		"_id":     "rs0",
		"members": bson.A{bson.M{"_id": 0, "host": "localhost:27017"}},
	}}}).Err())
	require.Eventually(t, func() bool {
		var hello struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}
		return admin.RunCommand(t.Context(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello) == nil && hello.IsWritablePrimary
	}, time.Minute, 500*time.Millisecond)
	return port.Port()
}

// pingThroughInput connects the way the input does - the shared client config
// plus the input's client options - and pings the server.
func pingThroughInput(t *testing.T, url, tlsBlock string) error {
	t.Helper()
	parsed, err := parseTLSTestConfig(t, "'"+url+"'", tlsBlock)
	require.NoError(t, err)
	tlsConf, err := tlsConfigFromParsed(parsed)
	require.NoError(t, err)
	cc, err := mongodb.ClientConfigFromParsed(parsed, service.MockResources().Logger())
	require.NoError(t, err)
	m := &mongoCDC{tlsConf: tlsConf}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, _, err := cc.Connect(ctx, m.clientOptions, func(o *options.ClientOptions) {
		o.SetServerSelectionTimeout(5 * time.Second)
	})
	require.NoError(t, err)
	defer func() { _ = client.Disconnect(context.Background()) }()
	return client.Ping(ctx, nil)
}

func rootCAsBlock(caPEM string) string {
	return "tls:\n  enabled: true\n  root_cas: |\n" + indentPEM(caPEM) + "\n"
}

func TestIntegrationMongoCDCTLS(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	pki := newTLSTestPKI(t)
	port := startTLSMongo(t, pki)
	url := "mongodb://localhost:" + port + "/?directConnection=true"

	t.Run("TrustedCAInline", func(t *testing.T) {
		require.NoError(t, pingThroughInput(t, url, rootCAsBlock(pki.caPEM)))
	})

	t.Run("TrustedCAFile", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(caFile, []byte(pki.caPEM), 0o600))
		require.NoError(t, pingThroughInput(t, url, "tls:\n  enabled: true\n  root_cas_file: "+caFile+"\n"))
	})

	t.Run("UntrustedCA", func(t *testing.T) {
		err := pingThroughInput(t, url, rootCAsBlock(pki.otherCAPEM))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "certificate signed by unknown authority")
	})

	t.Run("SystemCAs", func(t *testing.T) {
		err := pingThroughInput(t, url, "tls:\n  enabled: true\n")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "certificate signed by unknown authority", "a private CA is not in the system pool")
	})

	t.Run("HostnameMismatch", func(t *testing.T) {
		ipURL := "mongodb://" + net.JoinHostPort("127.0.0.1", port) + "/?directConnection=true"
		err := pingThroughInput(t, ipURL, rootCAsBlock(pki.caPEM))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "x509: cannot validate certificate for 127.0.0.1", "the server name must be verified")
	})

	t.Run("SkipCertVerify", func(t *testing.T) {
		require.NoError(t, pingThroughInput(t, url, "tls:\n  enabled: true\n  skip_cert_verify: true\n"))
	})

	t.Run("WithoutTLS", func(t *testing.T) {
		require.Error(t, pingThroughInput(t, url, ""), "the server only accepts TLS")
	})

	t.Run("StreamChanges", func(t *testing.T) {
		dbName := testDatabaseName(t)
		builder := service.NewStreamBuilder()
		require.NoError(t, builder.AddInputYAML(`
mongodb_cdc:
  url: '`+url+`'
  database: '`+dbName+`'
  checkpoint_cache: filecache
  collections: [foo]
  `+strings.ReplaceAll(strings.TrimSpace(rootCAsBlock(pki.caPEM)), "\n", "\n  ")+`
`))
		require.NoError(t, builder.AddCacheYAML(`
label: filecache
file:
  directory: '`+t.TempDir()+`'`))
		output := &outputHelper{}
		require.NoError(t, builder.AddBatchConsumerFunc(output.AddBatch))
		stream := &streamHelper{builder: builder}

		pool := x509.NewCertPool()
		require.True(t, pool.AppendCertsFromPEM([]byte(pki.caPEM)))
		client, err := mongo.Connect(options.Client().ApplyURI(url).
			SetTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
		db := &databaseHelper{client.Database(dbName)}
		db.CreateCollection(t, "foo")

		wait := stream.RunAsync(t)
		time.Sleep(2 * time.Second)
		db.InsertOne(t, "foo", bson.M{"_id": "1", "data": "hello tls"})
		require.Eventually(t, func() bool {
			return strings.Contains(output.MessagesJSON(t), "hello tls")
		}, 30*time.Second, 250*time.Millisecond)
		stream.StopWithin(t, 10*time.Second)
		wait()
		require.JSONEq(t, `[{"_id": "1", "data": "hello tls"}]`, output.MessagesJSON(t))
	})
}
