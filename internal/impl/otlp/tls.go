// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package otlp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	tlsFieldEnabled        = "enabled"
	tlsFieldSkipCertVerify = "skip_cert_verify"
	tlsFieldCertFile       = "cert_file"
	tlsFieldKeyFile        = "key_file"
	tlsFieldRootCAs        = "root_cas"
	tlsFieldRootCAsFile    = "root_cas_file"
)

// tlsClientConfigFields returns TLS configuration fields for client connections (outputs).
func tlsClientConfigFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewBoolField(tlsFieldEnabled).
			Description("Enable TLS connections.").
			Default(false),
		service.NewBoolField(tlsFieldSkipCertVerify).
			Description("Skip certificate verification (insecure).").
			Default(false),
		service.NewStringField(tlsFieldCertFile).
			Description("Path to the TLS certificate file for client authentication.").
			Default(""),
		service.NewStringField(tlsFieldKeyFile).
			Description("Path to the TLS key file for client authentication.").
			Default(""),
		service.NewStringField(tlsFieldRootCAs).
			Description("One or more PEM encoded certificates of the certificate authorities to trust, for a collector whose certificate is not signed by a public authority. When set, only these are trusted and the system certificates are not. Use either this field or `root_cas_file`.").
			Example("-----BEGIN CERTIFICATE-----\n<base64 data>\n-----END CERTIFICATE-----").
			Default("").
			Secret().
			Version("4.123.0"),
		service.NewStringField(tlsFieldRootCAsFile).
			Description("Path to a file of PEM encoded certificates, used as `root_cas` is.").
			Example("./root_cas.pem").
			Default("").
			Version("4.123.0"),
	}
}

// tlsServerConfigFields returns TLS configuration fields for server connections (inputs).
func tlsServerConfigFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewBoolField(tlsFieldEnabled).
			Description("Enable TLS connections.").
			Default(false),
		service.NewStringField(tlsFieldCertFile).
			Description("Path to the TLS certificate file.").
			Default(""),
		service.NewStringField(tlsFieldKeyFile).
			Description("Path to the TLS key file.").
			Default(""),
	}
}

type tlsClientConfig struct {
	Enabled        bool
	SkipCertVerify bool
	CertFile       string
	KeyFile        string
	RootCAs        string
	RootCAsFile    string
}

// rootCAs returns the certificate authorities to trust, or nil for the
// system ones.
func (c tlsClientConfig) rootCAs() (*x509.CertPool, error) {
	field, pem := tlsFieldRootCAs, []byte(c.RootCAs)
	if c.RootCAsFile != "" {
		field = tlsFieldRootCAsFile
		var err error
		if pem, err = os.ReadFile(c.RootCAsFile); err != nil {
			return nil, fmt.Errorf("read %s: %w", field, err)
		}
	} else if c.RootCAs == "" {
		return nil, nil
	}
	pool := x509.NewCertPool()
	// A pool with no certificate would fail every connection.
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s has no PEM encoded certificate", field)
	}
	return pool, nil
}

// build returns the TLS settings of a connection. It reads the files the
// config names.
func (c tlsClientConfig) build() (*tls.Config, error) {
	tlsConf := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: c.SkipCertVerify,
	}
	var err error
	if tlsConf.RootCAs, err = c.rootCAs(); err != nil {
		return nil, err
	}
	if c.CertFile != "" && c.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load TLS certificate: %w", err)
		}
		tlsConf.Certificates = []tls.Certificate{cert}
	}
	return tlsConf, nil
}

type tlsServerConfig struct {
	Enabled  bool
	CertFile string
	KeyFile  string
}

func parseTLSClientConfig(pConf *service.ParsedConfig) (tlsConf tlsClientConfig, err error) {
	if tlsConf.Enabled, err = pConf.FieldBool(tlsFieldEnabled); err != nil {
		return
	}
	if tlsConf.SkipCertVerify, err = pConf.FieldBool(tlsFieldSkipCertVerify); err != nil {
		return
	}
	if tlsConf.CertFile, err = pConf.FieldString(tlsFieldCertFile); err != nil {
		return
	}
	if tlsConf.KeyFile, err = pConf.FieldString(tlsFieldKeyFile); err != nil {
		return
	}
	if tlsConf.Enabled && !tlsConf.SkipCertVerify && (tlsConf.CertFile == "") != (tlsConf.KeyFile == "") {
		err = errors.New("cert_file and key_file must be provided together when TLS is enabled and skip_cert_verify is false")
		return
	}
	if tlsConf.RootCAs, err = pConf.FieldString(tlsFieldRootCAs); err != nil {
		return
	}
	// A blank value is no value, so that a setting cleared to a space or a
	// line break selects the system certificates.
	if strings.TrimSpace(tlsConf.RootCAs) == "" {
		tlsConf.RootCAs = ""
	}
	if tlsConf.RootCAsFile, err = pConf.FieldString(tlsFieldRootCAsFile); err != nil {
		return
	}
	if tlsConf.RootCAs != "" && tlsConf.RootCAsFile != "" {
		err = errors.New("only one of root_cas and root_cas_file can be set")
		return
	}
	if !tlsConf.Enabled && (tlsConf.RootCAs != "" || tlsConf.RootCAsFile != "") {
		err = errors.New("root_cas and root_cas_file require TLS to be enabled")
		return
	}
	// The inline certificates are checked here, so that a bad value fails at
	// startup. A file is read when the output connects, as cert_file is.
	if tlsConf.RootCAs != "" {
		if _, err = tlsConf.rootCAs(); err != nil {
			return
		}
	}

	return tlsConf, nil
}

func parseTLSServerConfig(pConf *service.ParsedConfig) (tlsConf tlsServerConfig, err error) {
	if tlsConf.Enabled, err = pConf.FieldBool(tlsFieldEnabled); err != nil {
		return
	}
	if tlsConf.CertFile, err = pConf.FieldString(tlsFieldCertFile); err != nil {
		return
	}
	if tlsConf.KeyFile, err = pConf.FieldString(tlsFieldKeyFile); err != nil {
		return
	}
	if tlsConf.Enabled && (tlsConf.CertFile == "" || tlsConf.KeyFile == "") {
		err = errors.New("both cert_file and key_file must be provided when TLS is enabled")
		return
	}

	return tlsConf, nil
}
