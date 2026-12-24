// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"crypto/tls"
	"fmt"
	"slices"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
)

const fieldClientTLS = "tls"

func tlsField() *service.ConfigField {
	return service.NewTLSToggledField(fieldClientTLS).
		Description("Custom TLS settings for the connection to MongoDB. When `enabled` is `true`, these settings replace any TLS options in `url`, so the `url` must not set `tls`, `ssl` or any `tls*` option. Use `root_cas` or `root_cas_file` to trust a private certificate authority, such as the Amazon DocumentDB or RDS certificate bundle. `root_cas` takes the PEM contents, so it can be set from a secret. When neither is set, the system certificates are trusted. The server hostname is always verified against the certificate unless `skip_cert_verify` is `true`.").
		ShortDescription("Custom TLS settings for the connection to MongoDB.").
		Version("4.124.0").
		Advanced()
}

// tlsConfigFromParsed returns the TLS settings of the tls block, or nil when
// the block is disabled. The url is checked for TLS options, since the driver
// would otherwise apply both and the block would silently replace them.
func tlsConfigFromParsed(conf *service.ParsedConfig) (*tls.Config, error) {
	tlsConf, enabled, err := conf.FieldTLSToggled(fieldClientTLS)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, nil
	}
	url, err := conf.FieldString(fieldClientURL)
	if err != nil {
		return nil, err
	}
	if opts := uriTLSOptions(url); len(opts) > 0 {
		return nil, fmt.Errorf("the url sets TLS options (%s), which cannot be combined with %s.enabled: remove them from the url and configure TLS in the %s block", strings.Join(opts, ", "), fieldClientTLS, fieldClientTLS)
	}
	return tlsConf, nil
}

// uriTLSOptions returns the names of the TLS related options in a MongoDB
// connection string, as written. MongoDB option names are case-insensitive.
// Detection is textual so that mongodb+srv URLs are checked without the DNS
// lookups that parsing them performs.
func uriTLSOptions(uri string) []string {
	_, query, found := strings.Cut(uri, "?")
	if !found {
		return nil
	}
	var opts []string
	for _, pair := range strings.FieldsFunc(query, func(r rune) bool { return r == '&' || r == ';' }) {
		name, _, _ := strings.Cut(pair, "=")
		lower := strings.ToLower(name)
		if lower == "ssl" || strings.HasPrefix(lower, "tls") {
			if !slices.Contains(opts, name) {
				opts = append(opts, name)
			}
		}
	}
	return opts
}
