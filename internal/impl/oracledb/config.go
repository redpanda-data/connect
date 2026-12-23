// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	go_ora "github.com/sijms/go-ora/v2"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/utils/redact"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	defaultOraclePort = 1521

	// go-ora magic strings
	walletKey         = "WALLET"
	walletPasswordKey = "WALLET PASSWORD"
	sslKey            = "SSL"
	prefetchRowsKey   = "PREFETCH_ROWS"
	socketTimeoutKey  = "TIMEOUT"
)

// socketTimeoutKeys are the names go-ora accepts for its socket timeout, which
// bounds each network read and write.
var socketTimeoutKeys = []string{socketTimeoutKey, "READ TIMEOUT", "SOCKET TIMEOUT"}

// buildConnectionString parses connStr (oracle://user:password@host:port/service) supporting
// overriding of of connectio parameters.
func buildConnectionString(connStr string, overrides map[string]string, log *service.Logger) (string, error) {
	u, err := redact.ParseURL(connStr)
	if err != nil {
		return "", fmt.Errorf("parsing url: %w", err)
	}
	if u.Scheme != "oracle" {
		return "", fmt.Errorf("unsupported connection string scheme %q: connection_string must use the oracle:// format", u.Scheme)
	}

	var (
		server         = u.Hostname()
		port           = defaultOraclePort
		svc            = strings.TrimPrefix(u.Path, "/")
		user, password string
		opts           = make(map[string]string)
	)

	if raw := u.Port(); raw != "" {
		if port, err = strconv.Atoi(raw); err != nil {
			return "", fmt.Errorf("parsing port %q: %w", raw, err)
		}
	}

	if u.User != nil {
		user = u.User.Username()
		password, _ = u.User.Password()
	}

	for key, vals := range u.Query() {
		if len(vals) > 0 {
			opts[key] = vals[0]
		}
	}

	// if key exists, overrides win
	maps.Copy(opts, overrides)

	if val, ok := opts[walletKey]; ok {
		log.Infof("Using wallet path '%s'", val)
	}

	return go_ora.BuildUrl(server, port, svc, user, password, opts), nil
}

// parseWalletConfig constructs a query-param overrides map for Oracle Wallet
// authentication. When wallet_path is configured, SSL is enabled automatically.
// wallet_password is only needed for ewallet.p12 wallets; cwallet.sso auto-login
// wallets do not require a password. Returns nil when wallet_path is not set.
func parseWalletConfig(conf *service.ParsedConfig, overrides map[string]string) error {
	if !conf.Contains(ociFieldWalletPath) {
		return nil
	}

	walletPath, err := conf.FieldString(ociFieldWalletPath)
	if err != nil {
		return err
	}

	overrides[walletKey] = walletPath
	overrides[sslKey] = "true"

	if conf.Contains(ociFieldWalletPassword) {
		if walletPassword, err := conf.FieldString(ociFieldWalletPassword); err != nil {
			return err
		} else if walletPassword != "" {
			overrides[walletPasswordKey] = walletPassword
		}
	}

	return nil
}

// parsePrefetchRowsConfig constructs a query-param override for go-ora's
// PREFETCH_ROWS setting, which controls how many rows the driver fetches per
// network round-trip. A PREFETCH_ROWS query parameter already present in
// connection_string takes precedence, so no override is added. It returns the
// effective prefetch rows, or 0 when connection_string sets a value that is not
// a positive integer (left for go-ora to handle).
func parsePrefetchRowsConfig(conf *service.ParsedConfig, overrides map[string]string, log *service.Logger) (int, error) {
	prefetchRows, err := conf.FieldInt(ociFieldPrefetchRows)
	if err != nil {
		return 0, err
	}
	if prefetchRows <= 0 {
		return 0, fmt.Errorf("%s must be greater than 0, got %d", ociFieldPrefetchRows, prefetchRows)
	}

	connStr, err := conf.FieldString(ociFieldConnectionString)
	if err != nil {
		return 0, err
	}
	u, err := redact.ParseURL(connStr)
	if err != nil {
		return 0, fmt.Errorf("parsing %s: %w", ociFieldConnectionString, err)
	}
	for key, vals := range u.Query() {
		// go-ora matches option names case-insensitively.
		if strings.EqualFold(key, prefetchRowsKey) {
			log.Debugf("Using %s value of %s from %s; %s configuration is ignored", prefetchRowsKey, vals[0], ociFieldConnectionString, ociFieldPrefetchRows)
			if n, convErr := strconv.Atoi(vals[0]); convErr == nil && n > 0 {
				return n, nil
			}
			return 0, nil
		}
	}

	log.Debugf("Using %s value of %d from configuration", prefetchRowsKey, prefetchRows)

	overrides[prefetchRowsKey] = strconv.Itoa(prefetchRows)
	return prefetchRows, nil
}

// parseSocketTimeoutConfig adds a go-ora TIMEOUT override bounding each socket read
// and write, unless connection_string already sets a socket timeout.
func parseSocketTimeoutConfig(conf *service.ParsedConfig, overrides map[string]string, log *service.Logger) error {
	socketTimeout, err := conf.FieldInt(ociFieldSocketTimeout)
	if err != nil {
		return err
	}
	if socketTimeout < 0 {
		return fmt.Errorf("%s must be greater than or equal to 0, got %d", ociFieldSocketTimeout, socketTimeout)
	}

	connStr, err := conf.FieldString(ociFieldConnectionString)
	if err != nil {
		return err
	}
	u, err := redact.ParseURL(connStr)
	if err != nil {
		return fmt.Errorf("parsing %s: %w", ociFieldConnectionString, err)
	}
	for key, vals := range u.Query() {
		for _, name := range socketTimeoutKeys {
			// go-ora matches option names case-insensitively.
			if strings.EqualFold(key, name) {
				log.Debugf("Using %s value of %s from %s; %s configuration is ignored", key, vals[0], ociFieldConnectionString, ociFieldSocketTimeout)
				return nil
			}
		}
	}

	log.Debugf("Using %s value of %d from configuration", socketTimeoutKey, socketTimeout)

	overrides[socketTimeoutKey] = strconv.Itoa(socketTimeout)
	return nil
}

// extendSocketTimeout returns connStr with its socket timeout doubled the given
// number of times. It changes nothing if connStr sets no timeout, or sets 0,
// which disables it.
func extendSocketTimeout(connStr string, doublings int) (string, error) {
	if doublings == 0 {
		return connStr, nil
	}
	u, err := redact.ParseURL(connStr)
	if err != nil {
		return "", fmt.Errorf("parsing url: %w", err)
	}
	opts := u.Query()
	for key, vals := range opts {
		if !slices.ContainsFunc(socketTimeoutKeys, func(name string) bool { return strings.EqualFold(key, name) }) {
			continue
		}
		for i, val := range vals {
			seconds, err := strconv.Atoi(val)
			if err != nil {
				return "", fmt.Errorf("parsing %s: %w", key, err)
			}
			vals[i] = strconv.Itoa(seconds << doublings)
		}
	}
	u.RawQuery = opts.Encode()
	return u.String(), nil
}

// SnapshotMode controls whether and how an initial table snapshot is taken before streaming begins.
type SnapshotMode string

const (
	// SnapshotModeNone skips snapshotting and starts streaming from the current SCN.
	SnapshotModeNone SnapshotMode = "none"
	// SnapshotModeSnapshotOnly performs a full snapshot, persists the SCN checkpoint, then stops without streaming.
	SnapshotModeSnapshotOnly SnapshotMode = "snapshot_only"
	// SnapshotModeSnapshotAndStream performs a full snapshot then transitions to streaming.
	SnapshotModeSnapshotAndStream SnapshotMode = "snapshot_and_stream"
)

// IsSnapshotOnly returns true if the snapshot_mode config is snapshot_only, otherwise false.
func (s SnapshotMode) IsSnapshotOnly() bool {
	return s == SnapshotModeSnapshotOnly
}

// IsSnapshotNone returns true if the snapshot_mode config is none, otherwise false.
func (s SnapshotMode) IsSnapshotNone() bool {
	return s == SnapshotModeNone
}

func parseUnboundedNumberMode(conf *service.ParsedConfig) (replication.UnboundedNumberMode, error) {
	raw, err := conf.FieldString(ociFieldUnboundedNumberHandling)
	if err != nil {
		return replication.UnboundedNumberPrecise, err
	}
	switch mode := replication.UnboundedNumberMode(raw); mode {
	case replication.UnboundedNumberPrecise, replication.UnboundedNumberFloat64:
		return mode, nil
	default:
		return replication.UnboundedNumberPrecise, fmt.Errorf("invalid %s %q", ociFieldUnboundedNumberHandling, raw)
	}
}

func parseSnapshotMode(conf *service.ParsedConfig) (SnapshotMode, error) {
	if conf.Contains(ociFieldSnapshotMode) {
		if raw, err := conf.FieldString(ociFieldSnapshotMode); err != nil {
			return SnapshotModeNone, err
		} else {
			return SnapshotMode(raw), nil
		}
	}
	// snapshot_mode not set — apply backward compat
	if streamSnapshot, err := conf.FieldBool(ociFieldStreamSnapshot); err != nil {
		return SnapshotModeNone, err
	} else if streamSnapshot {
		return SnapshotModeSnapshotAndStream, nil
	}
	return SnapshotModeNone, nil
}
