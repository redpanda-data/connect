// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package xstream

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
)

const (
	// DefaultLOBEnabled controls whether LOB column values are captured.
	DefaultLOBEnabled = true
	// maxServerNameLen is the longest outbound server name Oracle accepts.
	maxServerNameLen = 30
)

// validServerName matches an unquoted Oracle identifier, which is what an
// outbound server name must be.
var validServerName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_$#]*$`)

// Config holds the configuration of the XStream reader.
type Config struct {
	// OutboundServerName is the XStream outbound server to attach to.
	OutboundServerName string
	// CreateOutboundServer creates the outbound server when it does not exist.
	CreateOutboundServer bool
	// ClientLibraryPath is the path of the Oracle client library (libclntsh).
	// When empty, the system library search path is used.
	ClientLibraryPath string
	// LOBEnabled controls whether LOB column values are captured.
	LOBEnabled bool
	// PDBName is the pluggable database to capture, when the connection is to
	// the CDB root.
	PDBName string
	// Target is where the Oracle client connects to.
	Target Target
}

// Validate reports whether the configuration is usable.
func (c *Config) Validate() error {
	if c.OutboundServerName == "" {
		return errors.New("outbound_server_name must not be empty")
	}
	if len(c.OutboundServerName) > maxServerNameLen {
		return fmt.Errorf("outbound_server_name %q must not exceed %d characters", c.OutboundServerName, maxServerNameLen)
	}
	if !validServerName.MatchString(c.OutboundServerName) {
		return fmt.Errorf("outbound_server_name %q must be a valid Oracle identifier (letters, digits, _ $ #, starting with a letter)", c.OutboundServerName)
	}
	return nil
}

// ServerName returns the outbound server name as Oracle stores it.
func (c *Config) ServerName() string {
	return strings.ToUpper(c.OutboundServerName)
}

// Target is the database the Oracle client connects to, and the credentials
// it uses.
type Target struct {
	Username string
	Password string
	// ConnectString is an Easy Connect string (//host:port/service).
	ConnectString string
}

// ParseTarget converts an oracle://user:password@host:port/service connection
// string into the form the Oracle client takes. The Oracle client does not
// understand the driver options in the query string, so they are ignored.
func ParseTarget(connStr string) (Target, error) {
	u, err := url.Parse(connStr)
	if err != nil {
		// Do not wrap err: it echoes the connection string, which holds the password.
		return Target{}, errors.New("parsing connection string")
	}
	if u.Scheme != "oracle" {
		return Target{}, fmt.Errorf("unsupported connection string scheme %q: connection_string must use the oracle:// format", u.Scheme)
	}
	if u.User == nil || u.User.Username() == "" {
		return Target{}, errors.New("connection string has no username")
	}
	host, port := u.Hostname(), u.Port()
	if host == "" {
		return Target{}, errors.New("connection string has no host")
	}
	if port == "" {
		port = "1521"
	}
	svc := strings.TrimPrefix(u.Path, "/")
	if svc == "" {
		return Target{}, errors.New("connection string has no service name")
	}
	password, _ := u.User.Password()
	return Target{
		Username:      u.User.Username(),
		Password:      password,
		ConnectString: "//" + net.JoinHostPort(host, port) + "/" + svc,
	}, nil
}
