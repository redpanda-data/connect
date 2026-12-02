//go:build !(darwin || freebsd || linux || netbsd)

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
	"runtime"
)

var errUnsupportedPlatform = errors.New("XStream is not supported on " + runtime.GOOS)

func init() {
	openSession = func(*Config) (session, error) {
		return nil, errUnsupportedPlatform
	}
}

// Available reports whether the Oracle client library can be loaded, and why
// not when it cannot.
func Available(string) error {
	return errUnsupportedPlatform
}
