// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package xstream

import "errors"

// ociError is an error that the Oracle client reported.
type ociError struct {
	op   string
	code int
	msg  string
}

func (e *ociError) Error() string {
	if e.msg == "" {
		return e.op + ": OCI call failed"
	}
	return e.op + ": " + e.msg
}

// oraCode returns the ORA error number of err, or 0.
func oraCode(err error) int {
	if oe, ok := errors.AsType[*ociError](err); ok {
		return oe.code
	}
	return 0
}
