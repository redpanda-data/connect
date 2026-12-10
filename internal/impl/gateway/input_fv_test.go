// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package gateway

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFV_FindingS21 checks the error test of the Serve goroutine: a Serve
// error is a failure, the error of a closed server is not.
func TestFV_FindingS21(t *testing.T) {
	assert.False(t, serveFailed(http.ErrServerClosed))
	assert.True(t, serveFailed(errors.New("accept: too many open files")))
}
