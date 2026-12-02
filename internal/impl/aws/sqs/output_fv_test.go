// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqs

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/cenkalti/backoff/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

// TestFV_Finding_K311 sends one message with delay_seconds 30. SQS fails the
// entry with a fault that is not of the sender, thus the output sends it
// again. The second send must keep the delay.
func TestFV_Finding_K311(t *testing.T) {
	w, err := newSQSWriter(sqsoConfig{
		URL:             servicetest.NewInterpolatedString(t, "http://foo.example.com"),
		DelaySeconds:    servicetest.NewInterpolatedString(t, "30"),
		backoffCtor:     func() backoff.BackOff { return backoff.NewConstantBackOff(0) },
		MaxRecordsCount: 10,
	}, service.MockResources())
	require.NoError(t, err)

	var delays []int32
	calls := 0
	w.sqs = &mockSqs{fn: func(in *sqs.SendMessageBatchInput) (*sqs.SendMessageBatchOutput, error) {
		for _, e := range in.Entries {
			delays = append(delays, e.DelaySeconds)
		}
		calls++
		if calls == 1 {
			return &sqs.SendMessageBatchOutput{Failed: []types.BatchResultErrorEntry{
				{Code: aws.String("InternalError"), Id: aws.String("0"), Message: aws.String("try again")},
			}}, nil
		}
		return &sqs.SendMessageBatchOutput{}, nil
	}}

	require.NoError(t, w.WriteBatch(t.Context(), service.MessageBatch{service.NewMessage([]byte("hello"))}))
	assert.Equal(t, []int32{30, 30}, delays)
}
