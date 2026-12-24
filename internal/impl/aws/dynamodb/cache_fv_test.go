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

package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/cenkalti/backoff/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// fvK3BatchClient is a DynamoDB client that keeps the item count of each
// BatchWriteItem call and fails a call with more than 25 items, as
// DynamoDB does.
type fvK3BatchClient struct {
	dynamoDBAPIV2
	counts []int
}

func (f *fvK3BatchClient) BatchWriteItem(_ context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	n := 0
	for _, reqs := range in.RequestItems {
		n += len(reqs)
	}
	f.counts = append(f.counts, n)
	if n > 25 {
		return nil, fmt.Errorf("ValidationException: too many items requested for the BatchWriteItem call: %d", n)
	}
	return &dynamodb.BatchWriteItemOutput{}, nil
}

// TestFV_Finding_K320 sets 30 items with SetMulti, as the cache output does
// for a batch of 30 messages. A BatchWriteItem call takes at most 25 items.
func TestFV_Finding_K320(t *testing.T) {
	client := &fvK3BatchClient{}
	boff := backoff.NewExponentialBackOff()
	boff.MaxElapsedTime = 1
	c := newDynamodbCache(client, "t", "k", "v", false, nil, nil, boff)
	var items []service.CacheItem
	for i := range 30 {
		items = append(items, service.CacheItem{Key: fmt.Sprintf("k%d", i), Value: []byte("v")})
	}
	require.NoError(t, c.SetMulti(t.Context(), items...))
	total := 0
	for _, n := range client.counts {
		assert.LessOrEqual(t, n, 25)
		total += n
	}
	assert.Equal(t, 30, total)
}

// fvK320ScriptClient is a DynamoDB client that keeps the item count of each
// BatchWriteItem call. The call with number failCall (from 1) returns an
// error. A call with a number in unprocessed returns that many of its last
// items as unprocessed. Items of all other calls count as written.
type fvK320ScriptClient struct {
	dynamoDBAPIV2
	failCall    int
	unprocessed map[int]int
	counts      []int
	written     int
}

func (f *fvK320ScriptClient) BatchWriteItem(_ context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	reqs := in.RequestItems["t"]
	f.counts = append(f.counts, len(reqs))
	call := len(f.counts)
	if call == f.failCall {
		return nil, errors.New("ProvisionedThroughputExceededException")
	}
	out := &dynamodb.BatchWriteItemOutput{}
	if n := f.unprocessed[call]; n > 0 {
		out.UnprocessedItems = map[string][]types.WriteRequest{"t": reqs[len(reqs)-n:]}
		f.written += len(reqs) - n
		return out, nil
	}
	f.written += len(reqs)
	return out, nil
}

func fvK320Items(n int) []service.CacheItem {
	items := make([]service.CacheItem, 0, n)
	for i := range n {
		items = append(items, service.CacheItem{Key: fmt.Sprintf("k%d", i), Value: []byte("v")})
	}
	return items
}

// TestFV_Finding_K320_SecondChunkFails checks that an error of the second
// chunk is returned and that no call follows it. The first chunk stays
// written.
func TestFV_Finding_K320_SecondChunkFails(t *testing.T) {
	client := &fvK320ScriptClient{failCall: 2}
	// The back off stops at once, so a failed call has no retry.
	boff := backoff.NewExponentialBackOff()
	boff.MaxElapsedTime = 1
	c := newDynamodbCache(client, "t", "k", "v", false, nil, nil, boff)

	err := c.SetMulti(t.Context(), fvK320Items(60)...)
	require.ErrorContains(t, err, "ProvisionedThroughputExceededException")
	assert.Equal(t, []int{25, 25}, client.counts)
	assert.Equal(t, 25, client.written)
}

// TestFV_Finding_K320_BackOffResetPerChunk checks that each chunk starts
// with a new back off. The back off here allows one retry and then stops, and
// each of the two chunks needs one retry.
func TestFV_Finding_K320_BackOffResetPerChunk(t *testing.T) {
	client := &fvK320ScriptClient{unprocessed: map[int]int{1: 1, 3: 1}}
	boff := backoff.NewExponentialBackOff()
	boff.InitialInterval = time.Millisecond
	boff.RandomizationFactor = 0
	boff.Multiplier = 100000
	boff.MaxInterval = time.Hour
	boff.MaxElapsedTime = 30 * time.Second
	c := newDynamodbCache(client, "t", "k", "v", false, nil, nil, boff)

	require.NoError(t, c.SetMulti(t.Context(), fvK320Items(30)...))
	assert.Equal(t, []int{25, 1, 5, 1}, client.counts)
	assert.Equal(t, 30, client.written)
}

// TestFV_Finding_K320_UnprocessedInChunk checks that the unprocessed items
// of the first chunk are written again before the second chunk, and are not
// mixed with it.
func TestFV_Finding_K320_UnprocessedInChunk(t *testing.T) {
	client := &fvK320ScriptClient{unprocessed: map[int]int{1: 5}}
	boff := backoff.NewExponentialBackOff()
	boff.InitialInterval = time.Millisecond
	boff.MaxInterval = time.Millisecond
	c := newDynamodbCache(client, "t", "k", "v", false, nil, nil, boff)

	require.NoError(t, c.SetMulti(t.Context(), fvK320Items(30)...))
	assert.Equal(t, []int{25, 5, 5}, client.counts)
	assert.Equal(t, 30, client.written)
}

// TestFV_Finding_K320_ChunkBoundaries checks the chunk sizes at the limits
// of 25 items for each chunk.
func TestFV_Finding_K320_ChunkBoundaries(t *testing.T) {
	tests := []struct {
		items int
		want  []int
	}{
		{items: 0, want: nil},
		{items: 1, want: []int{1}},
		{items: 25, want: []int{25}},
		{items: 26, want: []int{25, 1}},
		{items: 50, want: []int{25, 25}},
		{items: 51, want: []int{25, 25, 1}},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%d items", test.items), func(t *testing.T) {
			client := &fvK320ScriptClient{}
			c := newDynamodbCache(client, "t", "k", "v", false, nil, nil, backoff.NewExponentialBackOff())

			require.NoError(t, c.SetMulti(t.Context(), fvK320Items(test.items)...))
			assert.Equal(t, test.want, client.counts)
			assert.Equal(t, test.items, client.written)
		})
	}
}
