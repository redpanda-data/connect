// Copyright 2024 Redpanda Data, Inc.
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

package memcached

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/cenkalti/backoff/v4"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func memcachedConfig() *service.ConfigSpec {
	retriesDefaults := backoff.NewExponentialBackOff()
	retriesDefaults.InitialInterval = time.Second
	retriesDefaults.MaxInterval = time.Second * 5
	retriesDefaults.MaxElapsedTime = time.Second * 30

	spec := service.NewConfigSpec().
		Stable().
		Summary(`Connects to a cluster of memcached services, a prefix can be specified to allow multiple cache types to share a memcached cluster under different namespaces.`).
		Field(service.NewStringListField("addresses").
			Description("A list of addresses of memcached servers to use.")).
		Field(service.NewStringField("prefix").
			Description("An optional string prepended to every item key, so that multiple caches can share one memcached cluster under different namespaces.").
			Optional()).
		Field(service.NewDurationField("default_ttl").
			Description("The expiration applied to items that are written without a TTL of their own. Memcached expirations have a resolution of one second, so any fraction of a second is dropped.").
			Default("300s")).
		Field(service.NewBackOffField("retries", false, retriesDefaults).
			Advanced())

	return spec
}

func init() {
	service.MustRegisterCache(
		"memcached", memcachedConfig(),
		func(conf *service.ParsedConfig, _ *service.Resources) (service.Cache, error) {
			return newMemcachedFromConfig(conf)
		})
}

func newMemcachedFromConfig(conf *service.ParsedConfig) (*memcachedCache, error) {
	addresses, err := conf.FieldStringList("addresses")
	if err != nil {
		return nil, err
	}

	var prefix string
	if conf.Contains("prefix") {
		if prefix, err = conf.FieldString("prefix"); err != nil {
			return nil, err
		}
	}

	ttl, err := conf.FieldDuration("default_ttl")
	if err != nil {
		return nil, err
	}

	backOff, err := conf.FieldBackOff("retries")
	if err != nil {
		return nil, err
	}
	return newMemcachedCache(addresses, prefix, ttl, backOff)
}

//------------------------------------------------------------------------------

type memcachedCache struct {
	prefix     string
	defaultTTL time.Duration

	mc       *memcache.Client
	boffPool sync.Pool
}

func newMemcachedCache(
	inAddresses []string,
	prefix string,
	defaultTTL time.Duration,
	backOff *backoff.ExponentialBackOff,
) (*memcachedCache, error) {
	addresses := []string{}
	for _, addr := range inAddresses {
		for splitAddr := range strings.SplitSeq(addr, ",") {
			if splitAddr != "" {
				addresses = append(addresses, splitAddr)
			}
		}
	}
	return &memcachedCache{
		mc:         memcache.New(addresses...),
		prefix:     prefix,
		defaultTTL: defaultTTL,
		boffPool: sync.Pool{
			New: func() any {
				bo := *backOff
				bo.Reset()
				return &bo
			},
		},
	}, nil
}

func (m *memcachedCache) getItemFor(key string, value []byte, ttl *time.Duration) *memcache.Item {
	var expiration int32
	if ttl != nil {
		expiration = int32(ttl.Milliseconds() / 1000)
	} else {
		expiration = int32(m.defaultTTL.Milliseconds() / 1000)
	}
	return &memcache.Item{
		Key:        m.prefix + key,
		Value:      value,
		Expiration: expiration,
	}
}

func (m *memcachedCache) Get(ctx context.Context, key string) ([]byte, error) {
	boff := m.boffPool.Get().(backoff.BackOff)
	defer func() {
		boff.Reset()
		m.boffPool.Put(boff)
	}()

	for {
		item, err := m.mc.Get(m.prefix + key)
		if res, done := callResult(opGet, err); done {
			if res != nil {
				return nil, res
			}
			return item.Value, nil
		}

		wait := boff.NextBackOff()
		if wait == backoff.Stop {
			return nil, err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, err
		}
	}
}

func (m *memcachedCache) Set(ctx context.Context, key string, value []byte, ttl *time.Duration) error {
	boff := m.boffPool.Get().(backoff.BackOff)
	defer func() {
		boff.Reset()
		m.boffPool.Put(boff)
	}()

	for {
		err := m.mc.Set(m.getItemFor(key, value, ttl))
		if res, done := callResult(opSet, err); done {
			return res
		}

		wait := boff.NextBackOff()
		if wait == backoff.Stop {
			return err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return err
		}
	}
}

// AddWithTTL attempts to set the value of a key only if the key does not already exist
// and returns an error if the key already exists or if the operation fails.
func (m *memcachedCache) Add(ctx context.Context, key string, value []byte, ttl *time.Duration) error {
	boff := m.boffPool.Get().(backoff.BackOff)
	defer func() {
		boff.Reset()
		m.boffPool.Put(boff)
	}()

	for {
		err := m.mc.Add(m.getItemFor(key, value, ttl))
		if res, done := callResult(opAdd, err); done {
			return res
		}

		wait := boff.NextBackOff()
		if wait == backoff.Stop {
			return err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return err
		}
	}
}

// Delete attempts to remove a key.
func (m *memcachedCache) Delete(ctx context.Context, key string) error {
	boff := m.boffPool.Get().(backoff.BackOff)
	defer func() {
		boff.Reset()
		m.boffPool.Put(boff)
	}()

	for {
		err := m.mc.Delete(m.prefix + key)
		if res, done := callResult(opDelete, err); done {
			return res
		}

		wait := boff.NextBackOff()
		if wait == backoff.Stop {
			return err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return err
		}
	}
}

// cacheOp is one memcached call of the cache.
type cacheOp string

const (
	opGet    cacheOp = "get"
	opSet    cacheOp = "set"
	opAdd    cacheOp = "add"
	opDelete cacheOp = "delete"
)

// callResult maps the error of one call of op. done is true if the cache
// returns res. Else the cache retries the call after the back off.
func callResult(op cacheOp, err error) (res error, done bool) {
	switch {
	case err == nil:
		return nil, true
	case errors.Is(err, memcache.ErrMalformedKey):
		return err, true
	case op == opGet && errors.Is(err, memcache.ErrCacheMiss):
		return service.ErrKeyNotFound, true
	case op == opAdd && errors.Is(err, memcache.ErrNotStored):
		return service.ErrKeyAlreadyExists, true
	case op == opDelete && errors.Is(err, memcache.ErrCacheMiss):
		return nil, true
	}
	return err, false
}

func (*memcachedCache) Close(context.Context) error {
	return nil
}

// Throwaway change: it makes the filtered integration run test this package. Do not merge.
