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

package beanstalkd

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/beanstalkd/go-beanstalk"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func beanstalkdInputConfig() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Services").
		Version("4.7.0").
		Summary("Reads messages from a Beanstalkd queue.").
		Field(service.NewStringField("address").
			Description("An address to connect to.").
			Example("127.0.0.1:11300"))
}

func init() {
	service.MustRegisterInput(
		"beanstalkd", beanstalkdInputConfig(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
			return newBeanstalkdReaderFromConfig(conf, mgr.Logger())
		})
}

type beanstalkdReader struct {
	connection *beanstalk.Conn
	connMut    sync.Mutex

	address string
	log     *service.Logger
}

func newBeanstalkdReaderFromConfig(conf *service.ParsedConfig, log *service.Logger) (*beanstalkdReader, error) {
	bs := beanstalkdReader{
		log: log,
	}

	tcpAddr, err := conf.FieldString("address")
	if err != nil {
		return nil, err
	}
	bs.address = tcpAddr

	return &bs, nil
}

func (bs *beanstalkdReader) Connect(ctx context.Context) error {
	dialer := &net.Dialer{
		Timeout:   beanstalk.DefaultDialTimeout,
		KeepAlive: beanstalk.DefaultKeepAlivePeriod,
	}
	conn, err := dialer.DialContext(ctx, "tcp", bs.address)
	if err != nil {
		return err
	}

	bs.connMut.Lock()
	defer bs.connMut.Unlock()

	if bs.connection != nil {
		// Replaced after an invalid server reply, see Read. Acks still pending
		// on the old connection fail, and the server makes their jobs ready
		// again once it sees the connection close.
		_ = bs.connection.Close()
	}
	bs.connection = beanstalk.NewConn(newReplyGuardConn(conn))
	return nil
}

// dropConnection closes conn and, when it is still the current connection,
// clears it so that the next Read asks for a new one. The server makes the
// jobs conn had reserved ready again once it sees the connection close.
func (bs *beanstalkdReader) dropConnection(conn *beanstalk.Conn, err error) {
	bs.connMut.Lock()
	defer bs.connMut.Unlock()

	if bs.connection != conn {
		return
	}
	bs.log.Warnf("Lost the connection to %v, reconnecting: %v", bs.address, err)
	_ = conn.Close()
	bs.connection = nil
}

func (bs *beanstalkdReader) disconnect() error {
	bs.connMut.Lock()
	defer bs.connMut.Unlock()

	if bs.connection != nil {
		conn := bs.connection
		bs.connection = nil
		if err := conn.Close(); err != nil {
			return err
		}
	}

	return nil
}

func (bs *beanstalkdReader) Read(context.Context) (*service.Message, service.AckFunc, error) {
	// Connect can replace the connection while acks are in flight, so take it
	// once and keep using it: a job can only be deleted or released on the
	// connection that reserved it.
	bs.connMut.Lock()
	conn := bs.connection
	bs.connMut.Unlock()

	if conn == nil {
		return nil, nil, service.ErrNotConnected
	}

	id, body, err := conn.Reserve(time.Millisecond * 200)
	if err != nil {
		if errors.Is(err, beanstalk.ErrTimeout) {
			return nil, nil, context.Canceled
		}
		if errors.Is(err, errInvalidReply) {
			// The reply stream is out of step with the protocol, so this
			// connection is unusable: ask for a new one.
			bs.log.Errorf("Dropping the connection to %v: %v", bs.address, err)
			return nil, nil, service.ErrNotConnected
		}
		if isConnectionError(err) {
			bs.dropConnection(conn, err)
			return nil, nil, service.ErrNotConnected
		}
		return nil, nil, err
	}

	msg := service.NewMessage(body)
	return msg, func(_ context.Context, res error) error {
		var err error
		if res == nil {
			err = conn.Delete(id)
		} else {
			err = conn.Release(id, 2, time.Millisecond*200)
		}
		if isConnectionError(err) {
			bs.dropConnection(conn, err)
		}
		return err
	}, nil
}

func (bs *beanstalkdReader) Close(context.Context) (err error) {
	err = bs.disconnect()
	return
}
