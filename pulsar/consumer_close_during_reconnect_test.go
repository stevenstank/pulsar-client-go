// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pulsar

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// subscribeResponseHoldingRPCClient sends a SUBSCRIBE to the broker once armed, but makes the
// caller wait until its context is cancelled, as if the response had not arrived yet.
type subscribeResponseHoldingRPCClient struct {
	internal.RPCClient
	armed     atomic.Bool
	started   chan struct{}
	startOnce sync.Once
	cnx       atomic.Value // internal.Connection the held SUBSCRIBE was sent on
	sent      chan error   // result of the SUBSCRIBE at the broker
}

func (r *subscribeResponseHoldingRPCClient) RequestOnCnx(ctx context.Context, cnx internal.Connection,
	requestID uint64, cmdType pb.BaseCommand_Type, msg proto.Message) (*internal.RPCResult, error) {
	if cmdType != pb.BaseCommand_SUBSCRIBE || !r.armed.CompareAndSwap(true, false) {
		return r.RPCClient.RequestOnCnx(ctx, cnx, requestID, cmdType, msg)
	}
	r.cnx.Store(cnx)
	go func() {
		_, err := r.RPCClient.RequestOnCnx(context.Background(), cnx, requestID, cmdType, msg)
		r.sent <- err
	}()
	r.startOnce.Do(func() { close(r.started) })
	<-ctx.Done()
	return nil, context.Cause(ctx)
}

// Closing a consumer while its reconnection waits for the SUBSCRIBE response must not leave it
// registered on the broker: a new consumer on the Exclusive subscription must be accepted.
func TestConsumerClosedWhileResubscribingDoesNotStayOnBroker(t *testing.T) {
	cl, err := NewClient(ClientOptions{URL: serviceURL, OperationTimeout: 10 * time.Second})
	require.NoError(t, err)
	defer cl.Close()

	impl := cl.(*client)
	rpc := &subscribeResponseHoldingRPCClient{
		RPCClient: impl.rpcClient,
		started:   make(chan struct{}),
		sent:      make(chan error, 1),
	}
	impl.rpcClient = rpc

	topic := newTopicName()
	const sub = "exclusive-sub"
	cons, err := cl.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
		Type:             Exclusive,
	})
	require.NoError(t, err)

	pc := cons.(*consumer).consumers.Load().([]*partitionConsumer)[0]
	oldCnx := pc._getConn()

	// Break the connection: the consumer reconnects on a new pooled connection.
	rpc.armed.Store(true)
	oldCnx.Close()

	select {
	case <-rpc.started:
	case <-time.After(30 * time.Second):
		t.Fatal("the consumer did not resubscribe")
	}
	newCnx := rpc.cnx.Load().(internal.Connection)
	require.NotSame(t, oldCnx, newCnx, "the resubscribe should use a new connection")
	require.NoError(t, <-rpc.sent, "the broker should have accepted the SUBSCRIBE")

	cons.Close()

	// The first client stays open, as in an application that closes one consumer and keeps going.
	other, err := NewClient(ClientOptions{URL: serviceURL, OperationTimeout: 10 * time.Second})
	require.NoError(t, err)
	defer other.Close()
	next, err := other.Subscribe(ConsumerOptions{
		Topic:            topic,
		SubscriptionName: sub,
		Type:             Exclusive,
	})
	if assert.NoError(t, err, "the closed consumer is still registered on the broker") {
		next.Close()
	}
}
