/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package daprmq

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/olitomlinson/dapr-mq/sdks/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/common/component/daprmq/daprmqtest"
	"github.com/dapr/components-contrib/pubsub"
)

// claimed is a stream delivery whose payload was offloaded: a claim token, its declared size and
// form, and the bytes the fetch returns.
func claimed(stream *fakeStream, lockID string, content []byte, isText bool, contentType string, props map[string]string) (*fakeDelivery, *atomic.Int32) {
	var opens atomic.Int32
	return &fakeDelivery{
		lockID: lockID, deliveryCount: 1, properties: props, stream: stream,
		body: mq.Body{ObjectClaimToken: "tok-" + lockID, PayloadSize: int64(len(content)), PayloadIsText: isText, ContentType: contentType},
		open: func(context.Context) (*mq.PayloadStream, error) {
			opens.Add(1)
			return &mq.PayloadStream{Body: io.NopCloser(bytes.NewReader(content)), ContentType: contentType, Length: int64(len(content))}, nil
		},
	}, &opens
}

func receiveOne(t *testing.T, ps *PubSub) <-chan *pubsub.NewMessage {
	t.Helper()
	received := make(chan *pubsub.NewMessage, 1)
	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders"}, func(_ context.Context, msg *pubsub.NewMessage) error {
		received <- msg
		return nil
	}))
	return received
}

func TestBufferModeReadsAnOffloadedPayloadIntoTheMessage(t *testing.T) {
	for name, tc := range map[string]struct {
		content     []byte
		isText      bool
		contentType string
		props       map[string]string
		wantJSON    string // the rebuilt CloudEvent, for a binary-mode item
		wantData    []byte // the raw payload, otherwise
	}{
		"binary mode JSON":  {content: []byte(`{"orderId":42}`), isText: true, contentType: "application/json", props: ceProps, wantJSON: string(cloudEvent("application/json", `"data":{"orderId":42}`))},
		"binary mode text":  {content: []byte("hello"), isText: true, contentType: "text/plain", props: ceProps, wantJSON: string(cloudEvent("text/plain", `"data":"hello"`))},
		"binary mode bytes": {content: []byte{0, 1, 2}, contentType: "application/octet-stream", props: ceProps, wantJSON: string(cloudEvent("application/octet-stream", `"data_base64":"AAEC"`))},
		"structured mode":   {content: cloudEvent("application/json", `"data":1`), isText: true, contentType: "application/cloudevents+json", wantData: cloudEvent("application/json", `"data":1`)},
		"raw":               {content: []byte{0xff}, contentType: "image/png", wantData: []byte{0xff}},
	} {
		t.Run(name, func(t *testing.T) {
			stream := newFakeStream()
			ps, _ := newStreamComponent(t, nil, stream)
			delivery, _ := claimed(stream, "L1", tc.content, tc.isText, tc.contentType, tc.props)
			stream.deliveries <- delivery

			msg := <-receiveOne(t, ps)

			if tc.wantJSON != "" {
				assert.JSONEq(t, tc.wantJSON, string(msg.Data))
			} else {
				assert.Equal(t, tc.wantData, msg.Data)
				assert.Equal(t, tc.contentType, *msg.ContentType)
			}
			assert.Equal(t, "ack:L1", nextSettled(t, stream))
		})
	}
}

func TestBufferModeDeadLettersAPayloadDeclaredOverTheLimitWithoutFetchingIt(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, map[string]string{"maxBufferedPayloadBytes": "4"}, stream)
	delivery, opens := claimed(stream, "L1", []byte("hello"), true, "text/plain", nil)
	stream.deliveries <- delivery

	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders"}, func(context.Context, *pubsub.NewMessage) error {
		t.Error("handler must not be called")
		return nil
	}))

	assert.Equal(t, "deadletter:L1", nextSettled(t, stream))
	assert.Zero(t, opens.Load())
}

func TestBufferModeNacksAPayloadThatOverrunsItsDeclaredSize(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, map[string]string{"maxBufferedPayloadBytes": "4"}, stream)
	delivery, _ := claimed(stream, "L1", []byte("hello"), true, "text/plain", nil)
	delivery.body.PayloadSize = 3 // understated: the fetch returns more than the limit
	stream.deliveries <- delivery

	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders"}, func(context.Context, *pubsub.NewMessage) error {
		t.Error("handler must not be called")
		return nil
	}))

	assert.Equal(t, "nack:L1", nextSettled(t, stream))
}

func TestBufferModeNacksAFailedFetch(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, nil, stream)
	delivery, _ := claimed(stream, "L1", []byte("hello"), true, "text/plain", nil)
	delivery.open = func(context.Context) (*mq.PayloadStream, error) { return nil, errors.New("store unavailable") }
	stream.deliveries <- delivery

	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders"}, func(context.Context, *pubsub.NewMessage) error {
		t.Error("handler must not be called")
		return nil
	}))

	assert.Equal(t, "nack:L1", nextSettled(t, stream))
}

func TestPollModeBuffersAnOffloadedPayload(t *testing.T) {
	fake := daprmqtest.New()
	ps := newTestComponent(t, fake, nil)
	fake.Objects["tok-1"] = daprmqtest.Object{Content: []byte("hello"), ContentType: "text/plain"}
	fake.EnqueueWithProperties("orders", daprmqtest.Item{ObjectClaimToken: "tok-1", PayloadSize: 5, PayloadIsText: true, ContentType: "text/plain"}, ceProps)

	select {
	case msg := <-receiveOne(t, ps):
		assert.JSONEq(t, string(cloudEvent("text/plain", `"data":"hello"`)), string(msg.Data))
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery")
	}
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		fake.Snapshot(func(f *daprmqtest.Fake) { assert.Len(c, f.Acked, 1) })
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPollModeDeadLettersAPayloadDeclaredOverTheLimit(t *testing.T) {
	fake := daprmqtest.New()
	ps := newTestComponent(t, fake, map[string]string{"maxBufferedPayloadBytes": "4"})
	fake.Objects["tok-1"] = daprmqtest.Object{Content: []byte("hello"), ContentType: "text/plain"}
	fake.Enqueue("orders", daprmqtest.Item{ObjectClaimToken: "tok-1", PayloadSize: 5, PayloadIsText: true, ContentType: "text/plain"})

	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders"}, func(context.Context, *pubsub.NewMessage) error {
		t.Error("handler must not be called")
		return nil
	}))

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		fake.Snapshot(func(f *daprmqtest.Fake) {
			assert.Len(c, f.DeadLetters, 1)
			assert.Zero(c, f.ObjectReads)
		})
	}, 5*time.Second, 10*time.Millisecond)
}
