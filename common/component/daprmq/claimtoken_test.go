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
	"context"
	"testing"

	mq "github.com/olitomlinson/dapr-mq/sdks/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/pubsub"
)

var claimTokenMode = map[string]string{"payloadMode": "claimToken"}

func subscribeOne(t *testing.T, ps *PubSub, md map[string]string) <-chan *pubsub.NewMessage {
	t.Helper()
	received := make(chan *pubsub.NewMessage, 1)
	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders", Metadata: md}, func(_ context.Context, msg *pubsub.NewMessage) error {
		received <- msg
		return nil
	}))
	return received
}

func TestClaimTokenModeDeliversABinaryModeEventWithoutItsDataAndWithTheClaim(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, claimTokenMode, stream)
	delivery, opens := claimed(stream, "L1", []byte(`{"orderId":42}`), true, "application/json", withProps(map[string]string{"tenant": "acme"}))
	stream.deliveries <- delivery

	msg := <-subscribeOne(t, ps, nil)

	// The claim is in the event as extension attributes too, for a streaming subscriber, which gets no metadata.
	assert.JSONEq(t, `{`+ceAttrs+`,"datacontenttype":"application/json",
		"daprmqclaimtoken":"tok-L1","daprmqpayloadsize":14,"daprmqcontenttype":"application/json"}`, string(msg.Data))
	assert.Equal(t, "application/cloudevents+json", *msg.ContentType)
	assert.Equal(t, map[string]string{
		"metadata.tenant":             "acme",
		"metadata.DeliveryCount":      "1",
		"metadata.daprmq.claimToken":  "tok-L1",
		"metadata.daprmq.payloadSize": "14",
		"metadata.daprmq.contentType": "application/json",
	}, msg.Metadata)
	assert.Equal(t, "ack:L1", nextSettled(t, stream))
	assert.Zero(t, opens.Load(), "the payload is not fetched")
}

func TestClaimTokenModeClaimAttributesCannotBeSetByThePublisher(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, claimTokenMode, stream)
	delivery, _ := claimed(stream, "L1", []byte(`{"orderId":42}`), true, "application/json",
		withProps(map[string]string{"ce_daprmqclaimtoken": "forged", "ce_daprmqpayloadsize": "1"}))
	stream.deliveries <- delivery

	msg := <-subscribeOne(t, ps, nil)

	assert.Contains(t, string(msg.Data), `"daprmqclaimtoken":"tok-L1"`)
	assert.Contains(t, string(msg.Data), `"daprmqpayloadsize":14`)
}

func TestClaimTokenModeBuffersAStructuredModeEvent(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, claimTokenMode, stream)
	event := cloudEvent("application/json", `"data":1`)
	delivery, opens := claimed(stream, "L1", event, true, "application/cloudevents+json", nil)
	stream.deliveries <- delivery

	msg := <-subscribeOne(t, ps, nil)

	assert.Equal(t, event, msg.Data)
	assert.Equal(t, int32(1), opens.Load())
	assert.NotContains(t, msg.Metadata, "metadata.daprmq.claimToken")
}

func TestClaimTokenModeDeliversARawPayloadWithoutDataOnARawPayloadSubscription(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, claimTokenMode, stream)
	delivery, opens := claimed(stream, "L1", []byte{0xff}, false, "image/png", nil)
	stream.deliveries <- delivery

	msg := <-subscribeOne(t, ps, map[string]string{"rawPayload": "true"})

	assert.Nil(t, msg.Data)
	assert.Equal(t, "image/png", *msg.ContentType)
	assert.Equal(t, "tok-L1", msg.Metadata["metadata.daprmq.claimToken"])
	assert.Equal(t, "1", msg.Metadata["metadata.daprmq.payloadSize"])
	assert.Equal(t, "ack:L1", nextSettled(t, stream))
	assert.Zero(t, opens.Load())
}

func TestClaimTokenModeDeadLettersARawPayloadOnACloudEventSubscription(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, claimTokenMode, stream)
	delivery, opens := claimed(stream, "L1", []byte{0xff}, false, "image/png", nil)
	stream.deliveries <- delivery

	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: "orders"}, func(context.Context, *pubsub.NewMessage) error {
		t.Error("handler must not be called")
		return nil
	}))

	assert.Equal(t, "deadletter:L1", nextSettled(t, stream))
	assert.Zero(t, opens.Load())
}

func TestClaimTokenModeLeavesAnInlineDeliveryUnchanged(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, claimTokenMode, stream)
	stream.deliveries <- &fakeDelivery{lockID: "L1", deliveryCount: 1, stream: stream, body: mq.Body{Text: "hello", ContentType: "text/plain"}, properties: ceProps}

	msg := <-subscribeOne(t, ps, nil)

	assert.JSONEq(t, string(cloudEvent("text/plain", `"data":"hello"`)), string(msg.Data))
	assert.NotContains(t, msg.Metadata, "metadata.daprmq.claimToken")
}

func TestPayloadModeIsSetPerSubscription(t *testing.T) {
	stream := newFakeStream()
	ps, _ := newStreamComponent(t, nil, stream)
	delivery, opens := claimed(stream, "L1", []byte(`{"orderId":42}`), true, "application/json", ceProps)
	stream.deliveries <- delivery

	msg := <-subscribeOne(t, ps, claimTokenMode)

	assert.Equal(t, "tok-L1", msg.Metadata["metadata.daprmq.claimToken"])
	assert.Zero(t, opens.Load())
}
