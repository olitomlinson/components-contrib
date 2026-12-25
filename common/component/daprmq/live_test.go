//go:build daprmqlive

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

// Large payloads through the component against a running DaprMQ (the repo's docker compose:
// HTTP on localhost:8002, gRPC on localhost:8102):
//
//	go test -tags daprmqlive -run TestLive ./common/component/daprmq/

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
)

const (
	liveHTTP = "http://localhost:8002"
	liveGRPC = "localhost:8102"
	// Over the server's 4 MiB inline delivery limit, so every one arrives as a claim token.
	largeSize = 5 * 1024 * 1024
)

func liveComponent(t *testing.T, extra map[string]string) *PubSub {
	t.Helper()
	props := map[string]string{"httpEndpoint": liveHTTP, "grpcEndpoint": liveGRPC, "consumerID": "live", "maxBufferedPayloadBytes": "16777216"}
	for k, v := range extra {
		props[k] = v
	}
	ps := New(logger.NewLogger("live"), queueEntity{})
	require.NoError(t, ps.Init(t.Context(), pubsub.Metadata{Base: metadata.Base{Properties: props}}))
	t.Cleanup(func() { _ = ps.Close() })
	return ps
}

// largeEvents are runtime-shaped CloudEvents with a 5 MiB payload, by data content type.
func largeEvents() map[string][]byte {
	text := strings.Repeat("t", largeSize)
	return map[string][]byte{
		"json":  cloudEvent("application/json", `"data":{"pad":"`+text+`"}`),
		"text":  cloudEvent("text/plain", `"data":"`+text+`"`),
		"bytes": cloudEvent("application/octet-stream", `"data_base64":"`+base64.StdEncoding.EncodeToString([]byte(text))+`"`),
	}
}

func receiveLive(t *testing.T, ps *PubSub, topic string, md map[string]string) *pubsub.NewMessage {
	t.Helper()
	received := make(chan *pubsub.NewMessage, 1)
	require.NoError(t, ps.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: topic, Metadata: md}, func(_ context.Context, msg *pubsub.NewMessage) error {
		select {
		case received <- msg:
		default:
		}
		return nil
	}))
	select {
	case msg := <-received:
		return msg
	case <-time.After(60 * time.Second):
		t.Fatal("no delivery")
		return nil
	}
}

func TestLiveBufferModeRoundTripsALargeCloudEvent(t *testing.T) {
	for name, event := range largeEvents() {
		for _, mode := range []string{ReceiveModeStream, ReceiveModePoll} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				ps := liveComponent(t, map[string]string{"receiveMode": mode})
				topic := "live-buffer-" + uuid.NewString()
				require.NoError(t, ps.Publish(t.Context(), &pubsub.PublishRequest{Topic: topic, Data: event, ContentType: ceContentType}))

				msg := receiveLive(t, ps, topic, nil)

				assert.JSONEq(t, string(event), string(msg.Data))
				assert.Equal(t, "application/cloudevents+json", *msg.ContentType)
			})
		}
	}
}

func TestLiveClaimTokenModeHandsTheAppTheClaimToItsOwnPayload(t *testing.T) {
	for name, event := range largeEvents() {
		t.Run(name, func(t *testing.T) {
			ps := liveComponent(t, map[string]string{"payloadMode": "claimToken"})
			topic := "live-claim-" + uuid.NewString()
			require.NoError(t, ps.Publish(t.Context(), &pubsub.PublishRequest{Topic: topic, Data: event, ContentType: ceContentType}))

			msg := receiveLive(t, ps, topic, nil)

			var received, published map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(msg.Data, &received))
			require.NoError(t, json.Unmarshal(event, &published))
			assert.NotContains(t, received, "data")
			assert.NotContains(t, received, "data_base64")
			assert.JSONEq(t, string(published["type"]), string(received["type"]), "routing attributes survive")

			// The claim fetches the app's own payload: the event's data, not a wrapper.
			resp, err := http.Get(liveHTTP + "/object/" + url.PathEscape(msg.Metadata[claimTokenKey]))
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprint(len(body)), msg.Metadata[payloadSizeKey])
			want := map[string][]byte{"json": published["data"], "text": []byte(strings.Repeat("t", largeSize)), "bytes": []byte(strings.Repeat("t", largeSize))}[name]
			assert.Equal(t, want, body)
		})
	}
}
