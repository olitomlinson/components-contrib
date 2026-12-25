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

// Package daprmq_test certifies the DaprMQ pub/sub components through real Dapr sidecars: payloads
// of every size and form, buffer and claimToken modes, retries, dead-lettering, TTL, bulk, the app's
// own CloudEvents, raw payloads, topic fan-out, gRPC apps, streaming subscriptions, ordering, load,
// and a sidecar restart. DaprMQ runs in Docker (docker-compose.yml); its API image is
// DAPRMQ_API_IMAGE, by default daprmq-api:test as dapr-mq's build-and-test.sh builds it.
package daprmq_test

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dapr/components-contrib/pubsub/daprmq/queues"
	"github.com/dapr/components-contrib/pubsub/daprmq/topics"
	"github.com/dapr/components-contrib/tests/certification/embedded"
	"github.com/dapr/components-contrib/tests/certification/flow"
	"github.com/dapr/components-contrib/tests/certification/flow/dockercompose"
	"github.com/dapr/components-contrib/tests/certification/flow/retry"
	"github.com/dapr/components-contrib/tests/certification/flow/sidecar"
	pubsubLoader "github.com/dapr/dapr/pkg/components/pubsub"
	"github.com/dapr/dapr/pkg/config/protocol"
	"github.com/dapr/dapr/pkg/runtime"
	"github.com/dapr/kit/logger"
)

const (
	daprMQHTTP = "http://localhost:15000"

	KiB = 1024
	MiB = 1024 * KiB
)

// The apps: appa and appb are HTTP apps, appg is a gRPC app. The resources scope each subscription
// to the apps that take it.
type appSpec struct{ id, appPort, httpPort, grpcPort, profilePort string }

var (
	appA = appSpec{"appa", "6001", "3601", "50061", "7001"}
	appB = appSpec{"appb", "6002", "3602", "50062", "7002"}
	appG = appSpec{"appg", "6003", "3603", "50063", "7003"}
)

// payload is a published payload in one of three forms: json (a compact object), text or bytes.
type payload struct {
	form, contentType string
	body              []byte
}

func (p payload) hash() string { return hash(p.body) }
func (p payload) size() int    { return len(p.body) }

func (p payload) String() string { return fmt.Sprintf("%s %d B", p.form, len(p.body)) }

var counter atomic.Int64

// gen returns a payload of n bytes, unique to this run.
func gen(form string, n int) payload {
	tag := fmt.Sprintf("%d-%d-", counter.Add(1), time.Now().UnixNano())
	switch form {
	case "json":
		return payload{form, "application/json", []byte(`{"k":"` + tag + strings.Repeat("a", n-len(`{"k":""}`)-len(tag)) + `"}`)}
	case "text":
		return payload{form, "text/plain", []byte(tag + strings.Repeat("t", n-len(tag)))}
	default:
		b := make([]byte, n)
		rand.Read(b)
		return payload{form, "application/octet-stream", b}
	}
}

// post sends a request to a sidecar's HTTP API, failing the test unless it's accepted.
func post(t *testing.T, app appSpec, path, contentType string, body []byte) {
	t.Helper()
	resp, err := http.Post("http://localhost:"+app.httpPort+path, contentType, bytes.NewReader(body))
	if err != nil {
		t.Errorf("POST %s: %v", path, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(resp.Body)
		t.Errorf("POST %s: %d %s", path, resp.StatusCode, b)
	}
}

// publish publishes a payload through an app's sidecar; query adds URL parameters.
func publish(t *testing.T, app appSpec, pubsubName, topic string, p payload, query string) {
	t.Helper()
	path := "/v1.0/publish/" + pubsubName + "/" + topic
	if query != "" {
		path += "?" + query
	}
	post(t, app, path, p.contentType, p.body)
}

func pubsubComponents() []embedded.Option {
	registry := pubsubLoader.NewRegistry()
	registry.Logger = logger.NewLogger("dapr.components")
	registry.RegisterComponent(queues.NewDaprMQQueues, "daprmq.queues")
	registry.RegisterComponent(topics.NewDaprMQTopics, "daprmq.topics")
	return []embedded.Option{embedded.WithPubSubs(registry)}
}

// sidecarOf runs an app's sidecar. It accepts publishes of up to 32 MiB: a 16 MiB payload is about
// 22 MB as base64.
func sidecarOf(app appSpec, appProtocol protocol.Protocol) (string, flow.Runnable, flow.Runnable) {
	return sidecar.Run(app.id, sidecarOptions(app, appProtocol)...)
}

func sidecarOptions(app appSpec, appProtocol protocol.Protocol) []embedded.Option {
	return append(pubsubComponents(),
		embedded.WithResourcesPath("./resources"),
		embedded.WithAppProtocol(appProtocol, app.appPort),
		embedded.WithDaprHTTPPort(app.httpPort),
		embedded.WithDaprGRPCPort(app.grpcPort),
		embedded.WithProfilePort(app.profilePort),
		embedded.WithGracefulShutdownDuration(2*time.Second),
		func(c *runtime.Config) { c.MaxRequestSize = 32 << 20 },
	)
}

// daprMQReady waits until DaprMQ can serve queue operations.
func daprMQReady(ctx flow.Context) error {
	resp, err := http.Get(daprMQHTTP + "/health/operations")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("DaprMQ not ready: %d", resp.StatusCode)
	}
	return nil
}

func TestDaprMQ(t *testing.T) {
	flow.New(t, "daprmq certification").
		Step(dockercompose.Run("daprmq", "docker-compose.yml")).
		Step("wait for DaprMQ", retry.Do(2*time.Second, 90, daprMQReady)).
		Step(httpApp(appA.id, appA.appPort)).
		Step(httpApp(appB.id, appB.appPort)).
		Step(grpcApp(appG.id, appG.appPort)).
		Step(sidecarOf(appA, protocol.HTTPProtocol)).
		Step(sidecarOf(appB, protocol.HTTPProtocol)).
		Step(sidecarOf(appG, protocol.GRPCProtocol)).
		// On appb's sidecar, not appa's: a sidecar's shutdown waits for its open streaming
		// subscriptions, and the restart case stops appa's.
		Step(streamingSubscriber("appb-stream", appB.grpcPort, "buf", "strm")).
		Step(streamingSubscriber("appb-stream", appB.grpcPort, "claim", "strmc")).
		Step("let the subscriptions open", flow.Sleep(3*time.Second)).
		Step("sizes and forms, stream and poll", sizesAndForms).
		Step("claimToken mode", claimTokenMode).
		Step("maxBufferedPayloadBytes", bufferCap).
		Step("retried deliveries", retries).
		Step("dropped to a dead-letter topic", drops).
		Step("ttl", ttl).
		Step("bulk subscribe", bulkSubscribe).
		Step("bulk publish", bulkPublish).
		Step("the app's own CloudEvents", ownCloudEvents).
		Step("raw payloads", rawPayloads).
		Step("topic fan-out", fanOut).
		Step("gRPC app", grpcAppDeliveries).
		Step("streaming subscription", streaming).
		Step("ordering", ordering).
		Step("load", load).
		Step("sidecar restart", restart).
		Run()
}
