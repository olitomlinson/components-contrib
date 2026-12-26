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

package daprmq_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/dapr/components-contrib/tests/certification/flow"
)

// bulkSubscribe: a bulk subscription gets large payloads, buffered, among small ones.
func bulkSubscribe(ctx flow.Context) error {
	ps := []payload{gen("json", 300), gen("text", 5*MiB), gen("bytes", 5*MiB), gen("json", 1*MiB), gen("text", 100)}
	for _, p := range ps {
		publish(ctx.T, appA, "buf", "bulk", p, "")
	}
	for _, p := range ps {
		what := "bulk subscribe " + p.String()
		if d, ok := one(ctx.T, p, what); ok {
			assert.Equal(ctx.T, "bulk", d.Route, what)
			assertInline(ctx.T, d, p, what)
		}
	}
	return nil
}

// bulkPublish: a bulk publish with a large entry delivers every entry.
func bulkPublish(ctx flow.Context) error {
	j, t, big := gen("json", 400), gen("text", 200), gen("text", 5*MiB)
	var data any
	json.Unmarshal(j.body, &data)
	entries, _ := json.Marshal([]map[string]any{
		{"entryId": "1", "event": data, "contentType": j.contentType},
		{"entryId": "2", "event": string(t.body), "contentType": t.contentType},
		{"entryId": "3", "event": string(big.body), "contentType": big.contentType},
	})
	post(ctx.T, appA, "/v1.0-alpha1/publish/bulk/buf/sz", "application/json", entries)
	for _, p := range []payload{j, t, big} {
		what := "bulk publish " + p.String()
		if d, ok := one(ctx.T, p, what); ok {
			assertInline(ctx.T, d, p, what)
		}
	}
	return nil
}

// ownCloudEvents: an event the app publishes itself keeps its attributes, extensions included,
// buffered or as a claim.
func ownCloudEvents(ctx flow.Context) error {
	for i, c := range []struct {
		pubsub, topic string
		p             payload
	}{{"buf", "ce", gen("json", 300)}, {"buf", "ce", gen("json", 5*MiB)}, {"buf", "ce", gen("bytes", 5*MiB)}, {"claim", "szc", gen("bytes", 5*MiB)}} {
		p := c.p
		event := map[string]any{"specversion": "1.0", "id": fmt.Sprintf("own-%d", i), "source": "src://tests", "type": "order.created",
			"subject": "sub-1", "tenant": "t-42", "time": "2026-12-25T10:00:00Z"}
		if p.form == "bytes" {
			p.contentType = "image/png"
			event["data_base64"] = base64.StdEncoding.EncodeToString(p.body)
		} else {
			var data any
			json.Unmarshal(p.body, &data)
			event["data"] = data
		}
		event["datacontenttype"] = p.contentType
		body, _ := json.Marshal(event)
		post(ctx.T, appA, "/v1.0/publish/"+c.pubsub+"/"+c.topic, "application/cloudevents+json", body)
		what := fmt.Sprintf("own event %s %s", c.pubsub, p)
		d, ok := one(ctx.T, p, what)
		if !ok {
			continue
		}
		for _, k := range []string{"id", "source", "type", "subject", "tenant", "time"} {
			assert.Equal(ctx.T, event[k], d.Attrs[k], "%s: %s", what, k)
		}
		if c.pubsub == "claim" {
			assertClaimed(ctx.T, d, p, what, true, true)
		} else {
			assertInline(ctx.T, d, p, what)
		}
	}
	return nil
}

// rawPayloads: a raw publish reaches a CloudEvent subscription and a rawPayload one, whole; in
// claimToken mode a large one arrives as a claim in the metadata. daprd passes no content type on a
// raw publish, so one that isn't JSON is stored as application/octet-stream.
func rawPayloads(ctx flow.Context) error {
	for _, c := range []struct{ pubsub, topic string }{{"buf", "rawpub"}, {"buf", "rawsub"}, {"claim", "rawc"}} {
		for _, p := range []payload{gen("json", 300), gen("bytes", 200), gen("bytes", 5*MiB), gen("text", 5*MiB)} {
			publish(ctx.T, appA, c.pubsub, c.topic, p, "metadata.rawPayload=true")
			what := fmt.Sprintf("raw %s/%s %s", c.pubsub, c.topic, p)
			d, ok := one(ctx.T, p, what)
			if !ok {
				continue
			}
			if c.pubsub == "claim" && p.size() > inlineMax {
				if p.form != "json" {
					p.contentType = "application/octet-stream"
				}
				assertClaimed(ctx.T, d, p, what, true, false)
				continue
			}
			assert.Equal(ctx.T, p.hash(), d.Hash, "%s: payload", what)
		}
	}
	return nil
}

// fanOut: two apps subscribed to a topic each get every event; a claim on a topic's shared blob
// still redeems after both copies are settled.
func fanOut(ctx flow.Context) error {
	for _, c := range []struct{ pubsub, topic string }{{"tbuf", "fan"}, {"tclaim", "fanc"}} {
		for _, p := range []payload{gen("json", 300), gen("bytes", 5*MiB)} {
			publish(ctx.T, appA, c.pubsub, c.topic, p, "")
			what := fmt.Sprintf("%s %s", c.topic, p)
			got := rec.await(p.hash(), 2, 60*time.Second)
			byApp := map[string]delivery{}
			for _, d := range got {
				byApp[d.App] = d
			}
			if !assert.Len(ctx.T, got, 2, what) || !assert.Contains(ctx.T, byApp, "appa", what) || !assert.Contains(ctx.T, byApp, "appb", what) {
				continue
			}
			for app, d := range byApp {
				if c.pubsub == "tclaim" && p.size() > inlineMax {
					assertClaimed(ctx.T, d, p, what+" to "+app, true, true)
				} else {
					assertInline(ctx.T, d, p, what+" to "+app)
				}
			}
			if c.pubsub == "tclaim" && p.size() > inlineMax {
				resp, err := http.Get(daprMQHTTP + "/object/" + url.PathEscape(byApp["appa"].Claim))
				if assert.NoError(ctx.T, err) {
					resp.Body.Close()
					assert.Equal(ctx.T, http.StatusOK, resp.StatusCode, "%s: redeeming after both settled", what)
				}
			}
		}
	}
	return nil
}

// grpcAppDeliveries: a gRPC app gets payloads whole, and claims in its gRPC metadata and extensions.
func grpcAppDeliveries(ctx flow.Context) error {
	for _, c := range []struct{ pubsub, topic string }{{"buf", "grpc"}, {"claim", "grpcc"}} {
		for _, p := range []payload{gen("json", 300), gen("text", 5*MiB), gen("bytes", 5*MiB)} {
			publish(ctx.T, appG, c.pubsub, c.topic, p, "")
			what := fmt.Sprintf("gRPC app %s %s", c.pubsub, p)
			d, ok := one(ctx.T, p, what)
			if !ok {
				continue
			}
			assert.Equal(ctx.T, p.contentType, d.ContentType, "%s: content type", what)
			if c.pubsub == "claim" && p.size() > inlineMax {
				assertClaimed(ctx.T, d, p, what, true, true)
			} else {
				assertInline(ctx.T, d, p, what)
			}
		}
	}
	return nil
}

// streaming: a streaming subscription gets payloads whole, and claims in the event's extensions,
// since daprd gives it no metadata.
func streaming(ctx flow.Context) error {
	for _, c := range []struct{ pubsub, topic string }{{"buf", "strm"}, {"claim", "strmc"}} {
		for _, p := range []payload{gen("json", 300), gen("bytes", 5*MiB)} {
			publish(ctx.T, appA, c.pubsub, c.topic, p, "")
			what := fmt.Sprintf("streaming %s %s", c.pubsub, p)
			d, ok := one(ctx.T, p, what)
			if !ok {
				continue
			}
			if c.pubsub == "claim" && p.size() > inlineMax {
				assertClaimed(ctx.T, d, p, what, false, true)
			} else {
				assertInline(ctx.T, d, p, what)
			}
		}
	}
	return nil
}
