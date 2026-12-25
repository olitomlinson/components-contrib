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
	"fmt"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/dapr/components-contrib/tests/certification/flow"
)

var forms = []string{"json", "text", "bytes"}

// sizesAndForms: in buffer mode every payload reaches the app whole and in the form it was sent,
// either side of the 64 KiB offload threshold and the 4 MiB inline delivery limit, in both receive
// modes.
func sizesAndForms(ctx flow.Context) error {
	sizes := []int{1 * KiB, 64*KiB - 1, 64*KiB + 1, 3 * MiB, 4 * MiB, 4*MiB + 1, 5 * MiB}
	for _, c := range []struct{ pubsub, topic string }{{"buf", "sz"}, {"bufpoll", "szp"}} {
		var ps []payload
		for _, n := range sizes {
			for _, f := range forms {
				p := gen(f, n)
				publish(ctx.T, appA, c.pubsub, c.topic, p, "")
				ps = append(ps, p)
			}
		}
		for _, p := range ps {
			what := fmt.Sprintf("%s %s", c.pubsub, p)
			if d, ok := one(ctx.T, p, what); ok {
				assertInline(ctx.T, d, p, what)
			}
		}
	}
	return nil
}

// claimTokenMode: a payload up to the inline delivery limit arrives inline; a larger one arrives as
// a claim, in the metadata and the CloudEvent, that redeems for exactly what was published.
func claimTokenMode(ctx flow.Context) error {
	var ps []payload
	for _, n := range []int{64*KiB + 1, 4 * MiB, 4*MiB + 1, 12 * MiB} {
		for _, f := range forms {
			p := gen(f, n)
			publish(ctx.T, appA, "claim", "szc", p, "")
			ps = append(ps, p)
		}
	}
	for _, p := range ps {
		what := "claim " + p.String()
		if d, ok := one(ctx.T, p, what); ok {
			if p.size() <= inlineMax {
				assertInline(ctx.T, d, p, what)
			} else {
				assertClaimed(ctx.T, d, p, what, true, true)
			}
		}
	}
	return nil
}

// bufferCap: with the default maxBufferedPayloadBytes (16 MiB), an offloaded payload under it is
// buffered and one over it is dead-lettered without reaching the app.
func bufferCap(ctx flow.Context) error {
	under, over := gen("bytes", 6*MiB), gen("bytes", 16*MiB+1)
	publish(ctx.T, appA, "cap", "cap", under, "")
	publish(ctx.T, appA, "cap", "cap", over, "")
	if d, ok := one(ctx.T, under, "6 MiB under the cap"); ok {
		assertInline(ctx.T, d, under, "6 MiB under the cap")
	}
	time.Sleep(5 * time.Second)
	assert.Empty(ctx.T, rec.of(over.hash()), "16 MiB+1 reached the app")
	assert.Equal(ctx.T, 1, drain(ctx.T, "cap-deadletter"), "dead-lettered")
	return nil
}

// retries: a delivery the app refuses (RETRY or a 500) comes again, whole, in both payload modes.
func retries(ctx flow.Context) error {
	for _, c := range []struct{ pubsub, topic string }{{"buf", "retry"}, {"buf", "fail"}, {"claim", "retryc"}} {
		for _, p := range []payload{gen("json", 200), gen("bytes", 5*MiB), gen("text", 5*MiB)} {
			publish(ctx.T, appA, c.pubsub, c.topic, p, "")
			what := fmt.Sprintf("%s %s", c.topic, p)
			got := rec.await(p.hash(), 2, 40*time.Second)
			if !assert.Len(ctx.T, got, 2, "%s: deliveries (the first refused)", what) {
				continue
			}
			for i, d := range got {
				w := fmt.Sprintf("%s, delivery %d", what, i+1)
				if c.pubsub == "claim" && p.size() > inlineMax {
					assertClaimed(ctx.T, d, p, w, true, true)
				} else {
					assertInline(ctx.T, d, p, w)
				}
			}
		}
	}
	return nil
}

// drops: an event the app drops goes to the subscription's dead-letter topic. In buffer mode it
// carries the payload; in claimToken mode the claim, which still redeems.
func drops(ctx flow.Context) error {
	for _, c := range []struct{ pubsub, topic string }{{"buf", "drop"}, {"claim", "dropc"}} {
		for _, p := range []payload{gen("json", 200), gen("bytes", 5*MiB)} {
			publish(ctx.T, appA, c.pubsub, c.topic, p, "")
			what := fmt.Sprintf("%s %s", c.topic, p)
			got := rec.await(p.hash(), 2, 30*time.Second)
			var dropped, deadLettered []delivery
			for _, d := range got {
				if d.Route == "drop" {
					dropped = append(dropped, d)
				} else {
					deadLettered = append(deadLettered, d)
				}
			}
			assert.Len(ctx.T, dropped, 1, "%s: dropped", what)
			if !assert.Len(ctx.T, deadLettered, 1, "%s: on the dead-letter topic", what) {
				continue
			}
			if c.pubsub == "claim" && p.size() > inlineMax {
				// daprd republishes the dropped event, and its metadata, so the claim arrives in the
				// event and under a doubled metadata prefix.
				assertClaimed(ctx.T, deadLettered[0], p, what+" (dead-lettered)", false, true)
			} else {
				assertInline(ctx.T, deadLettered[0], p, what+" (dead-lettered)")
			}
		}
	}
	return nil
}

// ttl: daprd drops an event once its ttlInSeconds passes, though the app keeps asking for a retry,
// and the queue is left empty.
func ttl(ctx flow.Context) error {
	for _, p := range []payload{gen("json", 200), gen("bytes", 5*MiB)} {
		start := time.Now()
		publish(ctx.T, appA, "buf", "ttl", p, "metadata.ttlInSeconds=3")
		time.Sleep(12 * time.Second)
		got := rec.of(p.hash())
		assert.NotEmpty(ctx.T, got, "ttl %s: delivered", p)
		for _, d := range got {
			assert.Less(ctx.T, d.At.Sub(start), 5*time.Second, "ttl %s: delivered after it expired", p)
		}
	}
	assert.Zero(ctx.T, drain(ctx.T, "ttl"), "ttl: items left in the queue")
	return nil
}
