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
	"sync"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/dapr/components-contrib/tests/certification/flow"
	"github.com/dapr/components-contrib/tests/certification/flow/sidecar"
	"github.com/dapr/dapr/pkg/config/protocol"
)

// ordering: with concurrencyMode single, small and large messages arrive in the order published.
func ordering(ctx flow.Context) error {
	var ps []payload
	for i := 0; i < 20; i++ {
		n := 1 * KiB
		if i%2 == 1 {
			n = 5 * MiB
		}
		p := gen("bytes", n)
		publish(ctx.T, appA, "buf", "order", p, "")
		ps = append(ps, p)
	}
	rec.await(ps[len(ps)-1].hash(), 1, 60*time.Second)
	position := map[string]int{}
	for i, d := range rec.all() {
		if _, ok := position[d.Hash]; !ok {
			position[d.Hash] = i
		}
	}
	for i := 1; i < len(ps); i++ {
		a, okA := position[ps[i-1].hash()]
		b, okB := position[ps[i].hash()]
		assert.True(ctx.T, okA && okB && a < b, "message %d arrived before message %d", i, i-1)
	}
	return nil
}

// load: 300 messages, 30 of them 5 MiB, published concurrently, are each delivered exactly once.
func load(ctx flow.Context) error {
	var ps []payload
	for i := 0; i < 300; i++ {
		if i%10 == 0 {
			ps = append(ps, gen("bytes", 5*MiB))
		} else {
			ps = append(ps, gen("json", 2*KiB))
		}
	}
	work := make(chan payload)
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range work {
				publish(ctx.T, appA, "buf", "load", p, "")
			}
		}()
	}
	for _, p := range ps {
		work <- p
	}
	close(work)
	wg.Wait()

	end := time.Now().Add(2 * time.Minute)
	for {
		missing := 0
		for _, p := range ps {
			if len(rec.of(p.hash())) == 0 {
				missing++
			}
		}
		if missing == 0 || time.Now().After(end) {
			assert.Zero(ctx.T, missing, "load: never delivered")
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	time.Sleep(time.Second)
	for _, p := range ps {
		assert.Len(ctx.T, rec.of(p.hash()), 1, "load: deliveries of %s", p)
	}
	return nil
}

// restart: stopping a sidecar while its messages are being handled loses none. The subscription's
// lockTTL is 5s and its handler takes 3s, so a message whose handling the stop cut short is
// redelivered, whole, once the sidecar is back; one that was settled stays settled.
func restart(ctx flow.Context) error {
	var ps []payload
	for i := 0; i < 6; i++ {
		p := gen("bytes", 5*MiB)
		publish(ctx.T, appA, "buf", "crash", p, "")
		ps = append(ps, p)
	}
	for _, p := range ps {
		rec.await(p.hash(), 1, 10*time.Second)
	}
	if err := sidecar.Stop(appA.id)(ctx); err != nil {
		return err
	}
	time.Sleep(2 * time.Second)
	if err := sidecar.Start(appA.id, sidecarOptions(appA, protocol.HTTPProtocol)...)(ctx); err != nil {
		return err
	}
	time.Sleep(20 * time.Second)
	for _, p := range ps {
		got := rec.of(p.hash())
		assert.NotEmpty(ctx.T, got, "restart %s: never delivered", p)
		for _, d := range got {
			assertInline(ctx.T, d, p, "restart "+p.String())
		}
	}
	assert.Zero(ctx.T, drain(ctx.T, "crash"), "restart: items left in the queue")
	return nil
}
