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
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// inlineMax is the server's inline delivery limit: a larger payload is delivered as a claim token.
const inlineMax = 4 * MiB

// one waits for exactly one delivery of p.
func one(t *testing.T, p payload, what string) (delivery, bool) {
	t.Helper()
	got := rec.await(p.hash(), 1, 30*time.Second)
	if !assert.Len(t, got, 1, "%s: deliveries", what) || len(got) == 0 {
		return delivery{}, false
	}
	return got[0], true
}

// assertInline checks a delivery carried the whole payload, in the form it was sent.
func assertInline(t *testing.T, d delivery, p payload, what string) {
	t.Helper()
	assert.Equal(t, p.size(), d.PayloadBytes, "%s: payload size", what)
	assert.Equal(t, p.hash(), d.Hash, "%s: payload", what)
	assert.Empty(t, d.Claim, "%s: claim token", what)
	if d.Via != "http" || d.Attrs == nil {
		return
	}
	assert.Equal(t, p.contentType, d.Attrs["datacontenttype"], "%s: datacontenttype", what)
	switch p.form {
	case "text":
		assert.True(t, d.DataIsString, "%s: text in data as a string", what)
	case "bytes":
		assert.True(t, d.HasBase64, "%s: bytes in data_base64", what)
	case "json":
		assert.False(t, d.DataIsString || d.HasBase64, "%s: json in data as JSON", what)
	}
}

// assertClaimed checks a delivery carried a claim, not the payload, in its metadata (unless the
// subscriber gets none) and its CloudEvent (unless it has none of the component's), and that the
// claim redeemed for the payload.
func assertClaimed(t *testing.T, d delivery, p payload, what string, inMetadata, inEvent bool) {
	t.Helper()
	assert.Zero(t, d.PayloadBytes, "%s: payload delivered with a claim", what)
	if !assert.NotEmpty(t, d.Claim, "%s: claim token", what) {
		return
	}
	assert.Equal(t, http.StatusOK, d.FetchStatus, "%s: redeeming the claim", what)
	assert.Equal(t, p.hash(), d.FetchedHash, "%s: the claimed payload (%d bytes, want %d)", what, d.FetchedBytes, p.size())
	assert.Equal(t, p.contentType, d.FetchedType, "%s: the claimed payload's content type", what)
	if inMetadata {
		assert.Equal(t, d.Claim, header(d, "daprmq.claimtoken"), "%s: claim token in metadata", what)
		assert.Equal(t, strconv.Itoa(p.size()), header(d, "daprmq.payloadsize"), "%s: payload size in metadata", what)
		assert.Equal(t, p.contentType, header(d, "daprmq.contenttype"), "%s: content type in metadata", what)
	}
	if inEvent {
		assert.Equal(t, d.Claim, d.Attrs["daprmqclaimtoken"], "%s: claim token in the event", what)
		assert.EqualValues(t, p.size(), d.Attrs["daprmqpayloadsize"], "%s: payload size in the event", what)
		assert.Equal(t, p.contentType, d.Attrs["daprmqcontenttype"], "%s: content type in the event", what)
	}
}

// header returns a delivery's metadata value by its name's ending, whatever prefix daprd gave it.
func header(d delivery, suffix string) string {
	for k, v := range d.Headers {
		if len(k) >= len(suffix) && k[len(k)-len(suffix):] == suffix {
			return v
		}
	}
	return ""
}

// drain takes every item off a DaprMQ queue directly, returning how many there were.
func drain(t *testing.T, queue string) int {
	t.Helper()
	n := 0
	for ; n < 100; n++ {
		resp, err := http.Post(daprMQHTTP+"/queue/"+queue+"/dequeue", "application/json", nil)
		if err != nil {
			t.Errorf("dequeue %s: %v", queue, err)
			return n
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return n
		}
	}
	return n
}
