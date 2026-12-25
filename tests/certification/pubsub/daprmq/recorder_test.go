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
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// delivery is one event an app received, with its payload identified by hash.
type delivery struct {
	App, Via, Route, ContentType string
	// The CloudEvent's attributes (HTTP) or extensions (gRPC and streaming), without its data.
	Attrs map[string]any
	// The delivery's daprmq and metadata.* headers (HTTP) or gRPC metadata, by lowercase name.
	Headers map[string]string
	// The payload as delivered: its size and hash, and in which CloudEvent field it came.
	PayloadBytes            int
	Hash                    string
	DataIsString, HasBase64 bool
	// A claim the app redeemed, and what it got.
	Claim                     string
	FetchStatus, FetchedBytes int
	FetchedHash, FetchedType  string
	Attempt                   int
	At                        time.Time
}

func hash(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:8]) }

// recorder holds every delivery the test apps receive. The apps run in the test process.
type recorder struct {
	mu         sync.Mutex
	deliveries []delivery
	attempts   map[string]int
}

var rec = &recorder{attempts: map[string]int{}}

func (r *recorder) add(d delivery) delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := d.App + d.Route + d.Hash + d.FetchedHash
	r.attempts[key]++
	d.Attempt, d.At = r.attempts[key], time.Now()
	r.deliveries = append(r.deliveries, d)
	return d
}

// of returns the deliveries whose payload, delivered or fetched, hashes to h.
func (r *recorder) of(h string) []delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []delivery
	for _, d := range r.deliveries {
		if d.Hash == h || d.FetchedHash == h {
			out = append(out, d)
		}
	}
	return out
}

func (r *recorder) all() []delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]delivery(nil), r.deliveries...)
}

// await waits up to timeout for n deliveries of h, then a moment longer for any extra.
func (r *recorder) await(h string, n int, timeout time.Duration) []delivery {
	end := time.Now().Add(timeout)
	for len(r.of(h)) < n && time.Now().Before(end) {
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	return r.of(h)
}

// claimOf returns a delivery's claim token, from its metadata or else its CloudEvent.
func claimOf(headers map[string]string, attrs map[string]any) string {
	for k, v := range headers {
		if strings.HasSuffix(k, "daprmq.claimtoken") {
			return v
		}
	}
	tok, _ := attrs["daprmqclaimtoken"].(string)
	return tok
}

// redeem fetches a claim's payload from DaprMQ, as an app does before its handler returns.
func redeem(d *delivery) {
	if d.Claim == "" {
		return
	}
	resp, err := http.Get(daprMQHTTP + "/object/" + url.PathEscape(d.Claim))
	if err != nil {
		d.FetchStatus = -1
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	d.FetchStatus, d.FetchedBytes, d.FetchedHash, d.FetchedType = resp.StatusCode, len(b), hash(b), resp.Header.Get("Content-Type")
}

// describeEvent fills in a delivery from a CloudEvent body, or from a body that isn't one.
func describeEvent(d *delivery, body []byte) {
	var ce map[string]any
	if json.Unmarshal(body, &ce) != nil || ce["specversion"] == nil {
		d.PayloadBytes, d.Hash = len(body), hash(body)
		return
	}
	d.Attrs = map[string]any{}
	for k, v := range ce {
		if k != "data" && k != "data_base64" {
			d.Attrs[k] = v
		}
	}
	var payload []byte
	switch {
	case ce["data_base64"] != nil:
		s, _ := ce["data_base64"].(string)
		payload, _ = base64.StdEncoding.DecodeString(s)
		d.HasBase64 = true
	case ce["data"] != nil:
		if s, ok := ce["data"].(string); ok {
			payload, d.DataIsString = []byte(s), true
		} else {
			payload, _ = json.Marshal(ce["data"])
		}
	default:
		return
	}
	d.PayloadBytes, d.Hash = len(payload), hash(payload)
}
