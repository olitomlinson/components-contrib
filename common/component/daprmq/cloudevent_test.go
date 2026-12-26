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
	"fmt"
	"strings"
	"testing"

	mq "github.com/olitomlinson/dapr-mq/sdks/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/kit/ptr"
)

const ceAttrs = `"specversion":"1.0","id":"7f3c","type":"com.dapr.event.sent","source":"checkout",` +
	`"time":"2026-12-23T10:00:00Z","traceparent":"00-4bf9-01","tracestate":"","topic":"orders","pubsubname":"daprmq"`

var ceProps = map[string]string{
	"ce_specversion": "1.0", "ce_id": "7f3c", "ce_type": "com.dapr.event.sent", "ce_source": "checkout",
	"ce_time": "2026-12-23T10:00:00Z", "ce_traceparent": "00-4bf9-01", "ce_tracestate": "",
	"ce_topic": "orders", "ce_pubsubname": "daprmq",
}

func cloudEvent(dataContentType, dataField string) []byte {
	return []byte(`{` + ceAttrs + `,"datacontenttype":"` + dataContentType + `",` + dataField + `}`)
}

func withProps(extra map[string]string) map[string]string {
	props := map[string]string{}
	for k, v := range ceProps {
		props[k] = v
	}
	for k, v := range extra {
		props[k] = v
	}
	return props
}

var ceContentType = ptr.Of("application/cloudevents+json")

// The publish matrix: rows 1-3 are binary mode, 4 structured, 5 raw.
func TestPublishMatrix(t *testing.T) {
	structured := []byte(`{` + ceAttrs + `,"count":7,"datacontenttype":"application/json","data":{"a":1}}`)
	mismatch := cloudEvent("text/plain", `"data":{"a":1}`)
	noData := []byte(`{` + ceAttrs + `}`)

	for name, tc := range map[string]struct {
		data        []byte
		contentType *string
		md          map[string]string
		want        mq.EnqueueItem
	}{
		"1 JSON data": {
			data: cloudEvent("application/json", `"data":{"orderId":42}`), contentType: ceContentType, md: map[string]string{"tenant": "acme"},
			want: mq.EnqueueItem{Text: `{"orderId":42}`, ContentType: "application/json", ApplicationProperties: withProps(map[string]string{"tenant": "acme"})},
		},
		"1 +json data": {
			data: cloudEvent("application/vnd.order+json", `"data":[1,2]`), contentType: ceContentType,
			want: mq.EnqueueItem{Text: `[1,2]`, ContentType: "application/vnd.order+json", ApplicationProperties: ceProps},
		},
		"2 text data": {
			data: cloudEvent("text/plain", `"data":"hello"`), contentType: ceContentType,
			want: mq.EnqueueItem{Text: "hello", ContentType: "text/plain", ApplicationProperties: ceProps},
		},
		"3 data_base64": {
			data: cloudEvent("application/octet-stream", `"data_base64":"AAEC"`), contentType: ceContentType,
			want: mq.EnqueueItem{Bytes: []byte{0, 1, 2}, ContentType: "application/octet-stream", ApplicationProperties: ceProps},
		},
		"4 a non-string extension": {
			data: structured, contentType: ceContentType, md: map[string]string{"tenant": "acme"},
			want: mq.EnqueueItem{Text: string(structured), ContentType: "application/cloudevents+json", ApplicationProperties: map[string]string{"tenant": "acme"}},
		},
		"4 data that isn't its content type": {
			data: mismatch, contentType: ceContentType,
			want: mq.EnqueueItem{Text: string(mismatch), ContentType: "application/cloudevents+json"},
		},
		"4 no data": {
			data: noData, contentType: ceContentType,
			want: mq.EnqueueItem{Text: string(noData), ContentType: "application/cloudevents+json"},
		},
		"5 raw JSON": {
			data: []byte(`{"a":1}`), md: map[string]string{"rawPayload": "true"},
			want: mq.EnqueueItem{Text: `{"a":1}`, ContentType: "application/json", ApplicationProperties: map[string]string{"rawPayload": "true"}},
		},
		"5 raw bytes": {
			data: []byte{0xff, 0x00}, md: map[string]string{"rawPayload": "true"},
			want: mq.EnqueueItem{Bytes: []byte{0xff, 0x00}, ContentType: "application/octet-stream", ApplicationProperties: map[string]string{"rawPayload": "true"}},
		},
		"5 not a CloudEvent": {
			data: []byte(`{"a":1}`), contentType: ptr.Of("application/json"),
			want: mq.EnqueueItem{Text: `{"a":1}`, ContentType: "application/json"},
		},
		"5 raw with its content type": {
			data: []byte("hi"), contentType: ptr.Of("text/plain"), md: map[string]string{"rawPayload": "true"},
			want: mq.EnqueueItem{Bytes: []byte("hi"), ContentType: "text/plain", ApplicationProperties: map[string]string{"rawPayload": "true"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			item, err := enqueueItem(tc.data, tc.contentType, tc.md)
			require.NoError(t, err)
			assert.Equal(t, tc.want, item)
		})
	}
}

func TestPublishReplacesACePublishMetadataKeyWithTheAttribute(t *testing.T) {
	item, err := enqueueItem(cloudEvent("application/json", `"data":1`), ceContentType,
		map[string]string{"ce_id": "from-metadata", "CE_Type": "from-metadata", "ce_custom": "kept"})
	require.NoError(t, err)

	assert.Equal(t, withProps(map[string]string{"ce_custom": "kept"}), item.ApplicationProperties)
}

func TestPublishFallsBackToStructuredModeWhenThePropertiesWouldNotFit(t *testing.T) {
	var ext strings.Builder
	for i := range 60 {
		fmt.Fprintf(&ext, `,"ext%d":"v"`, i)
	}
	event := []byte(`{` + ceAttrs + ext.String() + `,"datacontenttype":"application/json","data":1}`)

	item, err := enqueueItem(event, ceContentType, nil)
	require.NoError(t, err)

	assert.Equal(t, "application/cloudevents+json", item.ContentType)
	assert.Equal(t, string(event), item.Text)
}

// A binary-mode item is rebuilt into the CloudEvent that was published.
func TestDeliveryRebuildsTheCloudEventOfABinaryModeItem(t *testing.T) {
	for name, event := range map[string][]byte{
		"1 JSON data":   cloudEvent("application/json", `"data":{"orderId":42}`),
		"2 text data":   cloudEvent("text/plain", `"data":"hello"`),
		"3 data_base64": cloudEvent("application/octet-stream", `"data_base64":"AAEC"`),
	} {
		t.Run(name, func(t *testing.T) {
			item, err := enqueueItem(event, ceContentType, map[string]string{"tenant": "acme"})
			require.NoError(t, err)

			msg, err := toMessage(deliveredBody(item), "orders", item.ApplicationProperties)
			require.NoError(t, err)

			assert.JSONEq(t, string(event), string(msg.Data))
			assert.Equal(t, "application/cloudevents+json", *msg.ContentType)
			assert.Equal(t, "orders", msg.Topic)
			assert.Equal(t, map[string]string{"metadata.tenant": "acme"}, msg.Metadata, "no ce_ key reaches the metadata")
		})
	}
}

func TestDeliveryGivesAStructuredModeItemAsIs(t *testing.T) {
	event := `{` + ceAttrs + `,"count":7,"datacontenttype":"application/json","data":{"a":1}}`

	msg, err := toMessage(mq.Body{Text: event, ContentType: "application/cloudevents+json"}, "orders", nil)
	require.NoError(t, err)

	assert.Equal(t, event, string(msg.Data))
	assert.Equal(t, "application/cloudevents+json", *msg.ContentType)
}

func TestDeliveryGivesAnyOtherItemRawWithItsContentType(t *testing.T) {
	for name, body := range map[string]mq.Body{
		"text":  {Text: "hello", ContentType: "text/plain"},
		"bytes": {Bytes: []byte{0xff, 0x00}, ContentType: "image/png"},
	} {
		t.Run(name, func(t *testing.T) {
			msg, err := toMessage(body, "orders", map[string]string{"tenant": "acme"})
			require.NoError(t, err)

			assert.Equal(t, body.Payload(), msg.Data)
			assert.Equal(t, body.ContentType, *msg.ContentType)
			assert.Equal(t, map[string]string{"metadata.tenant": "acme"}, msg.Metadata)
		})
	}
}

func TestDeliveryRebuildsACloudEventFromAnSDKItemWithCeProperties(t *testing.T) {
	props := map[string]string{"ce_specversion": "1.0", "ce_id": "1", "ce_type": "order.created", "ce_source": "shop"}

	msg, err := toMessage(mq.Body{Bytes: []byte{1, 2}, ContentType: "image/png"}, "orders", props)
	require.NoError(t, err)

	assert.JSONEq(t, `{"specversion":"1.0","id":"1","type":"order.created","source":"shop","datacontenttype":"image/png","data_base64":"AQI="}`, string(msg.Data))
	assert.Nil(t, msg.Metadata)
}

func TestDeliveryRejectsABinaryModeItemWhoseJSONDataIsInvalid(t *testing.T) {
	_, err := toMessage(mq.Body{Text: "not json", ContentType: "application/json"}, "orders", ceProps)

	require.Error(t, err)
}

// deliveredBody is how the server delivers an enqueued item inline: in the form it was sent.
func deliveredBody(item mq.EnqueueItem) mq.Body {
	return mq.Body{Text: item.Text, Bytes: item.Bytes, ContentType: item.ContentType}
}
