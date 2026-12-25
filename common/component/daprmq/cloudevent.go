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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"strconv"
	"strings"
	"time"

	mq "github.com/olitomlinson/dapr-mq/sdks/go"

	contribMetadata "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
)

const (
	// cePrefix marks a CloudEvent attribute carried as an application property (binary mode).
	cePrefix              = "ce_"
	ceSpecVersion         = cePrefix + "specversion"
	cloudEventContentType = "application/cloudevents+json"
	jsonContentType       = "application/json"
	octetStreamType       = "application/octet-stream"
	// The server's default application property limits: a binary-mode event must fit them.
	maxProperties     = 64
	maxPropertyBytes  = 64 * 1024
	dataAttribute     = "data"
	dataBase64Attr    = "data_base64"
	dataContentTypeCE = "datacontenttype"
)

// enqueueItem turns a publish into a DaprMQ item. A CloudEvent is published in binary mode when it
// can be (its data is the item, its other attributes ce_* properties), otherwise whole in structured
// mode; a raw payload, or anything that isn't a CloudEvent, is the item as is. See proposals/open/pubsub-component-large-payloads.md.
func enqueueItem(data []byte, contentType *string, md map[string]string) (mq.EnqueueItem, error) {
	raw, err := contribMetadata.IsRawPayload(md)
	if err != nil {
		return mq.EnqueueItem{}, fmt.Errorf("daprmq: %w", err)
	}
	properties := applicationProperties(md)
	var item mq.EnqueueItem
	switch {
	case raw || !isCloudEvent(data):
		item = rawItem(data, contentType)
	default:
		var ok bool
		if item, ok = binaryModeItem(data, properties); !ok {
			item = mq.EnqueueItem{Text: string(data), ContentType: cloudEventContentType}
		}
	}
	if item.ApplicationProperties == nil {
		item.ApplicationProperties = properties
	}

	if p, ok := md[priorityKey]; ok {
		priority, err := strconv.Atoi(p)
		if err != nil || priority < 0 {
			return item, fmt.Errorf("daprmq: invalid %s metadata %q: must be a non-negative integer", priorityKey, p)
		}
		item.Priority = &priority
	}
	if s, ok := md[deliverAtKey]; ok {
		deliverAt, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return item, fmt.Errorf("daprmq: invalid %s metadata %q: must be an RFC 3339 time", deliverAtKey, s)
		}
		item.DeliverAt = deliverAt
	}
	return item, nil
}

// isCloudEvent reports whether data is a JSON object with a specversion, as the runtime publishes.
func isCloudEvent(data []byte) bool {
	var event struct {
		SpecVersion json.RawMessage `json:"specversion"`
	}
	return json.Unmarshal(data, &event) == nil && event.SpecVersion != nil
}

// rawItem is a raw payload: text when it is valid JSON, otherwise bytes.
func rawItem(data []byte, contentType *string) mq.EnqueueItem {
	isJSON := json.Valid(data)
	item := mq.EnqueueItem{ContentType: octetStreamType}
	if isJSON {
		item.Text, item.ContentType = string(data), jsonContentType
	} else {
		item.Bytes = data
	}
	if contentType != nil && *contentType != "" {
		item.ContentType = *contentType
	}
	return item
}

// binaryModeItem is the CloudEvent in binary mode, with properties beside its attributes, or false
// when the event doesn't qualify: it must have data or data_base64 (a string, unless its content
// type is JSON), only string attributes, and fit the server's property limits.
func binaryModeItem(data []byte, properties map[string]string) (mq.EnqueueItem, bool) {
	var event map[string]json.RawMessage
	if json.Unmarshal(data, &event) != nil {
		return mq.EnqueueItem{}, false
	}
	attrs := map[string]string{}
	for name, value := range event {
		if name == dataAttribute || name == dataBase64Attr {
			continue
		}
		var s string
		if json.Unmarshal(value, &s) != nil {
			return mq.EnqueueItem{}, false
		}
		attrs[name] = s
	}
	if _, ok := attrs["specversion"]; !ok {
		return mq.EnqueueItem{}, false
	}

	item := mq.EnqueueItem{ContentType: attrs[dataContentTypeCE]}
	if item.ContentType == "" {
		item.ContentType = jsonContentType
	}
	delete(attrs, dataContentTypeCE)
	body, hasData := event[dataAttribute]
	encoded, hasBase64 := event[dataBase64Attr]
	switch {
	case hasData == hasBase64:
		return mq.EnqueueItem{}, false
	case hasBase64:
		var s string
		if json.Unmarshal(encoded, &s) != nil {
			return mq.EnqueueItem{}, false
		}
		bytes, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return mq.EnqueueItem{}, false
		}
		item.Bytes = bytes
	case isJSON(item.ContentType):
		item.Text = string(body)
	default:
		if json.Unmarshal(body, &item.Text) != nil {
			return mq.EnqueueItem{}, false
		}
	}

	// A ce_* publish metadata key gives way to the attribute (keys are case-insensitive).
	merged := map[string]string{}
	for k, v := range properties {
		if _, clash := attrs[strings.TrimPrefix(strings.ToLower(k), cePrefix)]; clash && hasCEPrefix(k) {
			continue
		}
		merged[k] = v
	}
	size := 0
	for name, value := range attrs {
		merged[cePrefix+name] = value
	}
	for k, v := range merged {
		size += len(k) + len(v)
	}
	if len(merged) > maxProperties || size > maxPropertyBytes {
		return mq.EnqueueItem{}, false
	}
	item.ApplicationProperties = merged
	return item, true
}

// toMessage builds the message a subscriber gets from an inline payload: the CloudEvent rebuilt from
// a binary-mode item's ce_* properties, or the payload with its content type.
func toMessage(body mq.Body, topic string, properties map[string]string) (*pubsub.NewMessage, error) {
	if body.Text == "" && body.Bytes == nil {
		return nil, errors.New("the item has no inline payload")
	}
	msg := &pubsub.NewMessage{Topic: topic, Data: body.Payload(), Metadata: deliveryMetadata(properties)}
	contentType := body.ContentType
	if _, binaryMode := properties[ceSpecVersion]; binaryMode {
		event, err := rebuildCloudEvent(body, properties)
		if err != nil {
			return nil, err
		}
		msg.Data, contentType = event, cloudEventContentType
	}
	msg.ContentType = &contentType
	return msg, nil
}

// ceAttributes is a binary-mode item's CloudEvent without its data: its ce_* properties, and the
// item's content type as datacontenttype.
func ceAttributes(contentType string, properties map[string]string) map[string]any {
	event := map[string]any{dataContentTypeCE: contentType}
	for k, v := range properties {
		if hasCEPrefix(k) {
			event[strings.ToLower(k[len(cePrefix):])] = v
		}
	}
	return event
}

func rebuildCloudEvent(body mq.Body, properties map[string]string) ([]byte, error) {
	event := ceAttributes(body.ContentType, properties)
	switch {
	case body.Bytes != nil:
		event[dataBase64Attr] = base64.StdEncoding.EncodeToString(body.Bytes)
	case isJSON(body.ContentType):
		if !json.Valid([]byte(body.Text)) {
			return nil, fmt.Errorf("the payload is not the JSON its content type %q says", body.ContentType)
		}
		event[dataAttribute] = json.RawMessage(body.Text)
	default:
		event[dataAttribute] = body.Text
	}
	return json.Marshal(event)
}

func hasCEPrefix(key string) bool {
	return len(key) > len(cePrefix) && strings.EqualFold(key[:len(cePrefix)], cePrefix)
}

// isCloudEventType reports whether a media type marks a structured-mode CloudEvent.
func isCloudEventType(contentType string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && mediaType == cloudEventContentType
}

// isJSON reports whether a media type is JSON: application/json or a +json suffix.
func isJSON(contentType string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return mediaType == jsonContentType || strings.HasSuffix(mediaType, "+json")
}
