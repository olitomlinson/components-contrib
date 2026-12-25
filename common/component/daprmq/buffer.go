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
	"errors"
	"fmt"
	"io"

	mq "github.com/olitomlinson/dapr-mq/sdks/go"

	"github.com/dapr/components-contrib/pubsub"
)

// errPayloadTooLarge marks a payload declared over maxBufferedPayloadBytes: it would fail the same
// way on every redelivery, so it is dead-lettered.
var errPayloadTooLarge = errors.New("payload too large to buffer")

// payloadOpener fetches a delivery's offloaded payload by its claim token.
type payloadOpener func(ctx context.Context) (*mq.PayloadStream, error)

// outcome is what happens to a delivery before, or instead of, the handler.
type outcome int

const (
	deliver outcome = iota
	deadLetter
	nack
)

// prepare builds the message for a delivery, reading an offloaded payload into it. A payload
// declared over the limit, or a message that can't be built, is dead-lettered; a fetch that fails or
// overruns the limit is nacked, as a handler failure would be.
func (d *PubSub) prepare(ctx context.Context, sub *subscription, topic, queueID, lockID string, body mq.Body, properties map[string]string, open payloadOpener) (*pubsub.NewMessage, outcome) {
	body, err := buffered(ctx, sub.MaxBufferedPayloadBytes, body, open)
	switch {
	case errors.Is(err, errPayloadTooLarge):
		d.logger.Errorf("daprmq: dead-lettering message %s from %s: %v", lockID, queueID, err)
		return nil, deadLetter
	case err != nil:
		d.logger.Warnf("daprmq: returning message %s to %s: %v", lockID, queueID, err)
		return nil, nack
	}
	msg, err := toMessage(body, topic, properties)
	if err != nil {
		d.logger.Errorf("daprmq: dead-lettering undecodable message %s from %s: %v", lockID, queueID, err)
		return nil, deadLetter
	}
	return msg, deliver
}

// buffered is the body with its payload inline: as delivered, or read by its claim token in the form
// it was sent. The declared size is checked first, and the read stops past limit, since the declared
// size is a hint.
func buffered(ctx context.Context, limit int64, body mq.Body, open payloadOpener) (mq.Body, error) {
	if body.ObjectClaimToken == "" {
		return body, nil
	}
	if body.PayloadSize > limit {
		return body, fmt.Errorf("%w: %d bytes, over maxBufferedPayloadBytes (%d)", errPayloadTooLarge, body.PayloadSize, limit)
	}
	stream, err := open(ctx)
	if err != nil {
		return body, fmt.Errorf("fetching the payload: %w", err)
	}
	defer stream.Close()
	content, err := io.ReadAll(io.LimitReader(stream.Body, limit+1))
	if err != nil {
		return body, fmt.Errorf("reading the payload: %w", err)
	}
	if int64(len(content)) > limit {
		return body, fmt.Errorf("the payload ran past maxBufferedPayloadBytes (%d), over its declared %d bytes", limit, body.PayloadSize)
	}

	inline := mq.Body{ContentType: body.ContentType}
	if body.PayloadIsText {
		inline.Text = string(content)
	} else {
		inline.Bytes = content
	}
	return inline, nil
}
