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
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/dapr/components-contrib/tests/certification/flow"
	rtv1pb "github.com/dapr/dapr/pkg/proto/runtime/v1"
)

// The routes of the HTTP app, each answering as its name says: /ok succeeds, /retry-once asks for a
// retry the first time, /fail-once fails with a 500 the first time, /drop drops, /retry-always
// always asks for a retry, /slow takes 3 seconds, and /bulk takes a bulk delivery.
var routes = []string{"ok", "retry-once", "fail-once", "drop", "retry-always", "slow"}

func headersOf(h http.Header) map[string]string {
	out := map[string]string{}
	for k, v := range h {
		if lk := strings.ToLower(k); strings.Contains(lk, "daprmq") || strings.HasPrefix(lk, "metadata.") {
			out[lk] = v[0]
		}
	}
	return out
}

func handle(app, route string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		d := delivery{App: app, Via: "http", Route: route, ContentType: r.Header.Get("Content-Type"), Headers: headersOf(r.Header)}
		describeEvent(&d, body)
		d.Claim = claimOf(d.Headers, d.Attrs)
		redeem(&d)
		d = rec.add(d)

		status := `{"status":"SUCCESS"}`
		switch {
		case route == "retry-once" && d.Attempt == 1, route == "retry-always":
			status = `{"status":"RETRY"}`
		case route == "fail-once" && d.Attempt == 1:
			w.WriteHeader(http.StatusInternalServerError)
			return
		case route == "drop":
			status = `{"status":"DROP"}`
		case route == "slow":
			time.Sleep(3 * time.Second)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(status))
	}
}

// bulk records each entry of a bulk delivery and succeeds them all.
func bulk(app string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Entries []struct {
				EntryID     string            `json:"entryId"`
				Event       json.RawMessage   `json:"event"`
				ContentType string            `json:"contentType"`
				Metadata    map[string]string `json:"metadata"`
			} `json:"entries"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		statuses := []map[string]string{}
		for _, e := range req.Entries {
			event := []byte(e.Event)
			var s string
			if json.Unmarshal(event, &s) == nil {
				event = []byte(s)
			}
			d := delivery{App: app, Via: "http", Route: "bulk", ContentType: e.ContentType, Headers: map[string]string{}}
			for k, v := range e.Metadata {
				d.Headers[strings.ToLower(k)] = v
			}
			describeEvent(&d, event)
			rec.add(d)
			statuses = append(statuses, map[string]string{"entryId": e.EntryID, "status": "SUCCESS"})
		}
		json.NewEncoder(w).Encode(map[string]any{"statuses": statuses})
	}
}

// httpApp is the step that serves the HTTP app on port; its subscriptions are declarative.
func httpApp(app string, port string) (string, flow.Runnable, flow.Runnable) {
	srv := &http.Server{Addr: ":" + port, ReadHeaderTimeout: 10 * time.Second}
	mux := http.NewServeMux()
	for _, route := range routes {
		mux.HandleFunc("/"+route, handle(app, route))
	}
	mux.HandleFunc("/bulk", bulk(app))
	mux.HandleFunc("/dapr/subscribe", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("[]")) })
	srv.Handler = mux
	return "start " + app, func(ctx flow.Context) error {
			lis, err := net.Listen("tcp", srv.Addr)
			if err != nil {
				return err
			}
			go srv.Serve(lis)
			return nil
		}, func(ctx flow.Context) error {
			return srv.Close()
		}
}

func recordEvent(app, via string, ev *rtv1pb.TopicEventRequest, md metadata.MD) {
	d := delivery{App: app, Via: via, Route: ev.GetPath(), ContentType: ev.GetDataContentType(), Headers: map[string]string{},
		PayloadBytes: len(ev.GetData()), Hash: hash(ev.GetData())}
	if ext := ev.GetExtensions(); ext != nil {
		d.Attrs = ext.AsMap()
	}
	for k, v := range md {
		if strings.Contains(k, "daprmq") {
			d.Headers[k] = v[0]
		}
	}
	d.Claim = claimOf(d.Headers, d.Attrs)
	redeem(&d)
	rec.add(d)
}

type grpcCallback struct {
	rtv1pb.UnimplementedAppCallbackServer
	app string
}

func (grpcCallback) ListTopicSubscriptions(context.Context, *emptypb.Empty) (*rtv1pb.ListTopicSubscriptionsResponse, error) {
	return &rtv1pb.ListTopicSubscriptionsResponse{}, nil
}

func (g grpcCallback) OnTopicEvent(ctx context.Context, ev *rtv1pb.TopicEventRequest) (*rtv1pb.TopicEventResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	recordEvent(g.app, "grpc", ev, md)
	return &rtv1pb.TopicEventResponse{}, nil
}

// grpcApp is the step that serves a gRPC app on port; its subscriptions are declarative.
func grpcApp(app string, port string) (string, flow.Runnable, flow.Runnable) {
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(64 << 20))
	rtv1pb.RegisterAppCallbackServer(srv, grpcCallback{app: app})
	return "start " + app, func(ctx flow.Context) error {
			lis, err := net.Listen("tcp", ":"+port)
			if err != nil {
				return err
			}
			go srv.Serve(lis)
			return nil
		}, func(ctx flow.Context) error {
			srv.Stop()
			return nil
		}
}

// streamingSubscriber is the step that subscribes to a topic over a sidecar's streaming
// subscription API, recording and succeeding every event, until the flow ends.
func streamingSubscriber(app, daprGRPC, pubsubName, topic string) (string, flow.Runnable, flow.Runnable) {
	var conn *grpc.ClientConn
	return "stream " + pubsubName + "/" + topic, func(ctx flow.Context) error {
			var err error
			conn, err = grpc.NewClient("localhost:"+daprGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
			if err != nil {
				return err
			}
			stream, err := rtv1pb.NewDaprClient(conn).SubscribeTopicEventsAlpha1(context.Background())
			if err != nil {
				return err
			}
			if err := stream.Send(&rtv1pb.SubscribeTopicEventsRequestAlpha1{SubscribeTopicEventsRequestType: &rtv1pb.SubscribeTopicEventsRequestAlpha1_InitialRequest{
				InitialRequest: &rtv1pb.SubscribeTopicEventsRequestInitialAlpha1{PubsubName: pubsubName, Topic: topic},
			}}); err != nil {
				return err
			}
			if _, err := stream.Recv(); err != nil { // the initial response
				return err
			}
			go func() {
				for {
					resp, err := stream.Recv()
					if err != nil {
						return
					}
					ev := resp.GetEventMessage()
					if ev == nil {
						continue
					}
					recordEvent(app, "stream", ev, nil)
					stream.Send(&rtv1pb.SubscribeTopicEventsRequestAlpha1{SubscribeTopicEventsRequestType: &rtv1pb.SubscribeTopicEventsRequestAlpha1_EventProcessed{
						EventProcessed: &rtv1pb.SubscribeTopicEventsRequestProcessedAlpha1{Id: ev.GetId(), Status: &rtv1pb.TopicEventResponse{}},
					}})
				}
			}()
			return nil
		}, func(ctx flow.Context) error {
			return conn.Close()
		}
}
