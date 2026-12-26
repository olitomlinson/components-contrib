# DaprMQ pub/sub certification

Certifies `pubsub.daprmq.queues` and `pubsub.daprmq.topics` through real Dapr sidecars, embedded in
the test process, against a DaprMQ server in Docker.

## Running

The DaprMQ server is the released image `ghcr.io/olitomlinson/daprmq:0.0.0-alpha.10`. To test
another build, name it in `DAPRMQ_API_IMAGE`; dapr-mq's `./build-and-test.sh --skip-tests` builds
one tagged `daprmq-api:test`. From `tests/certification`:

```sh
go test -v -count=1 -timeout 30m ./pubsub/daprmq/
```

It takes about three minutes. Ports 15000 and 15001 (DaprMQ), 3601–3603, 50061–50063 and
6001–6003 must be free.

## What runs

- `docker-compose.yml`: Postgres, Azurite as the Binary Store that offloaded payloads go to, Dapr
  placement and scheduler, and the DaprMQ API with its own sidecar (components in `server/`).
- Three sidecars with the components and subscriptions in `resources/`: `appa` and `appb` serve
  HTTP apps, `appg` a gRPC app. Two streaming subscriptions are opened on `appb`'s sidecar.

The apps record every delivery by the hash of its payload, and redeem any claim token they get, as
an app must before its handler returns. The cases check what arrived against what was published.

## Cases

| Step | Checks |
|---|---|
| sizes and forms | 1 KiB to 5 MiB of JSON, text and bytes, either side of the 64 KiB offload threshold and the 4 MiB inline delivery limit, arrive whole and in the form sent, in stream and poll receive modes. |
| claimToken mode | Up to 4 MiB arrives inline; above it a claim, in the metadata and the CloudEvent, redeems for exactly what was published. |
| maxBufferedPayloadBytes | The default (16 MiB) buffers a 6 MiB offloaded payload and dead-letters a larger one. |
| retried deliveries | A delivery refused with RETRY or a 500 comes again, whole, in both payload modes. |
| dropped to a dead-letter topic | A dropped event reaches the dead-letter topic with its payload, or its claim. |
| ttl | daprd drops an event past its `ttlInSeconds`. |
| bulk subscribe, bulk publish | Large entries among small ones. |
| the app's own CloudEvents | Attributes and extensions survive, buffered or as a claim. |
| raw payloads | A raw publish reaches CloudEvent and `rawPayload` subscriptions. |
| topic fan-out | Two apps each get every event; a shared blob's claim redeems after both settle. |
| gRPC app | Payloads whole; claims in gRPC metadata and extensions. |
| streaming subscription | Payloads whole; claims in the event's extensions, as daprd gives a streaming subscription no metadata. |
| ordering | With `concurrencyMode: single`, mixed 1 KiB and 5 MiB messages arrive in publish order. |
| load | 300 messages, 30 of them 5 MiB, each delivered exactly once. |
| sidecar restart | Stopping a sidecar mid-delivery loses nothing; interrupted messages come again whole. |
