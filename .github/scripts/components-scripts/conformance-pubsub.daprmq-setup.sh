#!/bin/sh

# Starts DaprMQ for the conformance tests, from the same compose file as the certification tests
# (HTTP on localhost:15000, gRPC on localhost:15001), and waits until it can serve queue operations.

set -e

docker compose -f tests/certification/pubsub/daprmq/docker-compose.yml -p daprmq up -d

for i in $(seq 1 90); do
    if curl -sf -o /dev/null http://localhost:15000/health/operations; then
        echo "DaprMQ is ready"
        exit 0
    fi
    sleep 2
done

echo "DaprMQ did not become ready" >&2
docker compose -f tests/certification/pubsub/daprmq/docker-compose.yml -p daprmq logs --tail 100
exit 1
