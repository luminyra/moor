#!/bin/sh
# Run the NATS locator suite against a disposable NATS server in Docker.
set -eu
cd "$(dirname "$0")/.."
container=
trap 'if [ -n "$container" ]; then docker rm -fv "$container" >/dev/null; fi' EXIT
container=$(docker run -d --rm -p 127.0.0.1::4222 -p 127.0.0.1::8222 nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6 -js -m 8222)
host=$(docker port "$container" 4222/tcp)
monitor=$(docker port "$container" 8222/tcp)
export NATS_URL="nats://$host"
curl -fsS --retry 30 --retry-delay 1 --retry-connrefused "http://$monitor/healthz" >/dev/null
(cd nats && ${GO:-go} test -count=1 -tags=integration -run=TestIntegration ./...)
