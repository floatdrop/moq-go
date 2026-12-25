# relay

A single-instance MOQT relay (draft-ietf-moq-transport-22).

One UDP port serves both transport mappings: raw QUIC for clients dialing
`moqt://host:port`, and WebTransport (HTTP/3) at `-webtransport-path` for
browsers and anything dialing the `https://host:port/path` form of the same URI
(§6.2.1). Both are QUIC over UDP — the `https` scheme names an HTTP origin, not
a TCP transport — and the listener picks per connection from the negotiated
ALPN, so there is no transport to select.

Accepts publisher and subscriber sessions, routes objects between them via the
track registry, and caches recent objects per track for late-joining subscribers.
No authentication — suitable for local development and testing.

## Usage

```
relay [-addr host:port] [-cert file] [-key file] [-webtransport-path /moq]
      [-health-addr host:port] [-health-path /healthz] [-pprof-addr host:port]
```

| Flag | Default | Description |
|------|---------|-------------|
| `-addr` | `0.0.0.0:4433` | UDP address to listen on |
| `-cert` | — | PEM certificate file. If omitted, an ephemeral self-signed cert is generated. |
| `-key` | — | PEM private key file. Required when `-cert` is set. |
| `-webtransport-path` | `/moq` | HTTP/3 path browsers use for the WebTransport CONNECT. Raw QUIC ignores it. |
| `-udp-send-writers` | `1` | Linux only: Go handles of the UDP socket that sends are spread over (`1`–`16`; `0` also means one). See [Parallel UDP sends](#parallel-udp-sends). |
| `-catalog-track-name` | `catalog` | Track name whose object cache uses `-catalog-ttl` instead of the default; empty disables the override. |
| `-catalog-ttl` | `0` | Per-object TTL for tracks matching `-catalog-track-name`; `0` means infinite retention (FIFO size cap still applies). |
| `-max-subscriptions` | `0` | Per-session cap on concurrent subscriptions (§15.1); `0` = unlimited. |
| `-max-namespace-requests` | `0` | Per-session cap on concurrent namespace requests (§15.7.1); `0` = unlimited. |
| `-health-addr` | — | TCP address for the HTTP health endpoint. Empty (the default) disables it. |
| `-health-path` | `/healthz` | Path on `-health-addr` that answers `200 OK`. |
| `-metrics` | `true` | Serve Prometheus metrics at `<health-path>/metrics`. Requires `-health-addr`. |
| `-metrics-tracks` | `catalog` | Comma-separated track names that keep their own `track` label; all others report as `other`. |
| `-pprof-addr` | — | TCP address serving `net/http/pprof` at `/debug/pprof/`. Empty (the default) disables it. See [Profiling](#profiling). |

## Health endpoint

The MOQT port is UDP, so a TCP-only load-balancer probe or a Kubernetes
`httpGet` cannot reach it. `-health-addr` opts into a plain HTTP endpoint over
TCP that they can:

```sh
relay -health-addr 0.0.0.0:8080
curl -i http://localhost:8080/healthz   # 200 OK, body "ok"
```

It is off by default because the port is unauthenticated, and only a deployment
with a probe to satisfy needs it. Anything other than `-health-path` answers
404.

It reports **process liveness only** — that this handler is answering. It says
nothing about whether media is actually moving, and a relay looks healthy right
up until it stops forwarding. Use it as a liveness probe, not a readiness one.
That gap is what the metrics below are for.

## Metrics

Prometheus exposition rides the same port, one path below the health check:

```sh
relay -health-addr 0.0.0.0:8080
curl -s http://localhost:8080/healthz/metrics
```

Same port because the decision is the same one — plain HTTP over TCP,
unauthenticated — and an operator who exposed the health check has already made
it for both. A sub-path means a single ingress rule covers them. `-metrics=false`
turns the exposition off, and the path then 404s with everything else rather
than becoming a hole in it.

The exporter is written against the standard library rather than
`prometheus/client_golang`, which would cost seven modules and, measured on this
binary, 5.86 MiB — a 44% increase, most of it a protobuf runtime for an
exposition format this endpoint never emits. The trade is that promhttp's Go
runtime and process collectors are **not** exposed here. Three of their figures
are written by hand instead, under the same names, because a capacity run
(`cmd/confbench -relay-metrics`) reads them: `process_cpu_seconds_total` (Unix
only), `go_goroutines` and `go_memstats_sys_bytes`. The rest of those
collectors, `process_resident_memory_bytes` among them, are not.

| metric | type | labels |
|--------|------|--------|
| `moqt_relay_sessions` | gauge | `leg` |
| `moqt_relay_subscriptions` | gauge | `track`, `leg` |
| `moqt_relay_objects_received_total` | counter | `track`, `leg`, `subgroup` |
| `moqt_relay_objects_forwarded_total` | counter | `track`, `leg`, `subgroup` |
| `moqt_relay_objects_dropped_total` | counter | `track`, `leg`, `subgroup` |
| `moqt_relay_subgroup_stream_resets_total` | counter | `track`, `leg`, `subgroup`, `cause` |
| `moqt_relay_subscription_resets_total` | counter | `track`, `leg`, `cause` |
| `moqt_relay_fetches_served_total` | counter | `track`, `leg` |
| `moqt_relay_fetch_objects_served_total` | counter | `track`, `leg` |
| `moqt_relay_upstream_dial_failures_total` | counter | — |
| `moqt_relay_namespace_lookups_total` | counter | `result` |
| `process_cpu_seconds_total` | counter | — |
| `go_goroutines` | gauge | — |
| `go_memstats_sys_bytes` | gauge | — |

**Label cardinality is bounded on purpose.** Track names and Subgroup IDs both
come off the wire and are chosen by the publisher, so an unbounded label would
let any client mint time series at will — and unlike a log line, a series
persists for the whole retention period. Only `-metrics-tracks` names keep their
own `track` label; everything else reports as `other`. Subgroup IDs above 3 fold
into `3+`, keeping the low IDs separate because that is where a layered
publisher puts the base layer, whose loss is what actually breaks the picture.

Two readings worth knowing:

- `objects_dropped_total` rising on `subgroup="0"` is the picture breaking; on
  higher subgroups it may be a publisher's disposable enhancement layer being
  shed as designed.
- `fetch_objects_served_total` flat against a rising `fetches_served_total`
  means late joiners are asking for ranges the cache no longer holds.

## Profiling

`-pprof-addr` serves Go's profiles on a port of its own, off by default:

```sh
relay -pprof-addr 127.0.0.1:6060
go tool pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=30'
```

It does not ride the health port, which is often public: a profile endpoint is
unauthenticated, costs CPU on request and shows the binary's internals, so bind
it to localhost or a private interface. `cmd/confbench -relay-pprof` fetches a
CPU profile of each measured window from it; see
[`benchmarks/README.md`](../../benchmarks/README.md#conference-capacity-non-regression).

## Parallel UDP sends

Linux only, and off by default:

```sh
relay -udp-send-writers 4
```

Every connection on the listener, raw QUIC and WebTransport alike, sends
through its one UDP socket, and Go lets one goroutine at a time into
`sendmsg` on a socket handle. Past about a thousand participants in a call that
queue is the relay's limit: latency climbs while the CPU is far from busy.
`-udp-send-writers N` gives the socket N handles, and each connection's packets
are written by its own goroutine on the handle its peer's address hashes to,
so up to N sends run at once. The handles are duplicates of one socket, so
address, port and options are unchanged; GSO and ECN work as before.

Measured on Linux loopback ([`cmd/confbench`](../confbench), two 720p speakers,
1500 participants): one handle served between 212 and 489 of them within the
objective across runs, three or four served all 1500 at half the p99 latency,
for about 27% more relay CPU, spent on contention for the socket in the
kernel. On macOS the same change was slower, which is why other operating
systems keep one handle; values outside `0`–`16` still fail at startup there.
Library callers set it with `relaynet.WithUDPSendWriters` on `relaynet.Listen`.

## Quick start

```sh
# Start the relay (ephemeral self-signed cert, port 4433)
go run ./cmd/relay

# Publish the current time every second to moq-example/clock
go run ./cmd/clock publish

# Subscribe and print each tick
go run ./cmd/clock subscribe
```

Clients connect with `InsecureSkipVerify: true` so no extra cert setup is needed
for the ephemeral cert. For a persistent cert (e.g. from Let's Encrypt or
`mkcert`):

```sh
go run ./cmd/relay -cert server.crt -key server.key
```

## Shutdown

The relay handles `SIGINT` and `SIGTERM`. On receipt it sends `GOAWAY` (§9.2) to
all active sessions with a 5-second grace period, then force-closes any that have
not drained — and it does not exit until that drain finishes, so peers actually
receive the GOAWAY rather than losing the connection under them.

The health endpoint, if enabled, comes down at the *start* of that sequence
rather than the end. Otherwise the relay would keep reporting itself healthy for
the whole drain, and a load balancer would keep sending it connections it is
about to refuse.

## Interop testing

This directory ships a `Dockerfile` and `entrypoint-relay.sh` that package the
relay for the [moq-interop-runner](https://github.com/englishm/moq-interop-runner)
framework. The entrypoint maps the runner's `MOQT_*` environment variables onto
the relay's flags:

| Env | Default | Maps to |
|-----|---------|---------|
| `MOQT_PORT` | `4443` | `-addr 0.0.0.0:$MOQT_PORT` |
| `MOQT_CERT` / `MOQT_KEY` | `/certs/cert.pem`, `/certs/priv.key` | `-cert` / `-key` |
| `MOQT_TRANSPORT` | `webtransport` | Accepted and logged only — both mappings are always served, so it selects nothing. An unknown value is still rejected. |
| `MOQT_WEBTRANSPORT_PATH` | `/` | `-webtransport-path` |

### Run the suite locally

From the repository root, against a third-party test client (defaults to
`moq-dev-rs`), over both transports:

```sh
make interop-loopback            # our client -> our relay, both transports (CI gate)
make interop                     # raw QUIC + WebTransport vs a third-party client
make interop-quic                # raw QUIC only
make interop-webtransport        # WebTransport only
make interop-webtransport CLIENT_IMAGE=ghcr.io/englishm/moq-interop-runner-moq-dev-js-client:latest
make interop-matrix              # control-plane and media clients × transports, pass/skip/fail table
```

These build the relay image from source, generate a self-signed cert pair under
`interop/certs/`, and run [`interop/docker-compose.yml`](../../interop/docker-compose.yml)
(relay + client on a Compose bridge network, so it works on both Linux and
Docker Desktop for macOS). `interop-matrix` is driven by
[`interop/matrix.sh`](../../interop/matrix.sh); edit its `CLIENTS` list (or set
the `CLIENTS` env var) to add or mark clients. It takes several minutes: the
CMSF and MPEG-TS media clients in it take about 100s and 45s per transport.

`make interop` is **not** run by CI on its own: the job was gated to manual
`workflow_dispatch` while every published third-party client spoke draft-18 and
could not connect to this relay, which advertises only the `moqt-22` ALPN. The
default client offers draft-22 now, so the `if:` in
[`ci.yml`](../../.github/workflows/ci.yml) can be dropped. `make
interop-loopback` is what gates PRs meanwhile — every client case
against our own relay image over both `moqt://` and `https://`, so the container's
WebTransport path stays covered.

### Client direction

The inverse — our own client ([`cmd/interop-client`](../interop-client)) against
a relay — is `make interop-client` (loopback by default; override
`CLIENT_RELAY_IMAGE` / `CLIENT_RELAY_URL` for a third-party relay). See that
command's README for details.

### Run via the runner itself

The relay is registered as `moq-go` in the runner's `implementations.json` (both a
`relay` and a `client` role). After building the images (`make interop-build`,
`make interop-client-build`):

```sh
cd ../moq-interop-runner
make interop-relay RELAY=moq-go       # our relay ← every registered client
make interop-client CLIENT=moq-go     # our client → every registered relay
```
