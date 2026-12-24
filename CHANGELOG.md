# Changelog

Each release's section is its GitHub release notes.

## [Unreleased]

## [0.4.0] - 2026-12-24

### Changed
- Moving from 0.7 keeps no data: Felix 0.8 cannot read it, so start on empty volumes ([self-hosting](docs/self-hosting.md#from-felix-07-to-08)).
- Built on Felix 0.8.1: the client crates, the compose files, CI and the Felix chart the self-hosting guide installs. It needs a Felix 0.8 broker and control plane.

### Fixed
- An endpoint's health no longer reports `possibly_trimmed` for offsets that Felix used for itself, after a broker restart or failover. It still reports records that retention may have trimmed.
- The lag on the admin page no longer counts offsets below the oldest record a source still holds.

### Documentation
- Status badges in the README.

## [0.3.0] - 2026-11-09

This release uses Felix 0.7.0 and needs a Felix 0.7 broker and control plane.

### Changed
- Built on Felix 0.7.0: the client crates, the compose files, CI and the Felix chart the self-hosting guide installs.

## [0.2.0]

- rustls 0.23.46, which fixes RUSTSEC-2026-0346 to 0349 (TLS secrets in `Debug` output, a ServerHello downgrade to classical key exchange, ECH rejection, and unbounded brotli certificate decompression).
- Built on Felix 0.6.0-preview.7: the client crates, the compose files' and
  CI's images, and the Felix chart the self-hosting guide installs.
- A delivery worker extends the claims of records it is still retrying, so a
  long retry no longer leaves its record owed to the group. An unordered
  endpoint hands a refused record back with a delay and keeps delivering the
  rest of its window while it waits
  ([#62](https://github.com/GetFelix/felix-webhook-relay/issues/62)).
- The `tokens` service renews the broker's token along with the relay's, so
  brokers no longer need a restart within `FELIX_TOKEN_TTL_SECONDS`.
- `FELIX_OIDC_ALGORITHMS` is gone: Felix now accepts RS256 ID tokens by
  default.
- `dev/up.sh` and the crash test run on Docker or Podman, and the docs show
  the Podman commands.

## [0.1.0]

The first release: a self-hosted webhook relay whose only backend is Felix
0.6.0-preview.

### Intake

- Takes webhooks over HTTP at `/in/<tenant>/<source>` and answers `202` only
  after Felix has stored them.
- Verifies Standard Webhooks, GitHub, Stripe and generic HMAC signatures, or a
  token in the URL, before anything is stored.
- Drops a sender's retries of a webhook it already stored, keyed on the
  sender's event id.

### Delivery

- Signs every delivery with Standard Webhooks, so receivers verify it with an
  existing library.
- Delivers each endpoint in order, or unordered with a window of requests in
  flight, filtered by event type, from the source's tail or its start.
- Pauses an endpoint that is down and probes it on a backoff schedule while its
  backlog waits in the log. Sets aside a webhook an endpoint keeps refusing, in
  the `dead` stream, and disables an endpoint that answers `410` or fails for
  three days.
- Spreads endpoints over delivery processes by hashing their ids.

### Replay and redrive

- Replays any endpoint over a time or offset range beside live delivery.
- Redrives or discards dead letters, the relay's own and Felix's.

### Tenants and admin

- Serves many tenants from one process, each a Felix namespace reached only
  with tokens narrowed to it, so the broker refuses cross-tenant access.
- Admins sign in through OpenID Connect to a plain HTML page and a JSON API.
  Secrets are sealed under `RELAY_SECRET_KEY` before they reach Felix.
- `/metrics` has a histogram for each hop: intake, the group poll and the
  outbound request.

### Reliability

- Killing intake, a delivery worker or any broker of a three-broker cluster
  under load loses nothing that was acknowledged. Measured performance is in
  `docs/performance.md`.

### Self-hosting

- One image for amd64 and arm64, `ghcr.io/getfelix/felix-webhook-relay`, signed
  with cosign.
- A compose install with Felix and nothing else, and a Helm chart, published
  as `oci://ghcr.io/getfelix/charts/felix-webhook-relay`. `docs/self-hosting.md`
  is the guide.
