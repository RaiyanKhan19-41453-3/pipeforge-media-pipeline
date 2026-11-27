# Pipeforge

![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go)
![Apache Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka)
![Postgres 16](https://img.shields.io/badge/Postgres-16-4169E1?logo=postgresql)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

A self-hostable, event-driven media processing pipeline (mini self-hosted Cloudinary).
Clients upload files via API; Pipeforge runs them through processing stages and sends
signed webhooks when work finishes. One Go module, Kafka in KRaft mode, Postgres
(database-per-service), MinIO, Redis. Everything runs in Docker — nothing is installed
on the host.

## Features

- **Upload once, fan out** — streamed multipart uploads (up to `MAX_UPLOAD_BYTES`) become
  a job with one stage per file type: 256/512/1024px thumbnails, OCR text (tesseract),
  first-page PDF OCR, and 720p-capable video transcode (ffmpeg).
- **Event-driven and durable** — transactional outbox in the producing services,
  at-least-once Kafka delivery, Redis `SETNX` idempotency, bounded retries with
  exponential backoff, and a dead-letter topic for poison stages.
- **Tenant-safe API** — per-tenant API keys (hashed at rest), gateway-enforced rate
  limits, and tenant scoping injected at the edge so callers cannot read each other's
  jobs or files.
- **Observable** — JSON `slog` logs, `/healthz`, `/readyz` and Prometheus `/metrics` on
  every service.
- **Composable** — Docker Compose profiles: `core` (image/PDF), `full` (+ video), and
  `billing` (+ per-tenant metering).

## Quickstart

```bash
cp .env.example .env          # already present in this checkout
make doctor                   # Kafka KRaft: create topics + produce/consume one message
make up-core                  # image/PDF pipeline
make test-integration         # end-to-end: upload JPEG -> thumbnails + OCR text
```

Other profiles:

```bash
make up-full                  # core + video transcode (720p)
make up-billing               # core + per-tenant metering
make down                     # stop everything
```

Endpoints (local):

| URL | Purpose |
|---|---|
| `http://localhost:18080` | gateway (all API traffic) |
| `http://localhost:19001` | MinIO console (`pipeforge` / `pipeforge123`) |
| `http://localhost:19090` | Prometheus |

Webhook registration (`POST /v1/webhooks`) and usage (`GET /v1/usage`) go through the
gateway with an API key; the webhook and billing services are not exposed on the host.
The auth-svc provisioning endpoints are reachable only inside the compose network.

Host ports are offset from the container ports (8080/9000/9001/9090) because development
machines often already have those ports taken by other projects. Inside the compose
network the services use their standard ports.

If your machine cannot build MinIO from source (`deploy/minio.Dockerfile`), a
low-resource S3-compatible alternative is provided:

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.seaweed.yml \
  --env-file .env --profile core up -d --build
```

The application code still talks S3 through `minio-go`, so no code changes are needed.

Demo API key: `pf_demo_key_123` (tenant `demo-tenant`). Add `X-API-Key: pf_demo_key_123`
to every gateway request. Create more keys with `POST /v1/keys` on auth-svc (port 8080
inside the network, gRPC on 9090).

## Architecture

```
                         ┌─────────┐
   client ──X-API-Key──▶ │ gateway │  (auth via gRPC + Redis cache, rate limit)
                         └────┬────┘
                    ┌────────┴────────┐
                    ▼                 ▼
             ┌─────────────┐   ┌─────────────┐
             │ ingest-svc  │   │ status-svc  │   CQRS read side (own DB)
             └──────┬──────┘   └──────▲──────┘
                    │ outbox                │ stage.* / job.* events
                    ▼                       │
              ┌──────────┐           ┌─────────────┐
              │  Kafka   │◀──────────│  router-svc │  jobs + stages (own DB)
              │  KRaft   │  outbox   └──────┬──────┘
              └────┬─────┘                  │ <stage>.requested
                   │                         ▼
        ┌──────────┼─────────────┬───────────────┐
        ▼          ▼             ▼               ▼
   worker-ocr  worker-thumb  worker-transcode  webhook-svc
   (tesseract) (Go + ffmpeg) (ffmpeg)         (HMAC POST + retries)
        │          │             │               │
        │          │             │          billing-svc (profile: billing)
        ▼          ▼             ▼
     MinIO (S3 API) — files and derived artifacts live here, never on local disk
     (except transient files inside worker containers)
```

Each box is a separate process with its own Postgres database. No service ever
reads another service's tables.

## Kafka topics — how the services connect

A topic is like a bulletin board: a service posts a message, and **any number of other
services can read that same message independently** (each has its own consumer group).
That is why one event can drive several services without the publisher calling them.

```
ingest ──file.uploaded──▶ router ──<stage>.requested──▶ workers
                           │                              │
                           │        stage.* (fan-out)     │
                           └──────────────┬───────────────┘
                        ┌─────────────────┼──────────────────┐
                        ▼                 ▼                  ▼
                     router            status            webhook      billing
                  (tick checklist)  (read API)        (HTTP POST)   (usage)
                           │
                           └──job.completed──▶ status, webhook
```

| topic | partition key | posted by | read by (consumer group) |
|---|---|---|---|
| `file.uploaded` | tenant_id | ingest | router (`router`), status (`status`) |
| `thumbnail.requested` / `ocr.requested` / `transcode.requested` | file_id | router | matching worker (`worker-<stage>`), status (`status-requested`) |
| `stage.completed` | file_id | workers | router (`router-aggregator`), status (`status-stages`), webhook (`webhook`), billing (`billing`) |
| `stage.failed` / `stage.dlq` | file_id | workers | router (`router-failures`), status (`status-failures`), webhook (`webhook`) |
| `stage.retry` | file_id | workers | same worker (`worker-<stage>-retry`) when `not_before` is due; webhook (`webhook`) |
| `job.completed` | job_id | router | status (`status-jobs`), webhook (`webhook`) |

**Fan-out example:** when the OCR worker posts `stage.completed`, four services read
that same message — router ticks its checklist, status updates the query table, webhook
queues a notification, and billing adds the usage. The worker doesn't know any of them
exist.

## API reference

All routes go through the gateway and require `X-API-Key` (or `Authorization: Bearer`).

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/files` | multipart upload (field `file`), max `MAX_UPLOAD_BYTES`. Returns `file_id`, `job_id` (202). |
| `GET` | `/v1/files/{id}` | file record from the status read model |
| `GET` | `/v1/jobs` | recent jobs (optionally `?tenant_id=`) |
| `GET` | `/v1/jobs/{id}` | job detail including per-stage status, attempts and artifact keys |
| `POST` | `/v1/webhooks` | register `{url, secret}` for the authenticated tenant |
| `GET` | `/v1/usage` | monthly usage for the authenticated tenant (billing profile) |

Internal-only auth-svc provisioning endpoints (not exposed on the host; restrict
network access to the compose network):

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/tenants` | create tenant `{name}` |
| `POST` | `/v1/keys` | issue key `{tenant_id, name}` — plaintext returned once |
| `DELETE` | `/v1/keys/{id}` | revoke key |

Every service exposes `/healthz`, `/readyz` and Prometheus `/metrics` on port 8080
(auth-svc also serves gRPC on 9090).

Webhook deliveries carry `X-Pipeforge-Signature: sha256=<hex HMAC-SHA256 of the raw
body using the endpoint secret>`. Failed deliveries retry with exponential backoff,
up to 5 attempts, then are marked `dead` in the `webhooks` database.

## Verification

- `make test` — table-driven unit tests for router stage decisions and the outbox relay.
- `make doctor` — Phase 0 Kafka smoke test.
- `make test-integration` — uploads a JPEG containing text, polls the job to completion,
  asserts thumbnails exist in MinIO and OCR text is stored.

## Design decisions (boring options)

- **HTTP router:** `chi`. **Postgres driver:** `pgx` + `golang-migrate`. **JWT:** none —
  per-tenant API keys are SHA-256 hashed at rest; only the hash is stored.
- **Job ID = file ID** (one job per upload) so clients can poll `/v1/jobs/{id}` with the
  upload response directly.
- **Stage selection:** images → thumbnail + OCR; PDF → OCR; video → thumbnail + transcode;
  unknown types → best-effort OCR.
- **Event envelope:** one JSON struct for every topic; large data (files, OCR text) is
  referenced by key/ref, never carried on Kafka.
- **Idempotency:** Redis `SETNX` on `(stage, stage_id, attempt)` before side effects;
  jobs/stages and billing events use DB unique constraints. A handler failure stops the
  consumer and is redelivered from the last committed offset; successful handlers publish
  an explicit `stage.retry` / `stage.dlq` event. On any failure the SETNX key is released
  (using a context that survives cancellation) so redelivery can retry. Redis uses
  `noeviction` so idempotency keys are never silently dropped.
- **At-least-once duplicates:** a failed outbox batch can republish already-sent events.
  Every consumer is idempotent, so this is safe; it is not exactly-once.
- **Kafka topic creation:** `kafka-init` one-shot runs `kafka-doctor` before any service
  starts; broker auto-create is also enabled as a fallback.
- **MinIO image:** built from source in Docker because the official image is no longer
  published on Docker Hub.
- **Container memory:** `mem_limit` on every container; sum of core-profile limits ≈ 1.5 GB
  (measured steady-state usage ≈ 350 MB). Kafka JVM heap is capped at 320 MB, Postgres
  uses `shared_buffers=64MB` / `max_connections=25`, and each service pool is capped at 2
  connections so all seven databases fit in 25 connections.
- **Auth cache:** the gateway caches successful key checks in Redis for 5 minutes, so a
  revoked key can still be accepted for up to 5 minutes. Shorten `AUTH_CACHE_TTL` in code
  if immediate revocation is required.
- **Tenant scoping:** job/file reads and webhook/usage writes use the tenant id injected by
  the gateway; caller-supplied tenant ids are ignored. Auth-svc provisioning endpoints are
  internal-only and must be network-restricted.

## Build phases

- Phase 0: Kafka/Postgres/Redis/MinIO + `kafka-doctor`.
- Phase 1: auth-svc (gRPC) + gateway (key check, rate limit, proxy).
- Phase 2: ingest-svc (MinIO + outbox → `file.uploaded`).
- Phase 3: router-svc (job + stages → `*.requested`, `job.completed`).
- Phase 4: thumbnail + OCR workers + status read model.
- Phase 5: retries + DLQ + signed webhooks.
- Phase 6: transcode worker (`full`) + billing (`billing`).

Kubernetes/Helm/KEDA are intentionally out of scope.
