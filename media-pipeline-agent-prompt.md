# Build: "Pipeforge" — a self-hostable media processing pipeline (Go + Kafka, event-driven microservices)

## Context
Build a production-grade, self-hostable media pipeline platform (think "mini self-hosted Cloudinary").
Clients upload files via API; the system runs them through processing stages (thumbnails, image
compression, video transcode, PDF/image OCR) and notifies the client's systems via signed webhooks.
Target buyers: paper-heavy SMEs (scan → OCR → searchable text) and agencies (media → web-ready variants).
It must run comfortably on a 6GB RAM laptop during development, and on a cheap VPS in production.

## Hard constraints (do not violate)
- Language: Go only (1.23+). One Go module, services as `cmd/<name>/main.go`.
- Message broker: Kafka ONLY (no RabbitMQ, NATS, Redis Streams). Client: `github.com/segmentio/kafka-go`
  (pure Go, no cgo, no confluent-kafka-go).
- Kafka runs in KRaft mode, single node, JVM heap capped at 512MB.
- Postgres 16: ONE instance, but database-per-service (each service owns its data exclusively;
  no cross-service table access, ever).
- Object storage: MinIO (S3 API). Files never touch local disk except transient processing.
- Redis: rate limiting + idempotency keys only.
- Dev machine: 6GB RAM, Docker native (Linux). Full stack must stay under ~1.5GB: set `mem_limit`
  on every container; Postgres tuned (`shared_buffers=64MB`, `max_connections=25`).
- No Kubernetes in this build. Docker Compose with profiles:
  `core` = image/PDF pipeline, `full` = + video transcode, `billing` = + metering.
- API-only MVP: no frontend, no auth UI. Auth = per-tenant API keys (hashed at rest). No JWT.
- OCR: exec the `tesseract` CLI inside the worker container (NOT gosseract/cgo).
  Transcode: exec `ffmpeg` inside the worker container. These worker images are alpine-based with
  the binaries installed — NOT scratch/distroless. Other services use CGO_ENABLED=0 + distroless.
- No virus scanning, no websockets, no k8s manifests in this build.

## Services (each its own process, own DB where it stores data)
1. **gateway** — HTTP edge. API-key auth (gRPC call to auth-svc, cached in Redis), per-tenant rate
   limiting (Redis), reverse-proxies to ingest-svc and status-svc. Owns nothing.
2. **auth-svc** — tenants, API keys, issue/revoke. Serves gRPC. DB: `auth`.
3. **ingest-svc** — accepts multipart uploads (streamed straight to MinIO, size-capped), writes file
   record + event in ONE Postgres transaction (outbox pattern), relay publishes `file.uploaded`. DB: `ingest`.
4. **router-svc** — the process manager. Consumes `file.uploaded`, decides which stages the file needs
   (MIME type + tenant pipeline config), creates job + stage rows (outbox), emits one
   `<stage>.requested` event per stage. Also aggregates: when all stages of a job finish, emits
   `job.completed`. DB: `jobs`.
5. **worker-thumbnail** — consumes `thumbnail.requested`: download from MinIO, generate 2–3 sizes
   (images via Go stdlib; first video frame via ffmpeg), upload results, emit `stage.completed`.
6. **worker-ocr** — consumes `ocr.requested`: download, run tesseract, store extracted text in its own
   DB (ref on the event, never the full text on Kafka), emit `stage.completed`. DB: `ocr`.
7. **worker-transcode** (profile: full) — consumes `transcode.requested`: ffmpeg re-encode, 720p cap
   default, emit `stage.completed`.
8. **status-svc** — CQRS read side: consumes all `stage.*` / `job.*` events into queryable tables.
   Serves `GET /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/files/{id}` (via gateway). DB: `status`.
9. **webhook-svc** — consumes `stage.*` + `job.completed`, POSTs HMAC-SHA256-signed payloads
   (`X-Pipeforge-Signature` header) to tenant-registered endpoints. Retries with exponential backoff
   (`not_before` timestamps), max 5 attempts, then dead-letters. DB: `webhooks`.
10. **billing-svc** (profile: billing) — consumes `stage.completed`, meters MB/seconds processed per
    tenant per month. DB: `billing`.

## Kafka topics (the contract between services)
| topic | partition key | producer → consumers |
|---|---|---|
| `file.uploaded` | tenant_id | ingest → router |
| `thumbnail.requested` / `ocr.requested` / `transcode.requested` | file_id | router → matching worker (consumer group `worker-<stage>`) |
| `stage.completed` / `stage.failed` | file_id | worker → router, status, webhook, billing (each in its OWN consumer group) |
| `stage.retry` | file_id | worker → same worker group (re-emitted when `not_before` is due) |
| `stage.dlq` | file_id | worker → nobody (manual inspection topic) |
| `job.completed` | job_id | router → status, webhook |

## Required patterns (non-negotiable)
- **Outbox pattern** in ingest-svc and router-svc: DB insert + event row in one tx, background relay
  publishes after commit. Never dual-write Kafka + Postgres directly.
- **At-least-once + idempotency everywhere**: unique constraint on (stage_id, attempt) or Redis
  SETNX dedup before side effects.
- **Retries**: on stage failure, publish `stage.retry` with backoff; after 5 attempts → `stage.dlq`.
- **Consumer groups**: workers = work distribution (one group per stage type); status/webhook/billing
  = fan-out (separate groups). Partition keys preserve per-file ordering.
- **Graceful shutdown** in every service: SIGTERM → finish in-flight message → commit offset → exit.
- Observability: `log/slog` JSON logging, `/healthz` + `/readyz`, Prometheus `/metrics` on every service.
- Config via env only, `.env.example` complete, no hardcoded secrets committed.
- Migrations with `golang-migrate`, per-service migration folders.
- Tests: table-driven unit tests for router stage decisions and the outbox relay; one integration
  script (`make test-integration`): compose up core → upload a JPEG containing text → poll
  `GET /v1/jobs/{id}` until completed → assert thumbnails exist in MinIO and OCR text stored.

## Repo layout
```
pipeforge/
├── cmd/{gateway,auth-svc,ingest-svc,router-svc,worker-thumbnail,worker-ocr,worker-transcode,status-svc,webhook-svc,billing-svc}/main.go
├── internal/<service>/...        # service-private code; NEVER imported by another service
├── pkg/kafka, pkg/outbox, pkg/logging, pkg/authclient   # shared plumbing only
├── proto/auth.proto
├── migrations/<service>/
├── deploy/docker-compose.yml     # profiles: core / full / billing
├── Makefile                      # targets: dev, up-core, up-full, test-integration, kafka-topics
├── .env.example
└── README.md                     # quickstart, ASCII architecture diagram, topic table, API reference
```

## Build phases — build IN ORDER, stop and verify each before continuing
- **Phase 0**: compose with kafka (KRaft) + postgres + redis + minio, all with mem limits. A small
  `cmd/kafka-doctor` tool: create topics, produce + consume one message. Verify: `make doctor` exits 0.
- **Phase 1**: auth-svc (gRPC) + gateway (key check + rate limit). Verify: curl with a bad key → 401,
  good key → 200; hammer it → 429.
- **Phase 2**: ingest-svc: multipart upload → MinIO + outbox → `file.uploaded`. Verify: event visible
  via `kafka-console-consumer`, file visible in MinIO console.
- **Phase 3**: router-svc: file → job + stages → requested events. Verify: rows in Postgres, events on topics.
- **Phase 4**: worker-thumbnail + worker-ocr + status-svc. Verify: upload JPEG with text → job shows
  completed stages, thumbnails in MinIO, OCR text in DB.
- **Phase 5**: retries + DLQ + webhook-svc. Verify: upload a corrupt PDF → 5 retries → `stage.dlq`;
  a test endpoint (webhook.site) receives signed POSTs.
- **Phase 6**: transcode worker (full profile) + billing-svc (billing profile). Verify: small MP4 →
  720p output in MinIO; usage row appears.
- Do NOT build Helm/KEDA/k8s — that's a future session.

## Working rules
- Commit after every verified phase.
- If a decision is ambiguous, pick the boring option and record it in README under "Design decisions".
- Do not add dependencies beyond: segmentio/kafka-go, pgx (or sqlc), redis/go-redis v9, minio-go,
  gRPC + protobuf, golang-migrate, gorilla/mux or chi (pick one), golang.org/x/image.
- Multi-stage Dockerfiles; only worker images carry system packages (tesseract/ffmpeg).
