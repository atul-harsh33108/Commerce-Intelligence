# Go Port Architecture

Design and engineering architecture for porting the 9 Java/Spring Boot 3.5 microservices in
`ecommerce-platform/` to Go (`ecommerce-platform-go/`), while keeping the Java codebase untouched as
a read-only reference and rollback baseline.

> **Status:** Design complete; implementation has **not** started. For exact wire-level contracts
> (routes, DTOs, SQL DDL, Kafka payloads, Redis keys, ES mappings), see
> [go-port-contracts.md](go-port-contracts.md). For execution phases and verification gates, see
> [go-port-roadmap.md](go-port-roadmap.md).

---

## 1. Goals & Why Port to Go

### Current Java Footprint (measured from `ecommerce-platform/`)

| Module | Java Files | Java LOC | Container Memory Limit | Startup (`start_period`) |
|---|---:|---:|---:|---:|
| `config-server` | 1 | 30 | 768 MiB | 40 s |
| `discovery-server` | 1 | 42 | 768 MiB | 40 s |
| `api-gateway` | 5 | 372 | 768 MiB | 40 s |
| `user-service` | 20 | 849 | 768 MiB | 40 s |
| `catalog-service` | 28 | 2,079 | 768 MiB | 40 s |
| `inventory-service` | 29 | 1,785 | 768 MiB | 40 s |
| `order-service` | 39 | 2,753 | 768 MiB | 40 s |
| `payment-service` | 25 | 1,440 | 768 MiB | 40 s |
| `search-service` | 19 | 1,101 | 768 MiB | 40 s |
| **Total** | **167** | **10,451** | **6.75 GiB (9 × 768 MiB)** | ~30–40 s each |

On this workstation, Docker Engine reports **12 CPUs and ~7.4 GiB total RAM**. Running 9 JVMs plus 5
PostgreSQL containers, MySQL 8, Kafka, Redis, Elasticsearch, and observability leaves almost no
headroom — and single-host EC2 deployment currently enforces a **4 vCPU hard floor** because 9 JVMs
starve each other's startup health probes.

### Expected Gains from Go

- **Memory:** ~15–40 MiB RSS per service (container limits can drop from `768 MiB` to `128–256 MiB`), freeing gigabytes for data services and the NL→SQL agent.
- **Startup:** Sub-second cold starts instead of 20–40 s JVM/Spring context initialization.
- **Image size:** Static Alpine binaries (~15–30 MiB) vs ~250–300 MiB JRE + Spring Boot fat JAR layers.
- **Zero-downtime drop-in:** Exact HTTP, JWT, PostgreSQL, Redis, Kafka, Elasticsearch, Prometheus, and Zipkin compatibility means `frontend/`, `warehouse/`, `agent/`, `eval/`, and all Python verification scripts work unchanged.

---

## 2. Target Directory Layout & Bounded-Context Isolation (D2)

```text
Commerce-Intelligence/
├── ecommerce-platform/          # FROZEN Java reference (never modified/deleted)
├── ecommerce-platform-go/       # NEW primary Go workspace
│   ├── go.work                  # Local multi-module workspace linking all 9 services
│   ├── Dockerfile               # Single multi-stage Dockerfile (ARG MODULE=...)
│   ├── config-repo/             # Shared config YAML (or mounted from existing config-repo)
│   ├── config-server/           # go.mod + cmd/server + internal/...   (:8888)
│   ├── discovery-server/        # go.mod + cmd/server + internal/...   (:8761)
│   ├── api-gateway/             # go.mod + cmd/server + internal/...   (:8080, mgmt :9090)
│   ├── user-service/            # go.mod + cmd/server + internal/...   (:8081)
│   ├── catalog-service/         # go.mod + cmd/server + internal/...   (:8082)
│   ├── inventory-service/       # go.mod + cmd/server + internal/...   (:8083)
│   ├── order-service/           # go.mod + cmd/server + internal/...   (:8084)
│   ├── payment-service/         # go.mod + cmd/server + internal/...   (:8085)
│   └── search-service/          # go.mod + cmd/server + internal/...   (:8086)
├── warehouse/                   # Unchanged
├── agent/                       # Unchanged
├── frontend/                    # Unchanged
├── observability/               # Panels 8 & 9 updated for Go runtime/DB metrics
├── scripts/                     # Only dev-stack.ps1 updated for Go binaries
├── k8s/base/                    # Updated for Go images, probes, resource sizing
├── deploy/                      # Updated deploy.sh (no ./mvnw build step)
└── .github/workflows/ci.yml     # Java job replaced by Go build/vet/test job
```

### Enforcing D2 ("No Shared Common Library") Physically

Every service has its own `go.mod` and **zero imports** from any sibling service module. There is no
`pkg/common` or `shared/` module. Each service owns its own:

- `internal/config` (config-server client, env resolution, `jdbc:`/`file:` normalization)
- `internal/security` (JWT verifier with `HS256`/`HS384`/`HS512` byte-length rule, Gin middleware)
- `internal/httpx` (`ErrorResponse`, validation formatting, actuator & Prometheus middleware)
- `internal/telemetry` (OTel Zipkin v2 exporter, W3C `traceparent` propagator, `outbox publish` span helper)
- `internal/outbox` (in `catalog`, `inventory`, `order`, `payment`: writer, `SKIP LOCKED` publisher, relay loop, stuck-event logger, `outbox_pending` gauge)
- `internal/domain` / `internal/repository` / `internal/service` / `internal/handler` / `internal/saga`
- `migrations/` (`//go:embed` of `V1__init.sql`–`V3__outbox_traceparent.sql`)

This preserves D2 faithfully: changing an event struct, DTO, or helper in one service can never
force another service to recompile or redeploy. Each service Docker image builds cleanly from its
own module directory (with `COPY` scoped to `MODULE` in the multi-stage `Dockerfile`).

---

## 3. Technology Stack Mapping (Spring Boot 3.5 → Go 1.27)

Framework-led Go stack as selected for this port:

| Concern | Java / Spring Boot 3.5 | Go 1.27 Equivalent | Notes |
|---|---|---|---|
| HTTP framework | Spring Web / WebFlux | **Gin** (`github.com/gin-gonic/gin`) | Standard middleware chain for auth, CORS, metrics, tracing, error envelope. |
| PostgreSQL & ORM | Spring Data JPA / Hibernate (`ddl-auto: validate`) | **GORM** (`gorm.io/gorm` + `gorm.io/driver/postgres`) | Use GORM for CRUD/queries; use explicit raw SQL via `tx.Raw` / `tx.Exec` for `FOR UPDATE SKIP LOCKED`, `ON CONFLICT DO NOTHING`, and optimistic-locking `WHERE id = ? AND version = ?`. Disable GORM `AutoMigrate`. |
| DB migrations | Flyway (`V1`–`V3`) | Embedded SQL runner (`//go:embed migrations/*.sql`) | Applies exact `V1__init.sql`–`V3__outbox_traceparent.sql` once in version order, tracked in a `go_schema_migrations` table. Idempotent against already-migrated databases (`IF NOT EXISTS` check on existing tables). |
| Decimal math | `java.math.BigDecimal` | **`shopspring/decimal`** | Set `decimal.MarshalJSONWithoutQuotes = true` at startup so prices/amounts serialize as JSON **numbers**, not strings. |
| JWT auth | `jjwt 0.13.0` | **`github.com/golang-jwt/jwt/v5`** | Match `jjwt` byte-length algorithm selection (`32–47` → `HS256`, `48–63` → `HS384`, `≥64` → `HS512`) on raw UTF-8 secret bytes. Accept all three HMAC algs on verify. |
| Password hashing | `BCryptPasswordEncoder` (cost 10) | **`golang.org/x/crypto/bcrypt`** | Cost 10; verifies existing `$2a$10$...` hashes created by Java and `scripts/create_admin.py`. Dummy-hash compare on unknown username for timing parity. |
| Kafka | `spring-kafka` | **`github.com/segmentio/kafka-go`** | Explicit topic + DLT creation on startup (3 partitions, RF 1). Raw string JSON payloads (no double-encoding, no `__TypeId__`). Manual `CommitMessages` after each record (`ack-mode: RECORD`). Custom retry loop (3 attempts, 500ms × 2^n, max 4s) + same-partition DLT writer. |
| Redis | Spring Data Redis (Lettuce) | **`github.com/redis/go-redis/v9`** | Cache-aside in `catalog-service` with exact `catalog::` key prefix; atomic Lua token-bucket script in `api-gateway`. |
| Elasticsearch | Spring Data Elasticsearch 8 | **`github.com/elastic/go-elasticsearch/v8`** | Explicit index creation with `product-settings.json` + exact mapping; raw JSON query DSL matching `ProductSearchService`. |
| HTTP clients & resilience | OpenFeign + Resilience4j | `net/http` + **`sony/gobreaker`** + custom backoff retry | Strict aspect order: `CircuitBreaker(Retry(call))`. Expose breaker state gauge as `resilience4j_circuitbreaker_state`. |
| Metrics | Micrometer + Prometheus | **`github.com/prometheus/client_golang`** | Served at `/actuator/prometheus` (preserving `observability/prometheus.yml` and K8s annotations). |
| Distributed tracing | Micrometer Tracing + Brave + Zipkin | **`go.opentelemetry.io/otel`** + Zipkin v2 exporter | W3C `traceparent` propagator (`TraceContext`). Server span naming on `order-service` matches `http post /api/orders` + `order.key` tag. |
| Validation | Jakarta Bean Validation | **`go-playground/validator/v10`** (via Gin binding) | Translate validation errors into `ErrorResponse.fieldErrors` map. |
| Testing | JUnit 5 + Testcontainers | `testing` + `testify` + **`testcontainers-go`** (or shared Docker Compose DBs) | Ports all 13 `ProductApiIntegrationTest` cases and all 8 `OutboxAtomicityTest` cases. |

---

## 4. Control Plane & Edge Design (All 9 Services Retained)

```mermaid
flowchart TB
  CLIENT["Browser / Scripts<br/>http://localhost:8080"]
  CFG["config-server :8888<br/>reads config-repo/ (file: stripped)<br/>merges Spring precedence"]
  DISC["discovery-server :8761<br/>in-memory registry · 30s lease<br/>5s eviction · self-preservation off"]
  GW["api-gateway :8080 (mgmt :9090)<br/>CORS → JWT strip/verify → Redis Lua<br/>lb:// round-robin + SSE agent proxy"]
  SVCS["6 Domain Services<br/>user :8081 · catalog :8082 · inventory :8083<br/>order :8084 · payment :8085 · search :8086"]
  AGENT["analytics-agent :8000<br/>Python LangGraph (unchanged)"]

  CLIENT --> GW
  CFG -.->|"startup config fetch + /actuator/refresh"| GW
  CFG -.->|"startup config fetch + /actuator/refresh"| SVCS
  SVCS -.->|"register + 10s heartbeat"| DISC
  GW -->|"10s registry fetch · per-request RR"| DISC
  GW -->|"lb://service"| SVCS
  GW -->|"fixed URI · FlushInterval:-1 · 120s"| AGENT
```

### 4.1 `config-server` (`:8888`)
- Reads YAML files from `CONFIG_REPO` (stripping optional `file:` prefix; default `../config-repo`).
- Serves `GET /:application/:profile` returning merged JSON/YAML respecting exact Spring Cloud Config precedence:
  `{service}-{profile}.yml` > `application-{profile}.yml` > `{service}.yml` > `application.yml`.
- Resolves `${VAR:default}` placeholders using environment variables, while leaving unresolved prod placeholders readable as explicit startup errors.
- Supports `GET /actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness`, `/actuator/prometheus`.
- Does not register with Eureka (pull-only). Clients expose `POST /actuator/refresh` (ADMIN-only, except on gateway mgmt port `:9090`) to re-fetch config at runtime.

### 4.2 `discovery-server` (`:8761`)
- Thread-safe in-memory registry (`sync.RWMutex`) mapping `appName → instanceID → Instance{IP, Port, Status, LastHeartbeat}`.
- Supports simple REST API + Eureka-compatible paths (`/eureka/apps`, `/eureka/apps/:app`, `/eureka/apps/:app/:instanceID`) for registration, `PUT` heartbeat renewal (10s client interval), `DELETE` deregistration, and `GET` registry fetch.
- Lease expiration `30s`; background eviction sweeper runs every `5s` (self-preservation off locally).
- Serves a lightweight HTML status page at `/` listing registered services/instances, plus `/actuator/health*` and `/actuator/prometheus`.

### 4.3 `api-gateway` (`:8080` traffic, `:9090` management)
- **Two separate `http.Server` listeners:**
  - `:8080` handles client traffic only. Zero routes match `/actuator/**`.
  - `:9090` serves `/actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness`, `/actuator/gateway/routes`, `/actuator/prometheus`, `/actuator/refresh`, `/actuator/info`.
- **Middleware order on `:8080`:**
  1. W3C tracing + Prometheus request metrics (`http_server_requests_seconds_*`).
  2. CORS middleware (handles `OPTIONS` preflight **before** auth, allowing `Authorization`, `Content-Type`, `Accept`, `X-Idempotency-Key`, exposing `Content-Type`, `allow-credentials: false`, `max-age: 3600`).
  3. Edge authentication middleware:
     - **Unconditionally strips** `X-Auth-User`, `X-Auth-User-Id`, `X-Auth-Role` (logs `WARN` if present).
     - Checks the 11 public `(method, pattern)` routes (see [go-port-contracts.md](go-port-contracts.md#23-public-route-list-all-11-entries)).
     - For protected routes (including `/api/analytics/health` and `/api/analytics/**`), verifies `Authorization: Bearer <token>` and rejects with the standard 401 JSON envelope.
     - Injects `X-Auth-User`, `X-Auth-Role`, and `X-Auth-User-Id` while **preserving the original `Authorization` header untouched**.
  4. Route-scoped Redis Lua token-bucket rate limiter **only** on `user-service` (`/api/auth/**`, `/api/users/**`): `5/s` sustained, burst `10`, keyed on client remote IP (deliberately ignoring `X-Forwarded-For`).
  5. Reverse proxy (`httputil.ReverseProxy`):
     - `lb://<service>` routes pick the next healthy instance **per request** (round-robin via discovery client cache refreshed every `10s`) — avoiding Kubernetes connection-level stickiness.
     - Transport pool configured with `MaxIdleConnsPerHost`, `IdleConnTimeout: 5s`, dial timeout `2s`, default response header timeout `10s`.
     - `analytics-agent-health` rewrites `/api/analytics/health` → `/health`.
     - `analytics-agent` rewrites `/api/analytics/<seg>` → `/api/<seg>`, **deletes `Content-Length`**, sets `FlushInterval: -1` (unbuffered SSE streaming), and uses a **120s** response timeout.

---

## 5. Cross-Cutting Designs

### 5.1 Transactional Outbox & Trace Continuity

Each of `catalog-service`, `inventory-service`, `order-service`, and `payment-service` implements its own outbox package:

1. **Write (`OutboxWriter.Append(tx, ...)`):**
   - Requires an active `*gorm.DB` transaction (rejects if not inside a transaction — verified by `OutboxAtomicityTest`).
   - Serializes the event payload to JSON **before** commit (unserializable payload aborts the caller's tx).
   - Captures active OTel span as W3C `traceparent` (`00-<traceId>-<spanId>-<flags>`), or `NULL` if untraced.
   - Inserts into `outbox_events` inside the same ACID transaction as the business write.
2. **Claim & Publish (`OutboxPublisher.PublishBatch()`):**
   - Runs every `500ms` (configurable `app.outbox.poll-interval-ms`), batch size `100` (`500` in `catalog-service`).
   - Inside a transaction, locks unpublished rows using raw SQL:
     ```sql
     SELECT event_id, aggregate_type, aggregate_id, event_type, topic, payload, attempts, traceparent
     FROM outbox_events
     WHERE published_at IS NULL
     ORDER BY created_at ASC
     LIMIT $1
     FOR UPDATE SKIP LOCKED
     ```
   - For each row, if `traceparent` parses as a valid 4-part W3C header, starts a child span named `"outbox publish"` tagged with `outbox.event_type`, `outbox.topic`, and `messaging.destination.name`.
   - Publishes synchronously (10s timeout, `RequiredAcks: kafka.RequireAll`) with key = `aggregate_id`, value = raw JSON `payload` bytes, and headers `event-id`, `event-type`, and a **single** W3C `traceparent`.
   - On success: updates `published_at = now(), last_error = NULL`.
   - On failure: increments `attempts`, stores truncated `last_error` (≤500 chars), and **stops the batch immediately** to preserve per-aggregate ordering.
3. **Observability:**
   - Stuck-event logger runs every `60s` (initial delay `60s`) and logs `ERROR` for any row unpublished > 5 minutes.
   - Prometheus gauge `outbox_pending` queries `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL` on scrape.

### 5.2 Choreographed Order Saga

```mermaid
sequenceDiagram
  autonumber
  participant C as Client / Gateway
  participant O as order-service
  participant CAT as catalog-service
  participant K as Kafka
  participant I as inventory-service
  participant P as payment-service

  C->>O: POST /api/orders (Bearer JWT)
  O->>CAT: POST /api/products/bulk (CB + Retry + Auth header)
  CAT-->>O: prices & active flags
  O->>O: Tx: insert orders(PENDING) + items + outbox(OrderPlaced)
  O-->>C: 201 Created (PENDING, Location header)

  O->>K: relay -> ecommerce.order.placed
  K->>I: OrderPlaced (idempotency via processed_events)
  alt Stock available
    I->>I: Tx: reserve sorted keys + outbox(InventoryReserved)
    I->>K: relay -> ecommerce.inventory.reserved
    par Order tracks reservation
      K->>O: InventoryReserved -> AWAITING_PAYMENT
    and Payment charges order
      K->>P: InventoryReserved (idempotency_key=<orderKey>:1)
      alt Payment succeeds
        P->>P: Tx: payments(CAPTURED) + outbox(PaymentCompleted)
        P->>K: relay -> ecommerce.payment.completed
        K->>O: PaymentCompleted -> CONFIRMED + outbox(OrderConfirmed)
        K->>I: PaymentCompleted -> confirm stock (on_hand--, reserved--)
      else Payment declined
        P->>P: Tx: payments(DECLINED) + outbox(PaymentFailed)
        P->>K: relay -> ecommerce.payment.failed
        K->>O: PaymentFailed -> CANCELED + outbox(OrderCancelled)
        K->>I: OrderCancelled -> release stock (reserved--)
      end
    end
  else Out of stock
    I->>I: Rollback reserve (savepoint), commit processed_events + outbox(InventoryFailed)
    I->>K: relay -> ecommerce.inventory.failed
    K->>O: InventoryFailed -> CANCELED (no OrderCancelled emitted)
  end
```

`OrderRecoveryJob` runs every `30s` (initial delay `30s`) and cancels orders stuck in `PENDING` or
`AWAITING_PAYMENT` older than `PT2M`, setting `needsRelease = (status == AWAITING_PAYMENT)`.

### 5.3 Observability & Grafana Dashboard Compatibility

| Panel # | Panel Title | Existing Metric / Query | Go Port Strategy |
|---:|---|---|---|
| 1 | Request rate by service | `http_server_requests_seconds_count` | **Emit exact name** from Gin middleware (with `service`, `application`, `status` labels). |
| 2 | p99 latency by service | `http_server_requests_seconds_bucket` | **Emit exact name** with SLO buckets `0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5` s. |
| 3 | Errors per second (5xx) | `http_server_requests_seconds_count{status=~"5.."}` | Covered by panel 1 counter with string HTTP `status`. |
| 4 | Cache hit ratio (`catalog-service`) | `cache_gets_total{result="hit"}` | **Emit exact name** with `result="hit"` / `result="miss"` labels on Redis cache-aside reads. |
| 5 | Circuit breaker state | `resilience4j_circuitbreaker_state{state="open"}` | **Emit exact name** (`1` = open, `0` = not open) with `name="catalog"` / `name="inventory"`. |
| 6 | Kafka consumer lag | `kafka_consumer_fetch_manager_records_lag` | **Emit exact name** with `client_id`, `topic` labels from `kafka-go` reader stats (`reader.Stats().Lag`). |
| 7 | Outbox depth | `outbox_pending` | **Emit exact name** as `prometheus.GaugeFunc` querying `outbox_events`. |
| 8 | JVM heap used | `jvm_memory_used_bytes{area="heap"}` | **Update panel in Phase 4** to `go_memstats_heap_inuse_bytes` (title: "Go heap in use"). |
| 9 | HikariCP connections in use | `hikaricp_connections_active` | **Update panel in Phase 4** to `db_pool_connections_in_use` exported from `sql.DB.Stats().InUse` (or keep alias if desired; updating panel is cleaner and honest). |

---

## 6. Containerization & Infrastructure Migration

### Single Multi-Stage `ecommerce-platform-go/Dockerfile`

Mirrors the single-Dockerfile philosophy of `ecommerce-platform/Dockerfile` (one file selected by
`ARG MODULE`), eliminating the external `./mvnw package` pre-build step:

- **Builder stage:** `golang:1.27-alpine` — copies `MODULE`'s `go.mod`/`go.sum`, runs `go mod download`, copies `MODULE` source (and embeds `migrations/`), compiles static binary `CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/server`.
- **Runtime stage:** `alpine:3.21` — installs `ca-certificates` and `curl` (for Compose healthchecks, avoiding busybox `wget` exit-code quirks), creates non-root `app:app` user, copies `/out/app`, sets `ENTRYPOINT ["/app/app"]`.
- **Image tag convention preserved:** `ecommerce/<service>:local` (and `ecommerce/<service>:<sha>` in CI).

### Compose, Scripts, CI, K8s & Deploy Changes (Phase 4)

- **`docker-compose.yml`:** Change `build.context` for all 9 `apps` services from `./ecommerce-platform` to `./ecommerce-platform-go`; keep `config-repo` mount; lower memory limits from `768M` to `192M` (or `256M` for `order-service`/`catalog-service`); keep `healthcheck` paths and ports identical.
- **`scripts/dev-stack.ps1`:** Build/start Go binaries from `ecommerce-platform-go/<service>/bin/<service>.exe` (with `Get-CimInstance` / process-name cleanup on Windows).
- **`.github/workflows/ci.yml`:** Replace `java` job with `go` job (`actions/setup-go`, `go build ./...`, `go vet ./...`, `go test ./...`); drop Maven setup from `images` job and build all 9 images with `--build-arg MODULE=$module`.
- **`k8s/base/*.yaml`:** Update `config-repo` comment, switch `DB_URL` comment/format documentation (Go strips `jdbc:` so existing manifests stay compatible), optionally right-size memory requests/limits (`64Mi`–`128Mi` request, `192Mi`–`256Mi` limit), validate with `kubeconform -strict -summary k8s/base/`.
- **`deploy/deploy.sh`:** Remove the `./mvnw -B -q -DskipTests package` step; Docker builds the Go binaries directly.
