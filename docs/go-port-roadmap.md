# Go Port Implementation Roadmap

Phased, multi-agent execution plan for porting all 9 services from `ecommerce-platform/` (frozen
Java reference) to `ecommerce-platform-go/` (new primary Go runtime), using the local Docker Engine
for verification at every milestone.

> **Current status:** **ALL PHASES (0–5) COMPLETE** — all 9 Go services built, race-tested, image-built, wired into Compose/CI/K8s/deploy/observability, and verified end-to-end against all 6 unmodified Python scripts, Debezium CDC, Prometheus (9/9 UP), Grafana (9/9 panels live), Zipkin (12 spans / 5 services), and `kubeconform -strict` (44/44 valid). See [measurements.md](measurements.md) and Decision **D20** in [decisions.md](decisions.md).

### Phase 5 End-to-End Verification Results (2027-01-01, Synthetic Olist `489,960` Rows)

| Check | Result | Key Metric |
|---|---|---|
| `docker compose --profile apps --profile observability up -d` | **21/21 healthy/UP** | Eureka `7/7`, Prometheus `9/9` |
| `scripts/load_olist.py` (synthetic) + `create_admin.py` | **PASS** | `489,960` rows in `25.46 s` |
| `scripts/smoke_test.py` | **18/18 PASS** | `1.3 s` |
| `scripts/saga_demo.py` (happy path) | **PASS** | `POST` **`12 ms`**, `CONFIRMED` in **`880 ms`** |
| `scripts/saga_demo.py --expect-fail` | **PASS** | `PENDING → AWAITING_PAYMENT → CANCELED`, stock restored |
| `scripts/cache_benchmark.py` | **PASS** | Warm hit rate **`100.0%`**, DB xacts `367 → 13` (**96.5% removed**) |
| `scripts/measure_search_lag.py --samples 5` | **PASS** | Median **`997 ms`** (steady-state `942–1051 ms`) |
| `scripts/show_trace.py` | **PASS** | **12 spans / 5 services**, `order.key` present (`1478 ms`) |
| Debezium CDC + `cdc_sink.py` + `measure_cdc_lag.py` | **PASS** | `dim_product=33,100`, `dim_customer=57,042`, `fact_order_items=50,879`; slots dropped cleanly |
| Post-load RAM (all 9 Go services) | **`189.36 MiB` total** | `16.03–25.10 MiB` per service (vs `768 MiB` Java limits) |

### Measured Results (Phases 0–3, 2027-01-01)

| Service | Docker Image (`:go-local`) | Idle Container RAM | `go vet` | `go test -race` (Docker) | Live Verification |
|---|---:|---:|---|---|---|
| `config-server` | `46.7 MB` | `21.42 MiB` | PASS | PASS (0 races) | Smoke OK (`:8888`) |
| `discovery-server` | `44.5 MB` | `18.54 MiB` | PASS | PASS (0 races) | 7/7 clients registered (`:8761`) |
| `api-gateway` | `44.3 MB` | `19.56 MiB` | PASS | PASS (0 races, live Redis) | Smoke OK (`:8080`/`:9090`) |
| `user-service` | `51.0 MB` | `22.25 MiB` | PASS | PASS (0 races) | Postgres + `create_admin.py` OK |
| `catalog-service` | `58.7 MB` | `10.61 MiB` | PASS | PASS (0 races) | 13/13 API + Redis + Kafka outbox OK |
| `inventory-service` | `53.9 MB` | `12.68 MiB` | PASS | PASS (unit pkgs; live host PASS) | Zero-oversell + savepoint + DLT OK |
| `order-service` | `54.1 MB` | `15.50 MiB` | PASS | PASS (0 races, live DB) | 8/8 OutboxAtomicity + CB + Zipkin span OK |
| `payment-service` | `53.9 MB` | `10.86 MiB` | PASS | PASS (0 races, live DB+Kafka) | Idempotency + race + refund + DLT OK |
| `search-service` | `55.4 MB` | `5.82 MiB` | PASS | PASS (0 races) | ES + Kafka DLT OK |
| **Total (9 services)** | **`462.5 MB`** | **`137.24 MiB`** | — | — | **Happy + Compensation Saga OK** |

*Note: Host Windows `gcc` is 32-bit, so `go test -race` runs inside `golang:1.27-alpine` with `gcc musl-dev`. RAM figures are from the 9-service live Docker saga run (`docker stats --no-stream`), compared against Java's `9 × 768 MiB = 6,912 MiB` limits.*

---

## Preconditions (Ready)

- Local Go: `go1.27.4 windows/amd64`
- Docker Engine: `29.8.0` running (`12 CPUs`, `~7.4 GiB RAM`)
- Reference docs ready: [AGENTS.md](../AGENTS.md), [go-port-architecture.md](go-port-architecture.md), [go-port-contracts.md](go-port-contracts.md)
- Infrastructure profiles ready in `docker-compose.yml` (`name: ecommerce-ai`)

---

## Phase 0 — Workspace Skeleton & Shared Dockerfile (1 Agent)

**Deliverables:**
- Create `ecommerce-platform-go/go.work` listing all 9 module directories (no shared domain module — enforces D2).
- Create `ecommerce-platform-go/Dockerfile` (multi-stage `golang:1.27-alpine` → `alpine:3.21`, `ARG MODULE`, non-root `app:app`, `curl` for healthchecks).
- Decide `config-repo/` sourcing: mount existing `ecommerce-platform/config-repo` read-only OR copy into `ecommerce-platform-go/config-repo` (copying decouples completely; referencing avoids drift — confirm before Phase 1).
- Create minimal directory structure and verify `docker-compose.yml` infrastructure containers start cleanly (`docker compose up -d`).

**Gate 0:** `docker compose ps` shows all 5 Postgres DBs, MySQL, Kafka, Redis, and Elasticsearch healthy.

---

## Phase 1 — Control Plane & Edge (3 Parallel Agents)

| Agent | Owns | Deliverables |
|---|---|---|
| Agent A | `ecommerce-platform-go/config-server/` | YAML loader (`file:` prefix stripped), Spring precedence merger, `${ENV:default}` resolver, `:8888` HTTP server, `/actuator/*`, unit tests for precedence & env resolution. |
| Agent B | `ecommerce-platform-go/discovery-server/` | Thread-safe in-memory registry, Eureka-compatible REST API, `30s` lease / `5s` sweeper, `/` status UI, `:8761`, `/actuator/*`, unit tests for heartbeat/eviction. |
| Agent C | `ecommerce-platform-go/api-gateway/` | Dual servers (`:8080` traffic, `:9090` mgmt), CORS preflight, header stripping + JWT verifier (`HS256`/`HS384`/`HS512`), 11 public routes, Redis Lua rate limiter (`5/s`, burst `10`), `lb://` round-robin proxy, SSE proxy (`FlushInterval: -1`, strip `Content-Length`, `120s` timeout), unit tests for every route/filter. |

**Gate 1:** All 3 modules pass `go build ./...`, `go vet ./...`, and `go test ./...`. Docker images build cleanly via `docker build --build-arg MODULE=<svc> ./ecommerce-platform-go`.

---

## Phase 2 — Core Storefront Services (3 Parallel Agents)

| Agent | Owns | Deliverables |
|---|---|---|
| Agent D | `ecommerce-platform-go/user-service/` | Embedded `V1__init.sql`, GORM repo, bcrypt cost-10 + timing-safe dummy hash login, byte-length JWT signer (`HS384` for 54-byte dev secret), all 4 endpoints, `/actuator/*`, unit + Postgres integration tests (incl. verifying `$2a$10$` admin hash from `create_admin.py`). |
| Agent E | `ecommerce-platform-go/catalog-service/` | Embedded `V1`–`V3`, Redis cache-aside (`catalog::` prefix, `cache_gets_total` metric, exact eviction matrix), all 9 endpoints (incl. `bulk`, `reindex`, soft-delete), outbox writer/relay/metrics (`ProductUpdated`), **all 13 `ProductApiIntegrationTest` cases** ported against Docker Postgres + Redis. |
| Agent F | `ecommerce-platform-go/search-service/` | `IndexInitializer` (`product-settings.json` + exact mapping), Kafka consumer (`ecommerce.product.updated`, manual commit, 3-retry backoff, DLT), all 3 endpoints (`/api/search`, `/suggest`, `/status`), ES 503 + `Retry-After: 5`, integration tests against Docker Elasticsearch + Kafka. |

**Gate 2:** All 3 modules pass `go build`, `go vet`, `go test`, and Docker image builds.

---

## Phase 3 — Transactional Order Saga Services (3 Parallel Agents)

| Agent | Owns | Deliverables |
|---|---|---|
| Agent G | `ecommerce-platform-go/inventory-service/` | Embedded `V1`–`V3`, deadlock-free sorted reservation + 4-attempt optimistic lock retry, atomic `processed_events` guard, all 5 endpoints, `InventorySagaListener` (savepoint rollback on `InsufficientStock`, 3 consumed topics, 2 produced, 3 DLTs), outbox relay/metrics, integration tests for concurrent reservation & idempotency. |
| Agent H | `ecommerce-platform-go/order-service/` | Embedded `V1`–`V3`, `OrderStatus` (`CANCELED`), all 6 endpoints, flat `15.00` freight math, ownership checks, `CatalogClient` & `InventoryClient` with `Authorization` forwarding, `CircuitBreaker(Retry(call))` (`OutOfStock` ignored on `inventory`, `resilience4j_circuitbreaker_state` gauge), `OrderSaga`, `OrderRecoveryJob`, exact Zipkin span `http post /api/orders` + `order.key` tag, **all 8 `OutboxAtomicityTest` cases** ported. |
| Agent I | `ecommerce-platform-go/payment-service/` | Embedded `V1`–`V3`, `idempotency_key = "<orderKey>:<sequential>"`, append-only negative-sequential refunds, `PAYMENT_FAILURE_RATE` + `50ms` simulated latency, all 3 endpoints, `PaymentSagaListener` + DLT, outbox relay/metrics, concurrency/idempotency/decline tests. |

**Gate 3:** All 3 modules pass `go build`, `go vet`, `go test`, and Docker image builds.

---

## Phase 4 — Platform Integration & Ops Files (2 Parallel Agents)

| Agent | Owns | Changes |
|---|---|---|
| Agent J | `docker-compose.yml`, `scripts/dev-stack.ps1`, `observability/grafana/dashboards/platform.json` | Point all 9 `apps` services' `build.context` to `./ecommerce-platform-go`; right-size memory limits (`192M`–`256M`); update `dev-stack.ps1` to build/run Go binaries; update Grafana panels 8 & 9 for Go heap & DB pool metrics. |
| Agent K | `.github/workflows/ci.yml`, `k8s/base/*.yaml`, `deploy/deploy.sh`, `deploy/docker-compose.ec2.yml` | Replace `java` CI job with `go` job (`go build`/`vet`/`test`); remove Maven from `images` job & `deploy.sh`; update K8s comments/sizing (keeping `jdbc:` compatibility); validate manifests with `kubeconform -strict -summary k8s/base/` and Compose with `docker compose config --quiet`. |

*Note:* Keep `ecommerce-platform/` completely untouched.

**Gate 4:** `docker compose config --quiet`, `kubeconform -strict -summary k8s/base/`, and `docker compose --profile apps build` all succeed.

---

## Phase 5 — Full Docker Engine End-to-End Verification Gate

Run against the live Go stack on local Docker Engine:

```powershell
# 1. Start core data plane + observability + all 9 Go services
docker compose --profile apps --profile observability up -d --build
docker compose ps

# 2. Load data (Olist CSVs if available, else synthetic) + create admin + reindex search
python scripts/generate_synthetic_olist.py --out data/olist
python scripts/load_olist.py --source data/olist
python scripts/create_admin.py
# Login as admin and POST http://localhost:8080/api/products/reindex

# 3. Core end-to-end checks (all through gateway :8080)
python scripts/smoke_test.py                                # expect 18/18 PASS
python scripts/saga_demo.py                                 # expect CONFIRMED
$env:PAYMENT_FAILURE_RATE="1.0"; docker compose --profile apps up -d payment-service
python scripts/saga_demo.py --expect-fail                   # expect AWAITING_PAYMENT -> CANCELED
Remove-Item Env:PAYMENT_FAILURE_RATE; docker compose --profile apps up -d payment-service

# 4. Performance, search lag, and distributed tracing
python scripts/cache_benchmark.py                           # verifies catalog::* flush & hits
python scripts/measure_search_lag.py --samples 5            # verifies catalog -> Kafka -> ES
python scripts/show_trace.py                                # verifies Zipkin trace & order.key

# 5. CDC & Warehouse
docker compose --profile cdc up -d kafka-connect
python scripts/register_connectors.py
python warehouse/etl/cdc_sink.py --drain
python scripts/measure_cdc_lag.py --samples 5

# 6. Check Grafana / Prometheus metrics
# Open http://localhost:3001 (all 9 panels populated) and http://localhost:9091/targets (all UP)
```

Record measured Go numbers (RSS per service, image sizes, startup time, `smoke_test`, `cache_benchmark`, `measure_search_lag`, `measure_cdc_lag`) alongside the Java baseline in [measurements.md](measurements.md), and log the Go port decision in [decisions.md](decisions.md).

---

## Risk Register & Rollback Plan

| Risk | Mitigation |
|---|---|
| `HS256` vs `HS384` JWT mismatch breaks all auth | Exact byte-length algorithm selector in `user-service` + accept `HS256`/`HS384`/`HS512` in all verifiers; covered by cross-service test vectors. |
| GORM marshals `decimal` as quoted string | Set `decimal.MarshalJSONWithoutQuotes = true` globally in every service's `main.go`; asserted in `smoke_test.py` and unit tests. |
| `catalog::` prefix mismatch breaks `cache_benchmark.py` | Explicitly verified in Phase 2 integration test + `cache_benchmark.py` in Phase 5. |
| Kafka double-encodes outbox JSON string | Outbox publisher sends raw `[]byte(event.Payload)` directly via `kafka.Message{Value: ...}`; verified by `search-service` and saga tests. |
| Docker RAM pressure (~7.4 GiB host) | Go services drop JVM overhead by ~4–5 GiB; serialize heavy integration tests during Phases 2–3. |
| Regression in Go services vs Java baseline | **`ecommerce-platform/` is untouched.** Rollback is changing `build.context` back to `./ecommerce-platform` in `docker-compose.yml` and running `docker compose --profile apps up -d --build`. |
