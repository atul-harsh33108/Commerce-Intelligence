# AGENTS.md — Commerce Intelligence

Operating manual for coding agents and multi-agent workflows working in this repository.

> **Current Phase:** Phases 0, 1 & 2 complete (`config-server`, `discovery-server`, `api-gateway`, `user-service`, `catalog-service`, `search-service` built, live-integration-tested, race-tested in Docker, image-built, and 6-service live-smoke-tested). Ready for Phase 3 (`inventory-service`, `order-service`, `payment-service`). Never modify `ecommerce-platform/`.

---

## 1. Repository Overview & Dual-Directory Policy

Commerce Intelligence is an e-commerce microservices platform paired with a Debezium CDC → MySQL star-schema warehouse → Python LangGraph NL→SQL analytics agent, fronted by a React 19 storefront.

| Directory | Status | Purpose |
|---|---|---|
| `ecommerce-platform/` | **Frozen Java reference** | Original 9 Spring Boot 3.5.16 / Java 21 services (167 files, ~10.45K LOC) + `config-repo/`. **Do not delete or modify** during or after the Go port — it stays as a read-only reference and rollback baseline. |
| `ecommerce-platform-go/` | **Active primary Go workspace** | Go 1.27 port (Phases 0–2 complete: `go.work`, `Dockerfile`, `config-repo/`, `config-server`, `discovery-server`, `api-gateway`, `user-service`, `catalog-service`, `search-service`). Phase 3 adds `inventory-service`, `order-service`, `payment-service`; Phase 4 updates `docker-compose.yml`, `scripts/dev-stack.ps1`, `.github/workflows/ci.yml`, `k8s/base/`, and `deploy/`. |
| `warehouse/` | Active (unchanged) | MySQL 8 star schema DDL (`01_dw.sql`–`03_meta_and_grants.sql`) and Python CDC sink (`etl/cdc_sink.py`). |
| `agent/` | Active (unchanged) | Python FastAPI + LangGraph NL→SQL service (`backend/`) and stdio MCP server (`mcp_server/server.py`). `agent/frontend/` is legacy upstream UI. |
| `frontend/` | Active (unchanged) | React 19 + Vite 7 storefront; communicates exclusively through `api-gateway` on `:8080` (no Vite proxy). |
| `observability/` | Active (updated in Phase 4) | Prometheus scrape config (`prometheus.yml`), Grafana provisioning and 9-panel dashboard (`grafana/dashboards/platform.json`). |
| `scripts/` | Active (only `dev-stack.ps1` updated) | Data loaders (`load_olist.py`, `create_admin.py`), CDC (`register_connectors.py`), verification (`smoke_test.py`, `saga_demo.py`, `show_trace.py`, `cache_benchmark.py`, `measure_search_lag.py`, `measure_cdc_lag.py`). |
| `eval/` | Active (unchanged) | 33-question execution-accuracy harness (`run_eval.py`) hitting the agent through `api-gateway`. |
| `k8s/base/` | Updated in Phase 4 | 11 Kubernetes manifests (44 resources), schema-checked offline via `kubeconform -strict`. |
| `deploy/` | Updated in Phase 4 | Single-host EC2 overlay (`docker-compose.ec2.yml`), `deploy.sh`, storefront Dockerfile/nginx config. |
| `docs/` | Active | Architecture decisions, measurements, setup guides, and the Go port specification suite (`go-port-*.md`). |

---

## 2. Hard Architectural Invariants

Every agent modifying or porting any service must uphold these invariants:

1. **Bounded-context isolation (Decision D2 — no shared domain library).**
   - Each of the 9 Go services under `ecommerce-platform-go/<service>/` must be an independent Go module (`go.mod`) wired together via `go.work` for local builds only.
   - **Never** create a shared `common` / `pkg/domain` module containing entities, DTOs, event structs, or DB models. Services duplicate their own DTOs, event payloads, JWT verifier, `ErrorResponse`, and outbox implementation intentionally.
   - Producers publish JSON facts over Kafka with **no** `__TypeId__` headers; consumers deserialize into their own structs and ignore unknown fields.

2. **Exact PostgreSQL schemas & Debezium CDC compatibility.**
   - Every OLTP database runs `postgres:17-alpine` with `wal_level=logical`, `max_replication_slots=8`, `max_wal_senders=8` — one container per service (`userdb`, `catalogdb`, `inventorydb`, `orderdb`, `paymentdb`).
   - Do **not** rename tables, columns, or unique constraints. Debezium captures:
     - `public.products` (`catalog-source`, topic prefix `catalog`)
     - `public.users` (`user-source`, topic prefix `user`, excluding `public.users.password`)
     - `public.orders` and `public.order_items` (`order-source`, topic prefix `order`)
   - `scripts/load_olist.py` and `scripts/create_admin.py` write directly into these tables with `ON CONFLICT (...) DO NOTHING` / `DO UPDATE`.
   - Use embedded SQL migrations applying the exact `V1__init.sql`–`V3__outbox_traceparent.sql` DDL (never GORM `AutoMigrate` as the schema source of truth).

3. **Top Wire-Compatibility Traps (verify every single one against [docs/go-port-contracts.md](docs/go-port-contracts.md)).**
   1. **JWT HMAC algorithm selection:** `jjwt 0.13.0` selects the algorithm from the **raw UTF-8 byte length** of `app.jwt.secret` (NOT base64-decoded):
      - `32–47` bytes → `HS256`
      - `48–63` bytes → `HS384` *(the 54-byte dev secret and 55-byte test secret use **`HS384`**!)*
      - `≥ 64` bytes → `HS512`
      Signer (`user-service`) must match this rule; verifiers must accept `HS256`/`HS384`/`HS512` (reject `none` and asymmetric algorithms) and enforce `iss == "ecommerce"`.
   2. **Numeric JSON decimals & explicit `null` fields:** Prices/amounts (`price`, `amount`, `totalAmount`, `unitPrice`, `freightAmount`, `lineTotal`) serialize as JSON **numbers** (e.g., `59.90`), never quoted strings (`"59.90"`). DTOs serialize null fields explicitly as `null` — only `ErrorResponse.fieldErrors` omits when null (`omitempty`).
   3. **Redis `catalog::` key prefix:** `catalog-service` must store cache entries under `catalog::product:id::<id>`, `catalog::product:key::<productKey>`, and `catalog::catalog:categories::all`. `scripts/cache_benchmark.py` flushes cache with `redis-cli --scan --pattern 'catalog::*'`.
   4. **Zipkin exact span name & tag:** `scripts/show_trace.py` queries Zipkin specifically for `serviceName=order-service` and `spanName=http post /api/orders` (lowercase, exact match), checks for the `orderKey` (`order.key` tag) in the trace JSON, and expects W3C `traceparent` propagation across the outbox relay and Kafka hops.
   5. **Kafka topics & raw JSON payloads:** Broker runs with `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`. Each service must create its owned topics and `<source_topic>.<consumer_group>.DLT` topics on startup (3 partitions, RF 1). Outbox payloads are already JSON strings — **never** double-JSON-encode them.
   6. **`payment-service` idempotency key:** Uniqueness is on `idempotency_key = "<orderKey>:<sequential>"`, **not** on `order_key` or `order_id`. Refunds are append-only rows using negative sequential (`"<orderKey>:-<sequential>"`).
   7. **`OrderStatus` spelling:** American spelling `CANCELED` (one `L`) everywhere in DB rows, JSON responses, and checks.
   8. **Legacy env var prefixes:** `docker-compose.yml` and `k8s/base/*.yaml` pass `DB_URL=jdbc:postgresql://...` and `CONFIG_REPO=file:/config-repo`. Go config loaders must strip optional `jdbc:` and `file:` prefixes cleanly rather than crashing on startup.
   9. **Isolated management port on `api-gateway`:** Traffic is on `:8080`, actuator/metrics/health are on `:9090`. Nothing on `:8080` may route `/actuator/**`.

---

## 3. Local Environment & Docker Engine Notes

Verified on this workstation (`windows/amd64`):

- **Shell:** Windows PowerShell **5.1** (no `&&`/`||` chaining; use `;` and check `$LASTEXITCODE` / `$?`; use PowerShell cmdlets instead of POSIX utilities).
- **Go:** `go1.27.4 windows/amd64` (available on `PATH`).
- **Docker Engine:** `29.8.0`, **12 CPUs**, **~7.4 GiB total RAM** (important constraint — Go binaries drastically improve headroom over 9 JVMs).
- **Compose project name:** Explicitly `name: ecommerce-ai` in `docker-compose.yml` to avoid colliding with an unrelated `ecommerce` project on this machine. **Never** remove or rename `name: ecommerce-ai`.
- **Python / Node:** Python `3.12.10`, Node `v24.4.0`, npm `11.13.0`.
- **Java on `PATH`:** JDK `17.0.12` (whereas `ecommerce-platform/pom.xml` targets Java 21 — keep this in mind if you ever need to run the legacy Java build).
- **Credentials & `.env`:** Never commit `.env` or real API keys (`GEMINI_API_KEY`, `JWT_SECRET`). Use `.env.example` as the template.
- **No AWS provisioning:** Never run commands or add templates that create billable cloud resources.

---

## 4. Multi-Agent Coordination Rules

When executing the Go port in parallel across multiple agents:

1. **Shard strictly by service ownership.** Each subagent owns exactly one service directory (`ecommerce-platform-go/<service>/`) or one non-overlapping cross-cutting concern (e.g., `k8s/base/`, `.github/workflows/ci.yml`). No two agents edit the same file concurrently.
2. **Treat [docs/go-port-contracts.md](docs/go-port-contracts.md) as the single source of truth.** Do not invent endpoint paths, JSON field names, status codes, Kafka topics, DLT names, Redis keys, or SQL columns.
3. **Never touch `ecommerce-platform/`.** It is read-only reference material.
4. **Verify per-service with Docker Engine before integrating.** Each service agent must run `go build ./...`, `go vet ./...`, and unit/integration tests (using Dockerized Postgres/Redis/Elasticsearch/Kafka or Testcontainers for Go) inside its module before reporting done.
5. **Mind the ~7.4 GiB Docker RAM ceiling.** Avoid running 9 heavy Testcontainers suites simultaneously; run Compose infrastructure once and share isolated DBs/ports or serialize heavy container-based integration tests when needed.
6. **Final integration gate runs through the gateway.** End-to-end verification in Phase 5 always tests through `http://localhost:8080` using the existing Python scripts (`smoke_test.py`, `saga_demo.py`, `cache_benchmark.py`, `measure_search_lag.py`, `show_trace.py`, `measure_cdc_lag.py`).

---

## 5. Documentation Index

### Go Port Documentation Suite
- [docs/go-port-architecture.md](docs/go-port-architecture.md) — Target architecture, Go stack mapping, control plane design, outbox/saga diagrams, observability, containerization.
- [docs/go-port-contracts.md](docs/go-port-contracts.md) — Exhaustive wire-compatibility spec for all 9 services, `config-repo/`, DB schemas, Kafka topics, ES mappings, Redis keys, and script contracts.
- [docs/go-port-roadmap.md](docs/go-port-roadmap.md) — Phased migration roadmap, parallel multi-agent sharding, Docker Engine verification gates, and risk/rollback plan.

### Existing Platform Documentation
- [README.md](README.md) — Full platform overview, quickstart, port reference, and evaluation results.
- [docs/decisions.md](docs/decisions.md) — 19 design decisions (D1–D19) explaining why the platform is shaped the way it is.
- [docs/measurements.md](docs/measurements.md) — Baseline measured numbers from the Java implementation (for before/after Go comparison).
- [docs/data-setup.md](docs/data-setup.md) — Olist dataset setup and synthetic generator.
- [docs/agent-setup.md](docs/agent-setup.md) — NL→SQL agent setup and metadata rebuild notes.
- [docs/evaluation.md](docs/evaluation.md) — 78.8% → 97.0% NL→SQL execution-accuracy analysis.
- [docs/deployment.md](docs/deployment.md) — Single-host EC2 deployment guide.
- [docs/reflection.md](docs/reflection.md) — 25 bugs encountered and lessons learned.
