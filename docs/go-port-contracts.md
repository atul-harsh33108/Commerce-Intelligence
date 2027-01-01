# Go Port Wire-Compatibility Contracts

Exhaustive, authoritative specification extracted directly from the 9 Java services in
`ecommerce-platform/`, `config-repo/*.yml`, `scripts/*.py`, and `observability/`. Every Go service
must satisfy these contracts verbatim so the storefront, CDC pipeline, Python scripts, and
observability stack work without changes.

---

## 1. Cross-Service Platform Standards

### 1.1 JWT Signing & Verification
- **Config keys:** `app.jwt.secret` (min 32 chars), `app.jwt.issuer` (`"ecommerce"`), `app.jwt.expiration-minutes` (`60`, i.e., `3600` s).
  - Dev secret (`application-dev.yml`): `dev-only-signing-key-not-used-anywhere-else-0123456789` (**54 bytes**)
  - Test secret (`catalog-service/src/test/resources/application-test.yml`): `test-only-signing-key-not-used-anywhere-else-0123456789` (**55 bytes**)
  - Prod secret (`application-prod.yml`): `${JWT_SECRET}` (no default)
- **Secret encoding:** Raw UTF-8 bytes (`[]byte(secret)`), **not** base64-decoded.
- **HMAC algorithm selection (matching `jjwt 0.13.0` `Keys.hmacShaKeyFor`):**
  - `32–47` bytes → **`HS256`**
  - `48–63` bytes → **`HS384`** *(both dev and test secrets select **`HS384`**!)*
  - `≥ 64` bytes → **`HS512`**
  - Verifiers must accept `HS256`, `HS384`, and `HS512` (reject `none` and all asymmetric algorithms) and verify `iss == app.jwt.issuer` plus `exp`.
- **Claims:**
  - `sub` (string): `user.username`
  - `iss` (string): `"ecommerce"`
  - `role` (string): `"USER"` or `"ADMIN"` (mapped internally to `ROLE_<role>`)
  - `uid` (int64 JSON number): `user.id`
  - `iat` (Unix seconds): issue time
  - `exp` (Unix seconds): `iat + expirationMinutes * 60`
- **Service-side `Authorization` header parsing:**
  - Read `Authorization`; must start with exact `"Bearer "` prefix; trim remainder.
  - Missing/invalid/expired tokens leave the request **anonymous** (never reject in the JWT parser middleware itself); route authorization decides `401` vs `200`.
  - Services **ignore** `X-Auth-User`, `X-Auth-User-Id`, and `X-Auth-Role` for authorization (only the JWT is trusted).

### 1.2 Standard Error Envelope (`ErrorResponse`)
`Content-Type: application/json`; `fieldErrors` is **omitted when null/empty** (all other fields always present):
```json
{
  "timestamp": "2026-01-01T12:00:00.123456Z",
  "status": 400,
  "error": "Bad Request",
  "message": "Request validation failed.",
  "path": "/api/products",
  "fieldErrors": {
    "price": "price must be greater than 0"
  }
}
```
- **Exact security error messages on domain services (`user`, `catalog`, `inventory`, `order`, `payment`, `search`):**
  - `401 Unauthorized`: `"Authentication required. Send a valid Bearer token."`
  - `403 Forbidden`: `"You do not have permission to perform this action."`
- **Exact 401 error messages on `api-gateway`:**
  - Missing/malformed token: `"A bearer token is required for this endpoint"`
  - Invalid/expired token: `"The bearer token is invalid or has expired"`

### 1.3 JSON Serialization Rules
- **Timestamps:** ISO-8601 UTC (`RFC3339Nano`, e.g., `"2026-01-01T12:00:00.123456Z"`).
- **Decimals:** JSON **numbers** (e.g., `59.90` / `35.00`), **never** quoted strings (`"59.90"`). `smoke_test.py` compares `order["items"][0]["unitPrice"] == product["price"]`.
- **Nullable DTO fields:** Serialize explicitly as JSON `null` (do **not** use `omitempty` on response DTOs). Only `ErrorResponse.fieldErrors` uses `omitempty`.
- **Unknown fields:** Ignored on inbound HTTP JSON and Kafka event JSON.

### 1.4 Actuator, Metrics & Tracing Conventions
- Public on every service: `/actuator/health`, `/actuator/health/**` (`/liveness`, `/readiness`), `/actuator/prometheus`, `/error`.
- `ADMIN`-only on domain services: `/actuator/**`.
- Gateway serves `/actuator/**` **only** on isolated management port `:9090` (including `/actuator/gateway/routes`).
- Health endpoints return JSON with `{"status":"UP", ...}` (`show-details: always`).
- Tracing: W3C `traceparent`, sampling `1.0` in dev, Zipkin v2 endpoint `${ZIPKIN_ENDPOINT:http://localhost:9411/api/v2/spans}`.
- **CRITICAL Zipkin span contract (`scripts/show_trace.py`):**
  - Service name: `order-service`
  - Span name for order creation: **`http post /api/orders`** (exact lowercase match)
  - Span tag: `order.key` set to the created `orderKey`
- **Prometheus SLO buckets** (`http_server_requests_seconds_bucket`): `0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5` seconds.

### 1.5 Shared Transactional Outbox Schema & Rules (`catalog`, `inventory`, `order`, `payment`)
`V2__outbox.sql` + `V3__outbox_traceparent.sql`:
```sql
CREATE TABLE outbox_events (
    event_id       UUID PRIMARY KEY,
    aggregate_type VARCHAR(40)  NOT NULL,
    aggregate_id   VARCHAR(64)  NOT NULL,
    event_type     VARCHAR(80)  NOT NULL,
    topic          VARCHAR(120) NOT NULL,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ,
    attempts       INTEGER      NOT NULL DEFAULT 0,
    last_error     VARCHAR(500),
    traceparent    VARCHAR(64)
);
CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_aggregate ON outbox_events (aggregate_type, aggregate_id, created_at);
```
- **Kafka message format:** key = `aggregate_id` (UTF-8), value = raw `payload` JSON bytes (never double-encoded), headers = `event-id` (`event_id` UUID string), `event-type`, and a **single** W3C `traceparent` header.
- **Kafka producer settings:** `acks=all`, idempotent, retries=3, sync send timeout 10 s, NO `__TypeId__` header.
- **Kafka consumer settings:** `auto-offset-reset=earliest`, manual commit per record (`RECORD`), retry backoff `initial=500ms`, `multiplier=2.0`, `maxInterval=4000ms`, `maxAttempts=3`; non-retryable JSON/argument errors go straight to `<source_topic>.<consumer_group>.DLT` on the **same partition**.
- **Topic provisioning:** Broker has `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`; every service ensures its owned topics and DLTs exist on startup (`3` partitions, replication factor `1`).
- **Prometheus gauge:** `outbox_pending` = `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`.
- **Stuck-event warning:** Every `60s` (initial delay `60s`), log `ERROR` for unpublished rows older than `5 minutes`.

---

## 2. Control Plane & API Gateway

### 2.1 `config-server` (`:8888`)
- Reads `CONFIG_REPO` (default `../config-repo`; strip optional `file:` prefix).
- Precedence: `{service}-{profile}.yml` > `application-{profile}.yml` > `{service}.yml` > `application.yml`.
- Exposes `/actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness`, `/actuator/info`, `/actuator/env`, `/actuator/prometheus`.
- Key env vars: `CONFIG_REPO`, `SPRING_PROFILES_ACTIVE` (`native`), `ZIPKIN_ENDPOINT`.

### 2.2 `discovery-server` (`:8761`)
- In-memory registry, lease renewal `10s`, lease expiration `30s`, eviction interval `5s`, self-preservation `false` locally.
- Does **not** fetch from `config-server`.
- Exposes `/eureka/apps*`, `/` status UI, `/actuator/health*`, `/actuator/info`, `/actuator/prometheus`.

### 2.3 `api-gateway` (`:8080` traffic, `:9090` management)

**Routes (evaluated top-to-bottom, first match wins):**

| # | Route ID | Target | Path Predicate | Filters | Timeouts |
|---:|---|---|---|---|---|
| 1 | `user-service` | `lb://user-service` | `/api/auth/**`, `/api/users/**` | Redis Lua rate limiter: `5/s` replenish, `10` burst, `1` token/req, key = remote IP (ignore `X-Forwarded-For`) | 2 s connect / 10 s response |
| 2 | `catalog-service` | `lb://catalog-service` | `/api/products/**`, `/api/categories/**` | — | 2 s / 10 s |
| 3 | `inventory-service` | `lb://inventory-service` | `/api/inventory/**` | — | 2 s / 10 s |
| 4 | `order-service` | `lb://order-service` | `/api/orders/**`, `/api/carts/**` | — | 2 s / 10 s |
| 5 | `payment-service` | `lb://payment-service` | `/api/payments/**` | — | 2 s / 10 s |
| 6 | `search-service` | `lb://search-service` | `/api/search/**` | — | 2 s / 10 s |
| 7 | `analytics-agent-health` | `${AGENT_URL:http://localhost:8000}` | `/api/analytics/health` | `SetPath=/health` | 2 s / 10 s |
| 8 | `analytics-agent` | `${AGENT_URL:http://localhost:8000}` | `/api/analytics/**` | `RewritePath=/api/analytics/(?<seg>.*)` → `/api/<seg>`, remove `Content-Length` (SSE) | 2 s connect / **120 s** response |

**Public Route List (all 11 entries — matched by exact HTTP method + path glob):**
1. `POST /api/auth/register`
2. `POST /api/auth/login`
3. `GET /api/products`
4. `GET /api/products/*`
5. `GET /api/products/key/*`
6. `POST /api/products/bulk`
7. `GET /api/categories`
8. `GET /api/inventory`
9. `GET /api/inventory/*`
10. `GET /api/search`
11. `GET /api/search/**`

*(Note: `/api/analytics/health` and `/api/analytics/**` are **NOT** public — they require a valid JWT.)*

**Header handling:**
- Unconditionally strip incoming `X-Auth-User`, `X-Auth-User-Id`, `X-Auth-Role` (log `WARN` if forged).
- On authenticated requests, inject `X-Auth-User` (`sub`), `X-Auth-Role` (`role`), `X-Auth-User-Id` (`uid`, if non-null), and **keep `Authorization` untouched**.

**CORS:**
- `allowed-origins`: `${CORS_ALLOWED_ORIGINS:http://localhost:3000,http://localhost:5173,http://localhost:4173}`
- `allowed-methods`: `GET, POST, PUT, PATCH, DELETE, OPTIONS`
- `allowed-headers`: `Authorization, Content-Type, Accept, X-Idempotency-Key`
- `exposed-headers`: `Content-Type`
- `allow-credentials`: `false`
- `max-age`: `3600`

**Global HTTP client pool:** `connect-timeout: 2s`, `response-timeout: 10s`, `max-life-time: 10s`, `max-idle-time: 5s`.

**Management port `:9090`:** `health,info,refresh,env,loggers,metrics,gateway,prometheus` (unrestricted `/actuator/gateway/routes`).

### 2.4 Key `config-repo/*.yml` Service Defaults

| Service | Port | DB URL (dev default) | Pool Max | Notable Settings |
|---|---:|---|---:|---|
| `user-service` | 8081 | `jdbc:postgresql://localhost:5433/userdb` | 10 | `conn-timeout: 3000ms` |
| `catalog-service` | 8082 | `jdbc:postgresql://localhost:5434/catalogdb` | 10 | `outbox.batch-size: 500`, `poll: 500ms`, `cache-ttl: PT10M` |
| `inventory-service` | 8083 | `jdbc:postgresql://localhost:5435/inventorydb` | 16 | `outbox.batch-size: 100`, `poll: 500ms`, group `inventory-service` |
| `order-service` | 8084 | `jdbc:postgresql://localhost:5436/orderdb` | 20 | `outbox.batch-size: 100`, `poll: 500ms`, `saga.timeout: PT2M` |
| `payment-service` | 8085 | `jdbc:postgresql://localhost:5437/paymentdb` | 10 | `PAYMENT_FAILURE_RATE: 0.0`, `latency: PT0.05S` |
| `search-service` | 8086 | *(none)* | — | `ELASTICSEARCH_URIS: http://localhost:9200`, `conn: 2s`, `socket: 5s`, `facet-size: 25` |

---

## 3. `user-service` (`:8081`)

### 3.1 Schema (`userdb`, `V1__init.sql`)
Table `users`:
- `id BIGSERIAL PRIMARY KEY`
- `username VARCHAR(100) NOT NULL UNIQUE` (`uk_users_username`)
- `email VARCHAR(200) NOT NULL UNIQUE` (`uk_users_email`)
- `password VARCHAR(100) NOT NULL` (bcrypt cost 10)
- `role VARCHAR(20) NOT NULL DEFAULT 'USER' CHECK (role IN ('USER', 'ADMIN'))`
- `customer_key VARCHAR(64) UNIQUE` (`uk_users_customer_key`)
- `customer_unique_key VARCHAR(64)`, `city VARCHAR(100)`, `state VARCHAR(4)`, `zip_prefix VARCHAR(12)`
- `version BIGINT NOT NULL DEFAULT 0`, `created_at TIMESTAMPTZ NOT NULL DEFAULT now()`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT now()`
- Indexes: `idx_users_username`, `idx_users_customer_unique_key`, `idx_users_state`.

### 3.2 Auth & Timing-Safe Login
- Unknown username during login **must** still run `bcrypt.CompareHashAndPassword` against dummy hash `$2a$10$7EqJtq98hPqEX7fNZaFWoOa1H2vB5S2gzE8Vh0e6xN2n1Q3mLpQ3K` before returning `401` (`"Invalid username or password."`).
- Registration always assigns `role = "USER"` (ignores any client-supplied role).

### 3.3 Endpoints

| Method | Path | Auth | Request / Validation | Response |
|---|---|---|---|---|
| `POST` | `/api/auth/register` | Public | `username` (3..100, non-blank), `email` (valid email, ≤200), `password` (8..72) | `201` `UserResponse` (`409` `"Username '<u/>' is taken."`, `"That email address is already registered."`, or `"That username or email is already taken."`) |
| `POST` | `/api/auth/login` | Public | `username` (non-blank), `password` (non-blank) | `200` `{"token","tokenType":"Bearer","expiresIn":3600,"username","role"}` (`401` `"Invalid username or password."`) |
| `GET` | `/api/users/me` | `USER`, `ADMIN` | Uses JWT `sub` | `200` `UserResponse` (`404` `"No user named <u>"`) |
| `GET` | `/api/users/{id}` | `ADMIN` | Path `id` (int64) | `200` `UserResponse` (`404` `"No user with id <id>"`) |

`UserResponse`:
```json
{
  "id": 1,
  "username": "alice",
  "email": "alice@example.com",
  "role": "USER",
  "customerKey": null,
  "city": null,
  "state": null
}
```

---

## 4. `catalog-service` (`:8082`)

### 4.1 Schema (`catalogdb`, `V1`–`V3`)
Table `products`:
- `id BIGSERIAL PRIMARY KEY`, `product_key VARCHAR(64) NOT NULL UNIQUE` (`uk_products_product_key`), `name VARCHAR(200) NOT NULL`
- `category_key VARCHAR(100)` (Portuguese), `category VARCHAR(100)` (English)
- `price NUMERIC(12,2)`, `weight_g`, `length_cm`, `height_cm`, `width_cm`, `photos_qty` (nullable ints)
- `active BOOLEAN NOT NULL DEFAULT TRUE`, `version BIGINT NOT NULL DEFAULT 0`, `created_at`/`updated_at TIMESTAMPTZ NOT NULL DEFAULT now()`
- Indexes: `idx_products_category_active ON products (category) WHERE active`, `idx_products_category_price ON products (category, price)`.
Plus `outbox_events` (`V2`–`V3`, Section 1.5).

### 4.2 Endpoints

| Method | Path | Auth | Params / Body | Response |
|---|---|---|---|---|
| `GET` | `/api/products/{id}` | Public | Path `id` (int64) | `200` `ProductResponse` (even if `active=false`); `404` `"No product with id <id>"` |
| `GET` | `/api/products/key/{productKey}` | Public | Path `productKey` | `200` `ProductResponse`; `404` `"No product with key <key>"` |
| `POST` | `/api/products/bulk` | Public | `{"productKeys": [...]}` | `200` `ProductResponse[]` (empty `[]` if null/empty; does not filter `active`; omits missing) |
| `GET` | `/api/products` | Public | `category`, `maxPrice`, `page` (0), `size` (20), `sort` (`id,asc`, repeatable `field,asc\|desc`) | `200` `PageResponse<ProductResponse>` (filters `active = true`) |
| `GET` | `/api/categories` | Public | — | `200` `string[]` (distinct non-null categories where `active=true`, sorted ASC) |
| `POST` | `/api/products` | `ADMIN` | `ProductRequest` (`productKey` ≤64 required, `name` ≤200 required, `category` ≤100 nullable, `price` >0 nullable, int dims nullable) | `201`, `Location: /api/products/<id>`, `ProductResponse`; `409` duplicate key |
| `PUT` | `/api/products/{id}` | `ADMIN` | Path `id`, `ProductRequest` (still validates `productKey`, does NOT overwrite `productKey`/`categoryKey`/`active`) | `200` `ProductResponse`; `404` missing; `409` optimistic lock conflict |
| `DELETE` | `/api/products/{id}` | `ADMIN` | Path `id` (soft delete: `active=false`) | `204` empty body; `404` missing |
| `POST` | `/api/products/reindex` | `ADMIN` | `batchSize` (default `500`, clamp `1..2000`) | `200` `{"queued": <count>}` (writes `ProductUpdated` outbox row for **all** products incl. inactive) |

`ProductResponse` (excludes `categoryKey`, `version`, `createdAt`, `updatedAt`):
```json
{
  "id": 1, "productKey": "aaa111", "name": "health_beauty #aaa111",
  "category": "health_beauty", "price": 59.90, "weightGrams": 300,
  "lengthCm": null, "heightCm": null, "widthCm": null, "photosQty": 2, "active": true
}
```
`PageResponse<T>`: `{"content":[...],"page":0,"size":20,"totalElements":3,"totalPages":1}`.

### 4.3 Redis Cache-Aside Keys & Eviction Matrix
- Null values are **never** cached. Emit Prometheus `cache_gets_total{result="hit|miss"}`.
- Keys (exact `catalog::` prefix required by `scripts/cache_benchmark.py`):
  - `catalog::product:id::<id>` — TTL `PT10M` (10 min), plain JSON `ProductResponse`
  - `catalog::product:key::<productKey>` — TTL `PT10M` (10 min), plain JSON `ProductResponse`
  - `catalog::catalog:categories::all` — TTL `PT1H` (1 hour), plain JSON `string[]`
- Eviction:
  - `create` → `DEL catalog::catalog:categories::*`
  - `update(id)` → `DEL catalog::product:id::<id>` + `DEL catalog::product:key::*`
  - `delete(id)` → `DEL catalog::product:id::<id>` + `DEL catalog::product:key::*` + `DEL catalog::catalog:categories::*`

### 4.4 Kafka Event (`ProductUpdated`)
- Topic: `ecommerce.product.updated` (3 partitions, RF 1), `aggregate_type = "Product"`, `aggregate_id = productKey`, `event_type = "ProductUpdated"`.
```json
{
  "productKey": "aaa111", "productId": 1, "name": "health_beauty #aaa111",
  "category": "health_beauty", "categoryPt": "beleza_saude", "price": 59.90,
  "weightGrams": 300, "photosQty": 2, "active": true, "occurredAt": "2026-01-01T12:00:00.123456Z"
}
```

### 4.5 Ported Integration Test Contract (13 Cases from `ProductApiIntegrationTest`)
1. `GET /api/products/{id}` → `200`, numeric `price`.
2. `GET /api/products/999999` → `404` standard envelope.
3. `GET /api/products?size=2` → `totalElements=3`, `totalPages=2`, `content.len=2`.
4. `GET /api/products?category=health_beauty&maxPrice=20.00` → `totalElements=1`, `ccc333`.
5. `GET /api/categories` → `["computers_accessories", "health_beauty"]`.
6. `POST /api/products/bulk` with `["aaa111","nope","bbb222"]` → length 2.
7. `POST /api/products` no token → `401`.
8. `POST /api/products` `USER` token → `403`.
9. `POST /api/products` forged `X-Auth-Role: ADMIN` (no token) → `401`.
10. `POST /api/products` `ADMIN` token → `201` + `Location` + persisted.
11. `POST /api/products` duplicate `productKey` → `409`.
12. `POST /api/products` invalid body (`""`, `""`, `-1`) → `400` with `fieldErrors.{productKey,name,price}`.
13. `DELETE /api/products/{id}` `ADMIN` token → `204`, DB row still present with `active=false`, browse shows `totalElements=2`.

---

## 5. `search-service` (`:8086`)

No database — stateless Elasticsearch 8 read model.

### 5.1 Elasticsearch Index `products`
- Settings (`product-settings.json`): `number_of_shards: 1`, `number_of_replicas: 0`, char filter `underscore_to_space` (`_ => " "`), analyzer `product_analyzer` (`char_filter: ["underscore_to_space"]`, `tokenizer: "standard"`, `filter: ["lowercase", "asciifolding"]`).
- Mapping:
  - `productKey`: `keyword` (also ES `_id`)
  - `productId`: `long`
  - `name`: `text` (`product_analyzer`)
  - `category`: `text` (`product_analyzer`) + subfield `keyword`
  - `categoryPt`: `text` (`product_analyzer`) + subfield `keyword`
  - `searchText`: `text` (`product_analyzer`) — non-blank `[name, category, categoryPt]` joined by `" "`
  - `price`: `scaled_float` (`scaling_factor: 100`)
  - `weightGrams`: `integer`, `photosQty`: `integer`, `active`: `boolean`
  - `indexedAt`: `date` format `uuuu-MM-dd'T'HH:mm:ss.SSSXXX` (e.g. `2026-01-01T12:00:00.123Z`)
- Startup `IndexInitializer`: respects `app.search.recreate-index-on-start` (default `false`). Never drops an existing index when `false`; creates index with both settings and explicit mappings in one call when absent.

### 5.2 Kafka Consumer & Endpoints
- Consumes `ecommerce.product.updated`, group `search-service`, DLT `ecommerce.product.updated.search-service.DLT` (3 partitions, RF 1). Never deletes docs when `active == false`; upserts with `active: false`.
- Endpoints (all public):
  - `GET /api/search?q=&category=&maxPrice=&includeInactive=false&page=0&size=20` (`size` clamped `1..100`, `track_total_hits: true`):
    - `must`: `match_all` if `q` blank, else `multi_match` on `["category^3", "name^2", "categoryPt", "searchText"]` (`type: "best_fields"`, `fuzziness: "AUTO"`, `prefix_length: 1`, `operator: "or"`).
    - `filter`: optional `term category.keyword`, optional `range price.lte`, `term active: true` (unless `includeInactive=true`).
    - `aggs`: `categories` terms on `category.keyword` (`size: 25`).
    - Response: `{"query", "results": [{"productKey","productId","name","category","categoryPt","price","active","score"}], "categories": [{"value","count"}], "totalHits", "page", "size", "totalPages"}`.
  - `GET /api/search/suggest?q=&limit=10` (`limit` clamped `1..50`): `size: 0`, `multi_match` on `["category", "categoryPt"]` (`fuzziness: "AUTO"`, `prefix_length: 1`), `categories` terms agg (`size: limit`), no `active` filter. Returns `string[]`.
  - `GET /api/search/status`: returns `{"documents": <count>, "index": "products"}`.
- Errors: ES unreachable → `503 Service Unavailable`, header `Retry-After: 5`, `"Search is temporarily unavailable. Browsing is unaffected."`.

---

## 6. `inventory-service` (`:8083`)

### 6.1 Schema (`inventorydb`, `V1`–`V3`)
- `stock_items`: `id BIGSERIAL PK`, `product_key VARCHAR(64) NOT NULL UNIQUE`, `quantity_on_hand INT NOT NULL CHECK >= 0`, `quantity_reserved INT NOT NULL DEFAULT 0 CHECK (quantity_reserved >= 0 AND quantity_reserved <= quantity_on_hand)`, `version BIGINT NOT NULL DEFAULT 0`, `created_at`/`updated_at TIMESTAMPTZ`.
- `reservations`: `id BIGSERIAL PK`, `order_key VARCHAR(64) NOT NULL`, `product_key VARCHAR(64) NOT NULL`, `quantity INT NOT NULL`, `status VARCHAR(20) NOT NULL CHECK (status IN ('RESERVED','CONFIRMED','RELEASED'))`, `created_at`/`updated_at TIMESTAMPTZ`, `UNIQUE (order_key, product_key)`.
- `processed_events`: `event_id VARCHAR(100) PK`, `event_type VARCHAR(80) NOT NULL`, `processed_at TIMESTAMPTZ NOT NULL DEFAULT now()`.
Plus `outbox_events` (`V2`–`V3`, Section 1.5).

### 6.2 Endpoints
| Method | Path | Auth | Body / Params | Response |
|---|---|---|---|---|
| `GET` | `/api/inventory/{productKey}` | Public | Path `productKey` | `200` `{"productKey","onHand","reserved","available"}` (`404` missing) |
| `GET` | `/api/inventory` | Public | Query `productKeys` (repeated or comma-sep) | `200` `StockResponse[]` |
| `POST` | `/api/inventory/reserve` | `USER`, `ADMIN` | `{"orderKey","lines":[{"productKey","quantity">=1}]}` | `200` `{"orderKey","linesReserved"}`; `409` `InsufficientStock` (`fieldErrors`: `{productKey, requested, available}` as strings); `503` + `Retry-After: 1` optimistic lock exhausted |
| `POST` | `/api/inventory/release/{orderKey}` | `USER`, `ADMIN` | Path `orderKey` | `200` `{"orderKey","linesReserved":<released>}` |
| `POST` | `/api/inventory/confirm/{orderKey}` | `USER`, `ADMIN` | Path `orderKey` | `200` `{"orderKey","linesReserved":<confirmed>}` |

- **Concurrency & idempotency:** Sort `lines` ascending by `productKey` to prevent deadlocks; check existing `reservations` for `orderKey` first; retry optimistic lock conflicts up to 4 attempts (`25ms`, multiplier `2.0`).

### 6.3 Kafka Saga (`group: inventory-service`)
- **Owned topics:** `ecommerce.inventory.reserved`, `ecommerce.inventory.failed`.
- **Owned DLTs:** `ecommerce.order.placed.inventory-service.DLT`, `ecommerce.payment.completed.inventory-service.DLT`, `ecommerce.order.cancelled.inventory-service.DLT`.
- **Event ID:** Header `event-id`, fallback `"<EventType>:<orderKey>"`. Guard via atomic `INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING`.
- **Handlers:**
  1. `ecommerce.order.placed` (`{orderKey, totalAmount, lines, occurredAt}`): reserve in sub-tx/savepoint. Success → outbox `InventoryReserved` (`{orderKey, amount: totalAmount, linesReserved, occurredAt}`). `InsufficientStock` → roll back reserve sub-tx, commit `processed_events` + outbox `InventoryFailed` (`{orderKey, productKey, reason, occurredAt}`).
  2. `ecommerce.payment.completed`: `confirm(orderKey)` (`on_hand -= qty`, `reserved -= qty`, `status = CONFIRMED`).
  3. `ecommerce.order.cancelled`: `release(orderKey)` (`reserved -= qty`, `status = RELEASED`).

---

## 7. `order-service` (`:8084`)

*(Note: gateway routes `/api/carts/**` to `order-service`, but no cart endpoints/tables exist in the Java reference.)*

### 7.1 Schema (`orderdb`, `V1`–`V3`)
- `orders`: `id BIGSERIAL PK`, `order_key VARCHAR(64) NOT NULL UNIQUE`, `customer_key VARCHAR(64)`, `user_id BIGINT`, `status VARCHAR(24) NOT NULL`, `failure_reason VARCHAR(255)`, `total_amount NUMERIC(12,2) NOT NULL DEFAULT 0`, `purchased_at`, `approved_at`, `delivered_carrier_at`, `delivered_customer_at`, `estimated_delivery_at`, `reserved_at`, `paid_at`, `compensated_at` (`TIMESTAMPTZ`), `version BIGINT NOT NULL DEFAULT 0`, `created_at`/`updated_at TIMESTAMPTZ`.
- `order_items`: `id BIGSERIAL PK`, `order_id BIGINT NOT NULL REFERENCES orders(id) ON DELETE CASCADE`, `line_no INT NOT NULL`, `product_key VARCHAR(64) NOT NULL`, `seller_key VARCHAR(64)`, `quantity INT NOT NULL DEFAULT 1 CHECK > 0`, `unit_price NUMERIC(12,2) NOT NULL`, `freight_amount NUMERIC(12,2) NOT NULL DEFAULT 0`, `shipping_limit_at TIMESTAMPTZ`, `UNIQUE (order_id, line_no)`.
- **`OrderStatus` (American spelling `CANCELED`):** `CREATED`, `APPROVED`, `PROCESSING`, `INVOICED`, `SHIPPED`, `DELIVERED`, `UNAVAILABLE`, `PENDING`, `AWAITING_PAYMENT`, `CONFIRMED`, `CANCELED`.
Plus `outbox_events` (`V2`–`V3`, Section 1.5).

### 7.2 Endpoints & Business Rules
| Method | Path | Auth | Notes |
|---|---|---|---|
| `POST` | `/api/orders` | `USER`, `ADMIN` | `lines`: 1..50 items, `productKey` non-blank, `quantity` 1..100. Calls `catalog-service` `POST /api/products/bulk`. Flat `15.00` freight per line (`lineTotal = unitPrice*qty + 15.00`, `totalAmount = sum(lineTotal)`). Sets span `http post /api/orders` + tag `order.key`. Returns `201`, `Location: /api/orders/key/<orderKey>`, `OrderResponse` with `status: "PENDING"`. |
| `GET` | `/api/orders/{id}` | Owner or `ADMIN` | `403` `"This order belongs to someone else."` if non-owner & non-admin. |
| `GET` | `/api/orders/key/{orderKey}` | Owner or `ADMIN` | Same ownership check. |
| `GET` | `/api/orders/me` | `USER`, `ADMIN` | `PageResponse<OrderResponse>` sorted by `created_at DESC`, with `"items": []`. |
| `POST` | `/api/orders/key/{orderKey}/confirm` | `ADMIN` | Synchronous `InventoryGateway.confirm`, sets `CONFIRMED`. |
| `POST` | `/api/orders/key/{orderKey}/cancel` | `USER`, `ADMIN` | Query `reason` (default `"Cancelled by request"`). `403` if already `CONFIRMED`. Calls `InventoryGateway.release`, sets `CANCELED`. |

`OrderResponse`: `{"id","orderKey","customerKey","userId","status","failureReason","totalAmount","purchasedAt","estimatedDeliveryAt","deliveredCustomerAt","items":[{"lineNo","productKey","sellerKey","quantity","unitPrice","freightAmount","lineTotal"}]}`.

### 7.3 HTTP Clients & Resilience Configuration
- Timeouts: `connect: 2000ms`, `read: 3000ms`. Forward inbound `Authorization` header verbatim.
- Aspect order: **`CircuitBreaker(Retry(call))`** (breaker outer, retry inner).
- `catalog` CB: window `20`, min calls `10`, failure rate `50%`, slow call `2s` / `60%`, open wait `10s`, half-open `3` calls. Fallback → `503` + `Retry-After: 5`.
- `inventory` CB: identical thresholds, **ignores `OutOfStockException` (409)**. Fallback → `503` + `Retry-After: 5`.
- `catalog` & `inventory` Retry: `max-attempts: 3`, `wait: 200ms`, backoff `×2`, jitter `0.5` (`inventory` ignores 409).
- `inventoryCompensation` (`release`/`confirm`): **no CB**, Retry `max-attempts: 5`, `wait: 500ms`, backoff `×2`; log ERROR & return `0` if exhausted.
- Export Prometheus gauge `resilience4j_circuitbreaker_state{name="catalog|inventory",state="open"}`.

### 7.4 Kafka Saga (`group: order-service`) & Recovery Job
- **Owned topics:** `ecommerce.order.placed`, `ecommerce.order.confirmed`, `ecommerce.order.cancelled`.
- **Owned DLTs:** `ecommerce.{inventory.reserved,inventory.failed,payment.completed,payment.failed}.order-service.DLT`.
- **Transitions (state-machine idempotent; unknown `orderKey` logged & ignored):**
  - `InventoryReserved`: `PENDING` → `AWAITING_PAYMENT` (`reserved_at = now`).
  - `InventoryFailed`: `cancel("Out of stock: " + reason, needsRelease = false)`.
  - `PaymentCompleted`: `CONFIRMED` → ignore; `CANCELED` → log ERROR (refund owed); else `CONFIRMED` (`paid_at = approved_at = now`) + outbox `OrderConfirmed`.
  - `PaymentFailed`: `cancel("Payment failed: " + reason, needsRelease = true)` + outbox `OrderCancelled`.
  - `cancel()` truncates DB `failure_reason` to 255 chars; emits full `reason` in `OrderCancelled`.
- **`OrderRecoveryJob`:** Every `30s` (initial `30s`), cancels `PENDING`/`AWAITING_PAYMENT` orders older than `PT2M`, passing `needsRelease = (status == AWAITING_PAYMENT)`.

### 7.5 Ported Test Contract (8 Cases from `OutboxAtomicityTest`)
1. `orderAndEventCommitTogether`
2. `rollbackLosesBoth`
3. `publishFailureLeavesTheEventRecoverable`
4. `theEventIsPublishedOnRecovery`
5. `publishedEventsAreNotResent`
6. `appendOutsideATransactionIsRefused`
7. `unserialisablePayloadFailsAtWriteTime`
8. `eventsAreKeyedByAggregate`

---

## 8. `payment-service` (`:8085`)

### 8.1 Schema (`paymentdb`, `V1`–`V3`)
Table `payments`:
- `id BIGSERIAL PK`, `order_key VARCHAR(64) NOT NULL`, `payment_sequential INT NOT NULL DEFAULT 1`
- `method VARCHAR(24) NOT NULL` (`CREDIT_CARD | BOLETO | VOUCHER | DEBIT_CARD | NOT_DEFINED`)
- `installments INT NOT NULL DEFAULT 1`, `amount NUMERIC(12,2) NOT NULL CHECK >= 0`
- `status VARCHAR(20) NOT NULL CHECK (status IN ('CAPTURED','DECLINED','REFUNDED'))`
- `failure_reason VARCHAR(255)`
- **`idempotency_key VARCHAR(96) NOT NULL UNIQUE` (`uk_payments_idempotency`)** = `"<orderKey>:<sequential>"`
- `version BIGINT NOT NULL DEFAULT 0`, `created_at`/`updated_at TIMESTAMPTZ`.
*(NOTE: NOT unique on `order_key` — orders can have multiple sequential payments and append-only refund rows.)*
Plus `outbox_events` (`V2`–`V3`, Section 1.5).

### 8.2 Endpoints & Fault Injection
| Method | Path | Auth | Notes |
|---|---|---|---|
| `POST` | `/api/payments` | `USER`, `ADMIN` | Body: `{"orderKey","sequential">=1,"method","installments">=1,"amount">0}`. Idempotent on `orderKey:sequential` (use savepoint or `ON CONFLICT DO NOTHING` + re-select). Sleeps `PT0.05S`; declines if `rand < PAYMENT_FAILURE_RATE`. Returns `200` `PaymentResponse`. |
| `GET` | `/api/payments/order/{orderKey}` | `USER`, `ADMIN` | Ordered by `payment_sequential ASC`; `404` if empty. |
| `POST` | `/api/payments/order/{orderKey}/refund` | `ADMIN` | Query `reason` (default `"Saga compensation"`). Append-only new row with `payment_sequential = -original.sequential`, `idempotency_key = "<orderKey>:-<seq>"`, `status = "REFUNDED"`. Returns `200` `PaymentResponse`. |

`PaymentResponse`: `{"id","orderKey","sequential","method","installments","amount","status","failureReason","createdAt"}`.

### 8.3 Kafka Saga (`group: payment-service`)
- **Owned topics:** `ecommerce.payment.completed`, `ecommerce.payment.failed`.
- **Owned DLT:** `ecommerce.inventory.reserved.payment-service.DLT`.
- Consumes `ecommerce.inventory.reserved` → calls `pay(orderKey, sequential=1, CREDIT_CARD, installments=1, amount=event.amount)`.
  - `CAPTURED` → outbox `PaymentCompleted` (`{orderKey, paymentId, amount, occurredAt}`).
  - `DECLINED` → outbox `PaymentFailed` (`{orderKey, reason, occurredAt}`, fallback `"Declined"`). Does not throw.

---

## 9. External Script & CDC Verification Matrix

| Script | Key Contract Requirements |
|---|---|
| `scripts/smoke_test.py` | 18 checks through `:8080`: auth 401/201/200/401, `/api/users/me`, `/api/products?size=25`, `/api/inventory/{k}`, `POST /api/orders` (`PENDING`, exact numeric `unitPrice == price`), poll `CONFIRMED`, stock `onHand -= 2`, 2nd user `403`, `GET /api/payments/order/{k}` (`CAPTURED`, len 1), replay `POST /api/payments` returns same `id` with len still 1. |
| `scripts/saga_demo.py` | Tracks `PENDING → AWAITING_PAYMENT → CONFIRMED`; with `PAYMENT_FAILURE_RATE=1.0 --expect-fail`, MUST observe `AWAITING_PAYMENT` before `CANCELED`, and stock must return to `before` counts. |
| `scripts/create_admin.py` | Inserts/updates `users` on `:5433` with `$2a$10$...` bcrypt hash of `admin-dev-password`. Go bcrypt must verify `$2a$` hashes. |
| `scripts/show_trace.py` | Queries Zipkin `serviceName=order-service&spanName=http%20post%20%2Fapi%2Forders&limit=10`, checks `orderKey` appears in trace JSON, and expects async Kafka/outbox spans under the same `traceId`. |
| `scripts/cache_benchmark.py` | Calls `GET localhost:8082/api/products/{id}` directly (must return 200 every time); flushes Redis via `catalog::*`; reads `INFO stats` and Postgres `pg_stat_database`. |
| `scripts/measure_search_lag.py` | Logs in as admin, `PUT localhost:8082/api/products/{id}`, polls `GET localhost:8080/api/search?q=<marker>&size=1` until `totalHits > 0`. |
| `scripts/measure_cdc_lag.py` | Updates `catalogdb.products` directly and polls MySQL `dw.dim_product.product_name`. |
| `scripts/load_olist.py` | Bulk-loads all 5 Postgres DBs using `ON CONFLICT` against exact table/column/unique-constraint names. |
| `scripts/register_connectors.py` | Registers Debezium connectors on `catalog.public.products`, `user.public.users` (excluding `password`), `order.public.orders`, `order.public.order_items`. |
