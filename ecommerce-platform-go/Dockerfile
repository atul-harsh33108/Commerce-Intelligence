# One multi-stage Dockerfile for all nine Go services, selected by build arg MODULE.
#
#   docker build --build-arg MODULE=config-server -t ecommerce/config-server:go-local ./ecommerce-platform-go
#
# Mirrors ecommerce-platform/Dockerfile's single-file principle without requiring an external
# build step before docker build.

FROM golang:1.27-alpine AS builder

# Fail loudly if MODULE is omitted rather than building an arbitrary directory.
ARG MODULE
RUN test -n "$MODULE" || (echo "MODULE build-arg is required" && exit 1)

WORKDIR /src

# Download dependencies first so layer caching stays warm across source edits.
COPY ${MODULE}/go.mod ${MODULE}/go.sum ./
RUN go mod download

COPY ${MODULE}/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/server

FROM alpine:3.21

# curl is installed for Compose healthchecks (busybox wget's HTTP error exit codes differ).
RUN apk add --no-cache ca-certificates curl \
    && addgroup -S app && adduser -S -G app app

WORKDIR /app
USER app

COPY --from=builder --chown=app:app /out/app ./app

ARG MODULE
LABEL org.opencontainers.image.title=${MODULE}

ENTRYPOINT ["/app/app"]
