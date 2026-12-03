# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.26.10-bookworm AS compiled
WORKDIR /src
ARG BUILDARCH
ARG TARGETARCH
RUN if [ "$BUILDARCH:$TARGETARCH" = amd64:arm64 ]; then \
        apt-get update && apt-get install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross \
        && rm -rf /var/lib/apt/lists/*; \
    fi
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS
ARG COMPONENT
ARG VERSION=development
ARG GOMAXPROCS=2
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    case "$COMPONENT" in \
        management) package=./combined; export CGO_ENABLED=1; \
            case "$BUILDARCH:$TARGETARCH" in amd64:amd64|arm64:arm64) export CC=gcc;; amd64:arm64) export CC=aarch64-linux-gnu-gcc;; *) exit 1;; esac ;; \
        signal|relay) package=./$COMPONENT; export CGO_ENABLED=0 ;; \
        *) echo "Unsupported component: $COMPONENT" >&2; exit 1 ;; \
    esac; \
    GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -trimpath -p "$GOMAXPROCS" \
        -ldflags "-s -w -X github.com/netbirdio/netbird/version.version=$VERSION" \
        -o /netbird "$package"

FROM ubuntu:24.04 AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ARG COMPONENT
ARG VERSION=development
ARG REVISION=unknown
LABEL org.opencontainers.image.title="netbird-ha-${COMPONENT}" \
      org.opencontainers.image.source="https://github.com/TheroDev-Corp/netbird-HA" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=compiled /netbird /usr/local/bin/netbird
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/netbird"]
