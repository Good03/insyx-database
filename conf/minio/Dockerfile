FROM golang:1.24.8-bookworm AS builder
WORKDIR /src
# Upstream MinIO RELEASE.2025-10-15T17-29-55Z and mc RELEASE.2025-08-13T08-35-41Z.
RUN git init minio && cd minio && git fetch --depth 1 https://github.com/minio/minio.git 9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a && git checkout --detach FETCH_HEAD
RUN git init mc && cd mc && git fetch --depth 1 https://github.com/minio/mc.git 7394ce0dd2a80935aded936b09fa12cbb3cb8096 && git checkout --detach FETCH_HEAD
ENV CGO_ENABLED=0
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd minio && go build -trimpath -tags kqueue -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/minio .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd mc && go build -trimpath -tags kqueue -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/mc .

FROM alpine:3.23
COPY --from=builder /out/ /usr/local/bin/
ENTRYPOINT ["minio"]
