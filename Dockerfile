# syntax=docker/dockerfile:1.27

ARG GO_VERSION=1.27
ARG DEBIAN_VERSION=trixie

# --platform=$BUILDPLATFORM keeps the Go toolchain native; cross-compilation
# to TARGETARCH is handled by `go build` itself, no QEMU required.
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-${DEBIAN_VERSION} AS builder
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
    go build -trimpath \
    -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/intermission ./cmd/intermission

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=builder /out/intermission /usr/local/bin/intermission
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/intermission"]
