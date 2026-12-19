# syntax=docker/dockerfile:1.29@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# --platform=$BUILDPLATFORM keeps the Go toolchain native; cross-compilation
# to TARGETARCH is handled by `go build` itself, no QEMU required.
FROM --platform=$BUILDPLATFORM golang:1.27.5-trixie@sha256:7431b4b97b9492df0caa432bb1ea7f2c82c7018d2f7a19ae682695d521b74ac2 AS builder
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

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=builder /out/intermission /usr/local/bin/intermission
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/intermission"]
