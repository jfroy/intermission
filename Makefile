CONTROLLER_GEN ?= go tool controller-gen
# renovate: datasource=github-releases depName=kubernetes-sigs/controller-tools extractVersion=^envtest-v(?<version>.+)$
ENVTEST_K8S_VERSION ?= 1.35.0

.PHONY: all generate manifests test build image

all: generate manifests test build

generate:
	$(CONTROLLER_GEN) object paths=./api/...

manifests:
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:dir=config/crd

test:
	KUBEBUILDER_ASSETS="$$(go tool setup-envtest use $(ENVTEST_K8S_VERSION) -p path)" \
		go test -race ./...

build:
	go build -o bin/intermission ./cmd/intermission

image:
	docker build -t ghcr.io/jfroy/intermission:dev .
