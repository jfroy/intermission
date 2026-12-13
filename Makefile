CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0
ENVTEST_K8S_VERSION ?= 1.35.0

.PHONY: all generate manifests test build image

all: generate manifests test build

generate:
	$(CONTROLLER_GEN) object paths=./api/...

manifests:
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:dir=config/crd

test:
	KUBEBUILDER_ASSETS="$$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@latest use $(ENVTEST_K8S_VERSION) -p path)" \
		go test -race ./...

build:
	go build -o bin/intermission ./cmd/intermission

image:
	docker build -t ghcr.io/jfroy/intermission:dev .
