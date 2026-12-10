GO ?= go
BIN := bin/rookguard

.PHONY: build test vet image e2e-setup e2e clean

build:
	CGO_ENABLED=0 $(GO) build -trimpath -o $(BIN) ./cmd/rookguard

test:
	$(GO) test ./...

vet:
	gofmt -l . | (! grep .) && $(GO) vet ./...

image: build
	docker build --target prebuilt -t rookguard:dev .

# Needs KUBECONFIG pointing at a throwaway cluster; see test/e2e/README.md.
e2e-setup:
	test/e2e/setup.sh
	kubectl apply -f test/e2e/writer.yaml

e2e: build
	test/e2e/run.sh

clean:
	rm -rf bin
