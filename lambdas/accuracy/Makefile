# GOARCH=arm64 for Lambda (Graviton); `make build GOARCH=amd64` for the local benchmark on x86.
GOARCH ?= arm64

build:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -tags lambda.norpc -trimpath -ldflags="-s -w" -o dist/bootstrap .

test:
	go vet ./...
	go test -race -count=1 ./...

# Used by `sam build` (template.yaml: BuildMethod makefile).
build-AccuracyFunction:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -tags lambda.norpc -trimpath -ldflags="-s -w" -o $(ARTIFACTS_DIR)/bootstrap .

.PHONY: build test build-AccuracyFunction
