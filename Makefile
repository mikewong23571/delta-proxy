GO ?= go
CGO_ENABLED ?= 0

.PHONY: build test vet fmt-check fmt fuzz tidy

build:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -trimpath -o bin/delta-server ./cmd/delta-server
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -trimpath -o bin/delta-client ./cmd/delta-client

test:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt-check:
	@test -z "$$(gofmt -l .)" || (echo "gofmt required on:"; gofmt -l .; exit 1)

fmt:
	gofmt -w .

fuzz:
	$(GO) test ./delta -run=^$$ -fuzz=FuzzCanonicalize -fuzztime=10s
	$(GO) test ./delta -run=^$$ -fuzz=FuzzParseDocument -fuzztime=10s
	$(GO) test ./delta -run=^$$ -fuzz=FuzzSplitArray -fuzztime=10s

tidy:
	$(GO) mod tidy
