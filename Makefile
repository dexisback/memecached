GO ?= go
COMPOSE ?= docker compose
BINDIR ?= bin

BINARIES := memcached mcrouter mcsqueal loadgen

.PHONY: all fmt vet unit-test e2e test build docker-build up down logs clean

all: test build

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

unit-test: vet
	$(GO) test -race -v ./internal/...

e2e:
	$(GO) test -v ./test/e2e/...

test: unit-test e2e

build:
	@mkdir -p $(BINDIR)
	$(GO) build -v -o $(BINDIR)/memcached ./cmd/memcached
	$(GO) build -v -o $(BINDIR)/mcrouter ./cmd/mcrouter
	$(GO) build -v -o $(BINDIR)/mcsqueal ./cmd/mcsqueal
	$(GO) build -v -o $(BINDIR)/loadgen ./cmd/loadgen

docker-build:
	$(COMPOSE) build

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

clean:
	rm -rf $(BINDIR)
