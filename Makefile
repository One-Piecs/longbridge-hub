VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.buildDate=$(BUILD_DATE)

.PHONY: build test vet verify release auth run clean

build:
	@mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags="$(LDFLAGS)" -o bin/longbridge-hub ./cmd/longbridge-hub

test:
	go test -race -count=1 ./...

vet:
	go vet ./...

# Local release gate. The checks live in scripts/verify.sh so the same command can
# be pasted into any runner; the remaining release work is artifact signing, the
# CI runner itself, and the rollback drill.
verify:
	./scripts/verify.sh

release:
	./scripts/build-release.sh

auth: build
	./bin/longbridge-hub auth

run: build
	./bin/longbridge-hub serve

clean:
	rm -rf bin dist
