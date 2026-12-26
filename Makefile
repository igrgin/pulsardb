UNIT_PACKAGES := ./cmd/... ./convert/... ./internal/...
INTEGRATION_PACKAGES := ./test/integration/...
# Include new, untracked source files. Protobuf output is checked in.
GO_SOURCES := find . -type d \( -name .git -o -name vendor \) -prune -o \
	-type f -name '*.go' ! -name '*.pb.go'

.PHONY: setup build fmt check-fmt check test test-integration test-race test-restart verify

build:
	go build -o bin/pulsardb ./cmd

setup:
	go version
	@go env CGO_ENABLED | grep -qx 1 || { echo "Race checks require CGO_ENABLED=1"; exit 1; }
	@command -v "$$(go env CC | cut -d ' ' -f 1)" >/dev/null || { echo "Install a C compiler for race checks"; exit 1; }
	go mod download
	go mod verify

fmt:
	$(GO_SOURCES) -exec gofmt -w {} +

check-fmt:
	@files="$$($(GO_SOURCES) -exec gofmt -l {} +)" || exit 1; \
	if [ -n "$$files" ]; then printf 'Run make fmt to format\n%s\n' "$$files"; exit 1; fi

test:
	go test -count=1 $(UNIT_PACKAGES)

check: check-fmt build
	go vet ./...
	go test -race -count=1 $(UNIT_PACKAGES)

# Run one package at a time on a shared host. CI selects one per runner.
test-integration:
	go test -p 1 -count=1 -timeout 15m $(INTEGRATION_PACKAGES)

test-race:
	go test -race -p 1 -count=1 -timeout 30m ./...

test-restart:
	go test -count=3 -timeout 15m -run '^(TestFullClusterShutdownAndRestart|TestRapidRestarts|TestAllNodesRestart)$$' ./test/integration/raft

verify: check test-integration
