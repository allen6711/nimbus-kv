.PHONY: build test bench lint clean docker run-local

BIN_DIR := bin
SERVER_BIN := $(BIN_DIR)/nimbus-server
CLI_BIN := $(BIN_DIR)/nimbus-cli

build: $(SERVER_BIN) $(CLI_BIN)

$(SERVER_BIN):
	@mkdir -p $(BIN_DIR)
	go build -ldflags="-s -w" -o $@ ./cmd/nimbus-server

$(CLI_BIN):
	@mkdir -p $(BIN_DIR)
	go build -ldflags="-s -w" -o $@ ./cmd/nimbus-cli

test:
	go test -race -count=1 ./...

test-unit:
	go test -race -count=1 ./internal/...

test-integration:
	go test -race -count=1 -tags=integration ./tests/integration/...

bench:
	go test -bench=. -benchmem -run=^$$ ./internal/storage/...

lint:
	go vet ./...
	gofmt -l . | tee /dev/stderr | (! read)

clean:
	rm -rf $(BIN_DIR) data/

docker:
	docker build -t nimbus-kv:latest -f deploy/docker/Dockerfile .

run-local: build
	./$(SERVER_BIN) --data-dir ./data --port 7070

run-cluster:
	docker compose -f deploy/docker/compose.yml up --build
