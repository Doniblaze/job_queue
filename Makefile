.PHONY: build test run clean lint docker-up docker-down producer

# Build all binaries
build:
	go build -o bin/server ./cmd/server
	go build -o bin/producer ./cmd/producer

# Run tests
test:
	go test -v -race -count=1 ./...

# Run server locally (requires Redis on localhost:6379)
run:
	go run ./cmd/server -redis-addr localhost:6379 -concurrency 10

# Run the example producer
producer:
	go run ./cmd/producer

# Docker development environment
docker-up:
	docker compose up -d redis server

docker-down:
	docker compose down -v

# Run demo producer in Docker
docker-demo:
	docker compose run --rm producer

# Clean build artifacts
clean:
	rm -rf bin/

# Run linter
lint:
	golangci-lint run ./...

# Format code
fmt:
	gofmt -w .

# Download dependencies
deps:
	go mod download
	go mod tidy
