BINARY_NAME=metrics-pipeline
VERSION=1.0.0

.PHONY: build test run clean docker benchmark

build:
	go build -ldflags="-X main.version=$(VERSION)" -o bin/server cmd/server/main.go
	go build -ldflags="-X main.version=$(VERSION)" -o bin/client cmd/client/main.go

test:
	go test -v ./...

bench:
	go test -bench=. -benchmem ./...

run:
	go run cmd/server/main.go -config config.json

client:
	go run cmd/client/main.go -mode http -rate 1000 -duration 30s

docker-build:
	docker build -t $(BINARY_NAME):$(VERSION) .

docker-run:
	docker-compose up -d

docker-stop:
	docker-compose down

clean:
	rm -rf bin/
	rm -rf data/
	docker-compose down --volumes

deps:
	go mod download
	go mod tidy

lint:
	golangci-lint run

format:
	gofmt -s -w .
	goimports -w .

install-tools:
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	go install golang.org/x/tools/cmd/goimports@latest

.DEFAULT_GOAL := build