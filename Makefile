.PHONY: build run test lint docker-build docker-up

build:
	CGO_ENABLED=1 go build -o bin/nexus ./cmd/nexus

run: build
	./bin/nexus

test:
	go test ./... -v -race -timeout 60s

lint:
	golangci-lint run ./...

docker-build:
	docker build -t nexus:latest .

docker-up:
	docker-compose up -d

tidy:
	go mod tidy
