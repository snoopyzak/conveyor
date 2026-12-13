DB_URL ?= postgres://conveyor:conveyor@localhost:55432/conveyor?sslmode=disable

.PHONY: build test test-db up down bench lint

build:
	go build -o bin/conveyor ./cmd/conveyor

# Starts a throwaway PostgreSQL for the integration tests.
test-db:
	docker run -d --rm --name conveyor-testdb -e POSTGRES_USER=conveyor -e POSTGRES_PASSWORD=conveyor \
		-e POSTGRES_DB=conveyor -p 55432:5432 postgres:17-alpine

test:
	CONVEYOR_TEST_DATABASE_URL="$(DB_URL)" go test -race -count=1 ./...

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)

bench: build
	./bin/conveyor bench --database-url "$(DB_URL)" --jobs 20000 --workers 4 --concurrency 25

up:
	docker compose up --build -d
	@echo "dashboard  http://localhost:8080"
	@echo "grafana    http://localhost:3000"
	@echo "prometheus http://localhost:9090"

# Stops the demo stack and deletes its database volume.
down:
	docker compose down --volumes
