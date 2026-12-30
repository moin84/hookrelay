.PHONY: migrate sqlc test-race run-local smoke
migrate:
	docker compose run --rm --build migrate

sqlc:
	CGO_ENABLED=0 go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.28.0 generate

test-race:
	go test -race ./...

run-local:
	docker compose build ingest-svc migrate
	docker compose up -d --no-build --wait

smoke:
	python3 tools/smoke.py
