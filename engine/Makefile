include .env
export

.PHONY: migrate-up migrate-down migrate-create

MIGRATE = go run -tags postgres github.com/golang-migrate/migrate/v4/cmd/migrate

migrate-up:
	$(MIGRATE) \
		-path ./migrations \
		-database "$(POSTGRES_DSN)" \
		up

migrate-down:
	$(MIGRATE) \
		-path ./migrations \
		-database "$(POSTGRES_DSN)" \
		down

migrate-create:
	$(MIGRATE) \
		-path ./migrations \
		create -ext sql -dir ./migrations -seq $(name)

run:
	go run ./cmd/main.go

test:
	go test ./... -v