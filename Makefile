COMPOSE ?= docker compose
PSQL = docker exec -i mini-livegraph-postgres psql -U livegraph -d livegraph -v ON_ERROR_STOP=1
BIN := bin/mini-livegraph-server

.PHONY: run schema server-bin bench load recovery tidy

run:
	$(COMPOSE) up -d --wait
	$(PSQL) < schema.sql
	go run ./cmd/server

schema:
	$(COMPOSE) up -d --wait
	$(PSQL) < schema.sql

server-bin:
	@mkdir -p bin
	go build -o $(BIN) ./cmd/server

bench: server-bin
	go run ./cmd/bench -mode all -server-bin ./$(BIN)

load:
	go run ./cmd/bench -mode load

recovery: server-bin
	go run ./cmd/bench -mode recovery -server-bin ./$(BIN)

tidy:
	go mod tidy
