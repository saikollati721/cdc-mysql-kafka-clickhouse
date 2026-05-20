SHELL := /bin/bash
.DEFAULT_GOAL := help

ENV_FILE := .env
ifeq (,$(wildcard $(ENV_FILE)))
$(shell cp .env.example $(ENV_FILE))
endif
include $(ENV_FILE)
export

CONNECT_URL := http://localhost:8083
SOURCE_NAME := mysql-source-marketing
SINK_NAME   := clickhouse-sink-marketing

.PHONY: help
help:  ## list targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

.PHONY: plugins
plugins:  ## download the clickhouse-kafka-connect plugin into ./plugins
	@bash plugins/download.sh

.PHONY: up
up: plugins  ## start all containers
	docker compose up -d
	@echo "Waiting for services to become healthy (use 'make wait')..."

.PHONY: wait
wait:  ## block until all services are healthy
	@for svc in mysql kafka clickhouse connect; do \
		printf "waiting on %-12s " "$$svc"; \
		until [ "$$(docker inspect -f '{{.State.Health.Status}}' cdc-$$svc 2>/dev/null)" = "healthy" ]; do \
			printf "."; sleep 2; \
		done; \
		echo " healthy"; \
	done

.PHONY: register
register: wait  ## register both connectors (local)
	@bash scripts/register-connectors.sh --env local

.PHONY: reregister
reregister:  ## delete and re-register both connectors (local)
	-curl -fsS -X DELETE $(CONNECT_URL)/connectors/$(SOURCE_NAME) >/dev/null 2>&1 || true
	-curl -fsS -X DELETE $(CONNECT_URL)/connectors/$(SINK_NAME)   >/dev/null 2>&1 || true
	@sleep 2
	@$(MAKE) register

.PHONY: smoke-test
smoke-test:  ## insert/update/delete in MySQL, verify in ClickHouse
	@bash scripts/smoke-test.sh

.PHONY: connect-status
connect-status:  ## status of both connectors
	@for n in $(SOURCE_NAME) $(SINK_NAME); do \
		echo "=== $$n ==="; \
		curl -fsS $(CONNECT_URL)/connectors/$$n/status | jq .; \
	done

.PHONY: connectors
connectors:  ## list registered connectors
	@curl -fsS $(CONNECT_URL)/connectors | jq .

.PHONY: kafka-topics
kafka-topics:  ## list all kafka topics
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

TOPIC ?= mysqla.marketing.audience
.PHONY: kafka-consume
kafka-consume:  ## consume TOPIC=name (default: mysqla.marketing.audience)
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:9092 --topic $(TOPIC) --from-beginning --max-messages 15

.PHONY: ch
ch:  ## interactive clickhouse-client
	docker compose exec clickhouse clickhouse-client --user $(CLICKHOUSE_USER) --password $(CLICKHOUSE_PASSWORD) --database $(CLICKHOUSE_DB)

.PHONY: mysql
mysql:  ## interactive mysql client
	docker compose exec mysql mysql -u$(MYSQL_APP_USER) -p$(MYSQL_APP_PASSWORD) $(MYSQL_DATABASE)

SERVICE ?=
.PHONY: logs
logs:  ## tail logs (SERVICE=connect to filter)
	@if [ -n "$(SERVICE)" ]; then docker compose logs -f $(SERVICE); else docker compose logs -f; fi

.PHONY: ps
ps:  ## show container status
	docker compose ps

.PHONY: down
down:  ## stop containers, keep volumes
	docker compose down

.PHONY: nuke
nuke:  ## stop containers and delete volumes (full reset)
	docker compose down -v
	@echo "All volumes removed. Next 'make up' starts from a clean state."
