SHELL := /bin/bash
include .env
export

COMPOSE := docker compose --env-file .env

.PHONY: help up down bootstrap register build-tools load load-stop cutover cutover-reverse \
        reconcile reset chaos-lag chaos-heal logs ps clean pgadmin pgadmin-stop \
        exp-0 exp-1 exp-2 exp-3 exp-4

help:
	@echo "Targets:"
	@echo "  up              - build & start core services (DBs, Kafka, Connect, gateway)"
	@echo "  bootstrap       - initiate Mongo replica sets, create collections"
	@echo "  register        - register Debezium connectors and sinks"
	@echo "  load            - start the loadgen (~3 QPS to the gateway)"
	@echo "  load-stop       - stop the loadgen"
	@echo "  cutover         - run orchestrator: source -> target"
	@echo "  cutover-reverse - run orchestrator: target -> source"
	@echo "  reconcile       - count + checksum source vs target"
	@echo "  chaos-lag       - pause mongo-sink to create skew"
	@echo "  chaos-heal      - resume mongo-sink"
	@echo "  exp-0..exp-4    - run the labeled experiment script"
	@echo "  down            - stop everything"
	@echo "  clean           - down + remove volumes"

up:
	$(COMPOSE) up -d --build source-postgres source-mongo target-postgres target-mongo kafka kafka-connect gateway
	@$(MAKE) -s build-tools

# Build images that aren't part of `up` (orchestrator). Rerun after editing
# orchestrator/ source code so the experiments pick up your changes.
build-tools:
	$(COMPOSE) --profile tools build orchestrator

bootstrap:
	@echo ">> initiating Mongo replica sets and creating collections..."
	@$(COMPOSE) exec -T source-mongo mongosh --quiet --file /init.js
	@$(COMPOSE) exec -T target-mongo mongosh --quiet --file /init.js
	@echo ">> waiting for Kafka Connect REST..."
	@ok=""; for i in $$(seq 1 90); do \
	  if curl -fsS http://localhost:$(CONNECT_PORT)/connectors >/dev/null 2>&1; then \
	    echo "connect ready"; ok=1; break; \
	  fi; \
	  sleep 2; \
	done; [ -n "$$ok" ] || { echo "Connect REST did not come up"; exit 1; }

register:
	@bash connect/register.sh

load:
	$(COMPOSE) --profile load up -d --build loadgen

load-stop:
	-$(COMPOSE) stop loadgen
	-$(COMPOSE) rm -f loadgen

pgadmin:
	@chmod 600 scripts/pgadmin.pgpass
	$(COMPOSE) --profile gui up -d pgadmin
	@echo "pgadmin: http://localhost:5050  (admin@local.com / admin)"

pgadmin-stop:
	-$(COMPOSE) stop pgadmin
	-$(COMPOSE) rm -f pgadmin

cutover:
	$(COMPOSE) --profile tools run --rm orchestrator cutover --tenant $(TENANT_ID) --to target

cutover-reverse:
	$(COMPOSE) --profile tools run --rm orchestrator cutover --tenant $(TENANT_ID) --to source --reverse

reconcile:
	@bash scripts/reconcile.sh

reset:
	@bash scripts/reset.sh

chaos-lag:
	@curl -fsS -X PUT http://localhost:$(CONNECT_PORT)/connectors/mongo-sink/pause && echo " mongo-sink paused"

chaos-heal:
	@curl -fsS -X PUT http://localhost:$(CONNECT_PORT)/connectors/mongo-sink/resume && echo " mongo-sink resumed"

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

down:
	$(COMPOSE) --profile load --profile tools --profile gui down

clean:
	$(COMPOSE) --profile load --profile tools --profile gui down -v

exp-0: ; @bash scripts/exp-0.sh
exp-1: ; @bash scripts/exp-1.sh
exp-2: ; @bash scripts/exp-2.sh
exp-3: ; @bash scripts/exp-3.sh
exp-4: ; @bash scripts/exp-4.sh
