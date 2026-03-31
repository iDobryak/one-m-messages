COMPOSE := docker compose -f infra/docker-compose.yml
ifneq (,$(wildcard .env))
include .env
export
endif

CLIENT_NAME ?= c
AUTH_TOKEN ?= replace-me-bulk-token
SINGLE_CLIENT_AUTH_TOKEN ?= replace-me-single-client-token
SERVER_URL ?= http://localhost:8080/ingest
START_SEQ_NO ?= 1000
PARALLEL_CLIENTS ?= 10
MAX_INFLIGHT_PER_WORKER ?= 1
TOTAL_RATE ?= 1000
TOTAL_MESSAGES ?= 10000
LOG_EVERY ?= 1000
AUTOTUNE_TARGET_RATE ?= 10000
AUTOTUNE_MAX_CLIENTS ?= 100
AUTOTUNE_START_RATE ?= 100
AUTOTUNE_RATE_STEP ?= 100
AUTOTUNE_MAX_RATE ?= 20000
AUTOTUNE_ROUND_SECONDS ?= 8
AUTOTUNE_WARMUP_SECONDS ?= 2
AUTOTUNE_PROGRESS_INTERVAL_SECONDS ?= 2

.PHONY: up down restart logs ps urls health smoke-client smoke-client-fast smoke-clients-n smoke-clients-total-rate smoke-clients-autotune smoke-clients-capacity smoke-ingest smoke-sink client-example require-bulk-token require-single-client-token

require-bulk-token:
	@if [ "$(AUTH_TOKEN)" = "replace-me-bulk-token" ]; then \
	  printf "%s\n" "Set AUTH_TOKEN in .env or pass AUTH_TOKEN=... to make."; \
	  exit 1; \
	fi

require-single-client-token:
	@if [ "$(SINGLE_CLIENT_AUTH_TOKEN)" = "replace-me-single-client-token" ]; then \
	  printf "%s\n" "Set SINGLE_CLIENT_AUTH_TOKEN in .env or pass SINGLE_CLIENT_AUTH_TOKEN=... to make."; \
	  exit 1; \
	fi

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

restart:
	$(COMPOSE) down
	$(COMPOSE) up -d

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

urls:
	@printf "%s\n" "ingest-gateway: http://localhost:8080/healthz"
	@printf "%s\n" "pseudo-clickhouse: http://localhost:8123/healthz"
	@printf "%s\n" "prometheus: http://localhost:9090"
	@printf "%s\n" "grafana: http://localhost:3000"
	@printf "%s\n" "writer metrics: http://localhost:9102/metrics"

health:
	@curl -fsS http://localhost:8080/healthz && printf "\n"
	@curl -fsS http://localhost:8123/healthz && printf "\n"
	@curl -fsS http://localhost:9102/healthz && printf "\n"

smoke-ingest: require-single-client-token
	curl -fsS \
	  -H 'Content-Type: application/json' \
	  -H 'Authorization: Bearer $(SINGLE_CLIENT_AUTH_TOKEN)' \
	  -d '{"seq_no":1,"cur_id":100,"value":42}' \
	  http://localhost:8080/ingest
	@printf "\n"

smoke-sink:
	curl -fsS http://localhost:8123/metrics | head -n 20

smoke-client: require-single-client-token
	python3 -m clients.test_client.app \
	  --client-name cli0000001 \
	  --auth-token $(SINGLE_CLIENT_AUTH_TOKEN) \
	  --server-url http://localhost:8080/ingest \
	  --start-seq-no 1000 \
	  --messages-per-second 10 \
	  --total-messages 20

smoke-client-fast: require-single-client-token
	python3 -m clients.test_client.app \
	  --client-name cli0000001 \
	  --auth-token $(SINGLE_CLIENT_AUTH_TOKEN) \
	  --server-url http://localhost:8080/ingest \
	  --start-seq-no 1000 \
	  --max-speed \
	  --log-every 1000 \
	  --total-messages 10000

smoke-clients-n: require-bulk-token
	python3 -m clients.test_client.app \
	  --client-name $(CLIENT_NAME) \
	  --auth-token $(AUTH_TOKEN) \
	  --server-url $(SERVER_URL) \
	  --start-seq-no $(START_SEQ_NO) \
	  --parallel-clients $(PARALLEL_CLIENTS) \
	  --max-inflight-per-worker $(MAX_INFLIGHT_PER_WORKER) \
	  --max-speed \
	  --log-every $(LOG_EVERY) \
	  --total-messages $(TOTAL_MESSAGES)

smoke-clients-total-rate: require-bulk-token
	python3 -m clients.test_client.app \
	  --client-name $(CLIENT_NAME) \
	  --auth-token $(AUTH_TOKEN) \
	  --server-url $(SERVER_URL) \
	  --start-seq-no $(START_SEQ_NO) \
	  --parallel-clients $(PARALLEL_CLIENTS) \
	  --max-inflight-per-worker $(MAX_INFLIGHT_PER_WORKER) \
	  --total-rate $(TOTAL_RATE) \
	  --log-every $(LOG_EVERY) \
	  --total-messages $(TOTAL_MESSAGES)

smoke-clients-autotune: require-bulk-token
	python3 -m clients.test_client.app \
	  --client-name $(CLIENT_NAME) \
	  --auth-token $(AUTH_TOKEN) \
	  --server-url $(SERVER_URL) \
	  --start-seq-no $(START_SEQ_NO) \
	  --parallel-clients 1 \
	  --max-inflight-per-worker $(MAX_INFLIGHT_PER_WORKER) \
	  --autotune-target-rate $(AUTOTUNE_TARGET_RATE) \
	  --autotune-max-clients $(AUTOTUNE_MAX_CLIENTS) \
	  --autotune-round-seconds $(AUTOTUNE_ROUND_SECONDS) \
	  --autotune-warmup-seconds $(AUTOTUNE_WARMUP_SECONDS) \
	  --autotune-progress-interval-seconds $(AUTOTUNE_PROGRESS_INTERVAL_SECONDS) \
	  --log-every $(LOG_EVERY)

smoke-clients-capacity: require-bulk-token
	python3 -m clients.test_client.app \
	  --client-name $(CLIENT_NAME) \
	  --auth-token $(AUTH_TOKEN) \
	  --server-url $(SERVER_URL) \
	  --start-seq-no $(START_SEQ_NO) \
	  --parallel-clients 1 \
	  --max-inflight-per-worker $(MAX_INFLIGHT_PER_WORKER) \
	  --autotune-discover-capacity \
	  --autotune-max-clients $(AUTOTUNE_MAX_CLIENTS) \
	  --autotune-start-rate $(AUTOTUNE_START_RATE) \
	  --autotune-rate-step $(AUTOTUNE_RATE_STEP) \
	  --autotune-max-rate $(AUTOTUNE_MAX_RATE) \
	  --autotune-round-seconds $(AUTOTUNE_ROUND_SECONDS) \
	  --autotune-warmup-seconds $(AUTOTUNE_WARMUP_SECONDS) \
	  --autotune-progress-interval-seconds $(AUTOTUNE_PROGRESS_INTERVAL_SECONDS) \
	  --log-every $(LOG_EVERY)

client-example:
	@printf "%s\n" "python3 -m clients.test_client.app --client-name cli0000001 --auth-token <single-client-token> --server-url http://localhost:8080/ingest --start-seq-no 1000 --max-speed --log-every 1000 --total-messages 10000"
