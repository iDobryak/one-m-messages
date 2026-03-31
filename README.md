# one_m_messages

Локальный MVP стенд для ingestion-контура:

```text
test-client
  -> ingest-gateway
  -> Redpanda Pandaproxy
  -> writer
  -> pseudo-clickhouse
```

`pseudo-clickhouse` не хранит данные. Он принимает батчи, считает метрики и сразу забывает сообщения.

## Что уже есть

- HTTP клиент с параметрами `client_name`, `messages_per_second`, `total_messages`
- HTTP ingest-gateway с аутентификацией по токену
- публикация событий в Redpanda через REST
- writer, читающий события через REST consumer
- pseudo-clickhouse sink с метриками
- Prometheus
- Grafana с автопровиженингом datasource и dashboard

## Быстрый старт

Требование:
- установлен Docker с `docker compose`

Поднять локальный стенд:

```bash
cp .env.example .env
cp configs/clients.example.yaml configs/clients.yaml
$EDITOR .env configs/clients.yaml
make up
```

Проверить состояние:

```bash
make ps
make urls
make health
```

Отправить один smoke-запрос:

```bash
make smoke-ingest
```

Запустить тестового клиента:

```bash
make smoke-client
```

Запустить клиента на максимальной скорости:

```bash
make smoke-client-fast
```

Запустить одновременно несколько клиентов:

```bash
make smoke-clients-n
```

Запустить несколько клиентов с общим rate:

```bash
make smoke-clients-total-rate
```

Запустить autotune для поиска нужного числа клиентов под целевой общий rate:

```bash
make smoke-clients-autotune
```

Запустить capacity discovery для поиска максимального устойчивого throughput:

```bash
make smoke-clients-capacity
```

Переопределить параметры через `make` переменные:

```bash
make smoke-clients-total-rate PARALLEL_CLIENTS=100 TOTAL_RATE=100000
```

Посмотреть логи:

```bash
make logs
```

Остановить стенд:

```bash
make down
```

## Схема Данных

```text
load client(s)
  -> ingest-gateway
  -> Redpanda Pandaproxy
  -> Redpanda topic ingest.events
  -> writer
  -> pseudo-clickhouse
```

Поток метрик:

```text
client / ingest-gateway / writer / pseudo-clickhouse
  -> Prometheus
  -> Grafana
```

## URL

- ingest-gateway: `http://localhost:8080/healthz`
- pseudo-clickhouse: `http://localhost:8123/healthz`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`
- writer metrics: `http://localhost:9102/metrics`

## Клиенты

Локальные токены и client mapping хранятся в [configs/clients.yaml](/Users/idobryak/OpenAi/projects/one_m_messages/configs/clients.yaml), который удобно создать из [configs/clients.example.yaml](/Users/idobryak/OpenAi/projects/one_m_messages/configs/clients.example.yaml). Переменные для `make` удобно задавать через [.env.example](/Users/idobryak/OpenAi/projects/one_m_messages/.env.example).

Пример ручного запуска клиента:

```bash
python3 -m clients.test_client.app \
  --client-name cli0000001 \
  --auth-token <single-client-token> \
  --server-url http://localhost:8080/ingest \
  --start-seq-no 1000 \
  --max-speed \
  --log-every 1000 \
  --total-messages 10000 \
  --metrics-port 9201
```

Пример одновременного запуска `10` клиентов:

```bash
python3 -m clients.test_client.app \
  --client-name c \
  --auth-token <bulk-client-token> \
  --server-url http://localhost:8080/ingest \
  --start-seq-no 1000 \
  --parallel-clients 10 \
  --max-speed \
  --log-every 1000 \
  --total-messages 10000
```

Пример одновременного запуска `10` клиентов с общим потоком `1000 msg/s`:

```bash
python3 -m clients.test_client.app \
  --client-name c \
  --auth-token <bulk-client-token> \
  --server-url http://localhost:8080/ingest \
  --start-seq-no 1000 \
  --parallel-clients 10 \
  --total-rate 1000 \
  --log-every 1000 \
  --total-messages 10000
```

Эквивалент через `make`:

```bash
make smoke-clients-total-rate \
  PARALLEL_CLIENTS=10 \
  MAX_INFLIGHT_PER_WORKER=1 \
  TOTAL_RATE=1000 \
  TOTAL_MESSAGES=10000
```

Пример autotune под цель `10000 msg/s`:

```bash
make smoke-clients-autotune \
  AUTOTUNE_TARGET_RATE=10000 \
  AUTOTUNE_MAX_CLIENTS=100 \
  MAX_INFLIGHT_PER_WORKER=1 \
  AUTOTUNE_ROUND_SECONDS=8 \
  AUTOTUNE_WARMUP_SECONDS=2 \
  AUTOTUNE_PROGRESS_INTERVAL_SECONDS=2
```

Пример поиска потолка системы:

```bash
make smoke-clients-capacity \
  AUTOTUNE_MAX_CLIENTS=100 \
  MAX_INFLIGHT_PER_WORKER=1 \
  AUTOTUNE_START_RATE=100 \
  AUTOTUNE_RATE_STEP=100 \
  AUTOTUNE_MAX_RATE=20000 \
  AUTOTUNE_ROUND_SECONDS=8 \
  AUTOTUNE_WARMUP_SECONDS=2 \
  AUTOTUNE_PROGRESS_INTERVAL_SECONDS=2
```

Клиентские параметры:

- `--client-name` — идентификатор клиента до 10 символов
- `--messages-per-second` — целевая скорость отправки
- `--total-rate` — общий rate на все логические клиенты вместе
- `--total-messages` — сколько ACK-нутых сообщений отправить, `0` означает бесконечный режим
- `--start-seq-no` — стартовый `seq_no`
- `--server-url` — endpoint ingest
- `--auth-token` — токен клиента
- `--metrics-port` — локальный порт метрик клиента
- `--max-speed` — отправлять максимально быстро, без искусственной паузы
- `--log-every` — как часто печатать прогресс; `0` отключает периодический прогресс-лог
- `--parallel-clients` — сколько логических клиентов запускать одновременно в одном процессе
- `--max-inflight-per-worker` — дополнительное число логических send lanes на одного worker-prefix; реализовано через дополнительные `client_name`, чтобы не ломать порядок `seq_no`
- `--autotune-target-rate` — целевой суммарный `ack/sec`, под который клиент сам подбирает число логических клиентов
- `--autotune-discover-capacity` — режим поиска максимального устойчивого суммарного `ack/sec`
- `--autotune-max-clients` — верхняя граница числа логических клиентов в autotune-режиме
- `--autotune-start-rate` — стартовый общий rate для режима поиска capacity
- `--autotune-rate-step` — на сколько увеличивать общий rate между раундами в режиме поиска capacity
- `--autotune-max-rate` — верхняя граница общего rate для режима поиска capacity
- `--autotune-round-seconds` — сколько секунд мерить один autotune-раунд
- `--autotune-warmup-seconds` — сколько секунд греть систему перед замером раунда
- `--autotune-progress-interval-seconds` — как часто печатать промежуточный статус autotune

Для повторных локальных smoke-запусков удобно задавать `--start-seq-no 1000` или выше.
`make` подхватывает локальный `.env`, поэтому токены удобнее держать там, а не в командах или истории shell.

Если `--parallel-clients > 1`, `--client-name` используется как префикс, а имена генерируются автоматически.
Для такого режима используй bulk token из локального `configs/clients.yaml`.
Если указан `--total-rate`, он делится между всеми логическими клиентами автоматически.
Если указан `--autotune-target-rate`, клиент прогоняет несколько раундов, начиная с `--parallel-clients`, и выводит лучшую найденную конфигурацию в виде числа клиентов, целевого rate на клиента, фактического `ack/sec`, средней ack latency и error ratio.
Во время autotune каждые `2s` по умолчанию печатается текущая стадия (`warmup` или `measure`), число клиентов, целевой rate на клиента, текущий `ack/sec`, средняя latency, error ratio и текущее число in-flight запросов.
Если указан `--autotune-discover-capacity`, клиент сам повышает общий rate, при необходимости увеличивает число клиентов и в конце печатает оценку capacity в виде лучшего `ack/sec`, числа клиентов и rate на одного клиента.

## Метрики

Основные endpoints:

- ingest-gateway: `http://localhost:8080/metrics`
- writer: `http://localhost:9102/metrics`
- pseudo-clickhouse: `http://localhost:8123/metrics`
- client: `http://localhost:9201/metrics`

Основные графики в Grafana:

- ingest rate
- ingest ack latency
- writer sink latency
- rows through sink
- rows per client

## Как Проверять Пропускную Способность По Звеньям

Отдельно можно проверять:

- `client -> ingest-gateway`
- `ingest-gateway -> Pandaproxy`
- `writer -> pseudo-clickhouse`
- `pseudo-clickhouse`

Первый отдельный тест для изоляции bottleneck уже добавлен:

```bash
python3 scripts/loadgen/pandaproxy_bench.py \
  --pandaproxy-url http://localhost:8082 \
  --parallel-clients 20 \
  --total-rate 500 \
  --total-messages 5000 \
  --progress-interval-seconds 2
```

Интерпретация:

- если прямой throughput в Pandaproxy намного выше end-to-end ingest throughput, bottleneck до Pandaproxy
- если direct Pandaproxy throughput почти такой же, REST publish path уже сам лимитирует систему

## Артефакты архитектуры

Точка входа:
- [artifacts/architecture/INDEX.md](/Users/idobryak/OpenAi/projects/one_m_messages/artifacts/architecture/INDEX.md)

Ключевые документы:
- [0006-pseudo-service-mvp.md](/Users/idobryak/OpenAi/projects/one_m_messages/artifacts/architecture/0006-pseudo-service-mvp.md)
- [0008-client-spec.md](/Users/idobryak/OpenAi/projects/one_m_messages/artifacts/architecture/0008-client-spec.md)
- [0009-pseudo-clickhouse-spec.md](/Users/idobryak/OpenAi/projects/one_m_messages/artifacts/architecture/0009-pseudo-clickhouse-spec.md)
- [0011-local-http-transport-step.md](/Users/idobryak/OpenAi/projects/one_m_messages/artifacts/architecture/0011-local-http-transport-step.md)
- [0012-observability-bootstrap.md](/Users/idobryak/OpenAi/projects/one_m_messages/artifacts/architecture/0012-observability-bootstrap.md)
