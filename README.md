# HAProxy + Lua over Kafka: production-oriented package

## Что внутри

### External / gateway
- `prod-gateway/prod-external-haproxy.cfg`
- `prod-gateway/prod-kafka_http_gateway.lua`
- `prod-gateway/Dockerfile.gateway`
- `prod-gateway/docker-compose.gateway.yml`
- `prod-gateway/certs/public.pem` — self-signed demo certificate

### Internal
- `prod-internal/prod-internal-haproxy.cfg`
- `prod-internal/prod-kafka_worker.lua`
- `prod-internal/Dockerfile.internal`
- `prod-internal/docker-compose.internal.yml`

## Что именно усилено по сравнению с MVP

### External gateway
- TLS termination на `:8443`
- rate-limit по IP через stick-table
- запрет `Transfer-Encoding: chunked` для API-RPC пути
- hard limit на request body: 1 MiB
- readiness probe `/readyz`, которая реально проверяет Kafka Bridge через `GET /openapi`
- `Idempotency-Key` или `X-Request-Id` используется как `request_id`
- reply consumer создаётся до публикации request, чтобы не потерять ответ
- DLQ публикация при bridge/produce/reply timeout ошибках

### Internal gateway / worker
- manual offset commit через Bridge API только после успешной обработки батча
- dedupe cache по `request_id` с TTL
- readiness probe `/readyz`, завязанная на состояние worker loop
- DLQ для битых envelope
- ограничение response body size
- whitelist response headers при возврате наружу

## Предпосылки

1. У вас уже есть **Kafka Bridge**, доступный как `kafka-bridge:8080` в сети Docker `dmz_net`, либо вы меняете первый аргумент в `lua-load-per-thread` в обоих HAProxy-конфигах.
2. В Kafka уже существуют topics:
   - `dmz.http.requests`
   - `dmz.http.responses`
   - `dmz.http.dlq`
3. Создайте общую сеть между DMZ и internal compose:

```bash
docker network create dmz_net
```

## Как запускать

### 1) External gateway

```bash
cd prod-gateway
docker compose -f docker-compose.gateway.yml build
docker compose -f docker-compose.gateway.yml up -d
```

### 2) Internal stack

```bash
cd prod-internal
docker compose -f docker-compose.internal.yml build
docker compose -f docker-compose.internal.yml up -d
```

## Проверка

Health external:

```bash
curl -k https://127.0.0.1:8443/healthz
curl -k https://127.0.0.1:8443/readyz
```

Health internal:

```bash
curl http://127.0.0.1:8405/healthz
curl http://127.0.0.1:8405/readyz
```

Пример запроса:

```bash
curl -k https://127.0.0.1:8443/api/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-0001' \
  --data '{"ping":"pong"}'
```

## Что ещё стоит сделать перед реальным prod

- вынести self-signed cert и поставить нормальный TLS
- поставить отдельный reverse proxy / ingress перед Kafka Bridge
- ограничить доступ к Bridge по сети
- включить TLS/SASL/ACL между Bridge и Kafka
- вынести DLQ и request/response topics в отдельные retention policy
- добавить observability: Prometheus, structured logs, correlation dashboards
- протестировать restart semantics Bridge и поведение при duplicate delivery
- провести нагрузочный тест: per-request consumer на внешнем gateway дороже обычного HTTP proxy

## Важное ограничение архитектуры

Это production-**oriented**, но всё ещё не «идеальный high-throughput RPC proxy». Самое узкое место здесь — **reply consumer на каждый внешний запрос**. Для средних нагрузок и жёстко контролируемого DMZ-паттерна это рабочая схема, но для действительно больших QPS лучше выносить request/reply orchestration из HAProxy Lua в отдельный сервис.
