# Практическая работа 5 — Debezium CDC + Мониторинг

**Модуль 4 · Kafka Connect · Задание 1 + 2**

## Архитектура

```
PostgreSQL (wal_level=logical)
       │  pgoutput / replication slot
       ▼
Kafka Connect + Debezium PostgreSQL Connector
       │  топики: dbserver1.public.users / orders
       ▼
Apache Kafka (KRaft, одиночный брокер)
       │
       ├── Go consumer → stdout (задание 1, шаг 5)
       │
       └── JMX Prometheus Agent
                 │
           Prometheus → Grafana (задание 2)
```

## Компоненты

| Сервис | Образ | Порт (localhost) | Назначение |
|---|---|---|---|
| kafka | bitnamilegacy/kafka:3.7 | 9094 | Брокер KRaft |
| postgres | postgres:16 | 5432 | Источник CDC |
| kafka-connect | ./connect (debezium/connect:2.7 + JMX agent) | 8083, 8080 | Коннектор + метрики |
| prometheus | prom/prometheus | 9090 | Сбор метрик |
| grafana | grafana/grafana | 3000 | Визуализация |
| kafka-ui | provectuslabs/kafka-ui:v0.7.0 | 8086 | Отладка |

### Взаимосвязи компонентов

- **PostgreSQL** включает `wal_level=logical` — необходимое условие CDC.
- **Debezium** подключается к PostgreSQL через replication slot (`debezium_slot`) и publication (`debezium_pub`), отслеживает изменения только в таблицах `users` и `orders`.
- Каждое изменение строки (INSERT / UPDATE / DELETE) публикуется в соответствующий Kafka-топик в формате JSON (envelope со schema + payload).
- **JMX Prometheus Agent** встроен в JVM процесса Kafka Connect и публикует метрики на `:8080/metrics`.
- **Prometheus** scrape-ует kafka-connect:8080 каждые 15 секунд.
- **Grafana** использует Prometheus как datasource и отображает предустановленный дашборд.

## Запуск

### 1. Старт инфраструктуры

```bash
docker compose up -d --build
```

Ожидание готовности Kafka Connect (~30 с после старта):

```bash
curl -s http://localhost:8083/connectors
```

### 2. Регистрация Debezium коннектора

```bash
./connector/register-connector.sh
```

Проверить статус:

```bash
curl -s http://localhost:8083/connectors/postgres-connector/status | python3 -m json.tool
```

Ожидаемый `state`: `RUNNING`.

### 3. Запуск Go-консьюмера

```bash
cd consumer
go mod download
go run main.go
```

Или с кастомным брокером:

```bash
KAFKA_BROKER=localhost:9094 go run main.go
```

Консьюмер выводит в терминал CDC-события из обоих топиков.

### 4. Тестирование

Подключиться к PostgreSQL и внести изменения:

```bash
docker exec -it postgres psql -U kafka_user -d kafka_db
```

```sql
-- INSERT
INSERT INTO users (name, email) VALUES ('Eve', 'eve@example.com');

-- UPDATE
UPDATE users SET email = 'eve2@example.com' WHERE name = 'Eve';

-- DELETE
DELETE FROM users WHERE name = 'Eve';
```

В терминале консьюмера появятся события CREATE / UPDATE / DELETE.

## Настройки Debezium Connector

| Параметр | Значение | Описание |
|---|---|---|
| `connector.class` | `io.debezium.connector.postgresql.PostgresConnector` | Тип коннектора |
| `topic.prefix` | `dbserver1` | Префикс топиков → `dbserver1.public.<table>` |
| `table.include.list` | `public.users,public.orders` | Только эти таблицы |
| `plugin.name` | `pgoutput` | Встроенный плагин PostgreSQL (не требует установки) |
| `slot.name` | `debezium_slot` | Имя replication slot |
| `publication.name` | `debezium_pub` | Имя WAL publication |
| `snapshot.mode` | `initial` | Снимок существующих данных при первом запуске |

## Мониторинг — Grafana

Открыть: http://localhost:3000 (логин/пароль: `admin/admin`)

Дашборд **«Kafka Connect — Debezium CDC»** содержит:

| Панель | Метрика | Описание |
|---|---|---|
| Коннекторы (всего) | `kafka_connect_worker_connector_count` | Количество зарегистрированных коннекторов |
| Задачи (всего) | `kafka_connect_worker_task_count` | Количество активных задач |
| Отставание от источника | `debezium_postgres_milliseconds_behind_source` | Лаг CDC в миллисекундах |
| Успешные/неудачные запуски | `kafka_connect_worker_connector_startup_*_total` | Стабильность коннектора |
| Транзакции (rate) | `debezium_postgres_number_of_committed_transactions` | Поток зафиксированных транзакций |
| Ошибки задач (rate) | `kafka_connect_task_error_total_errors_logged` | Ошибки обработки |
| Батч задачи | `kafka_connect_task_batch_size_avg` | Средний размер батча |
| CDC-события (rate) | `debezium_postgres_total_number_of_events_seen` | Поток событий из PostgreSQL |

Также: сырые метрики доступны на http://localhost:9090 (Prometheus) и http://localhost:8080/metrics (JMX agent).

## Остановка и очистка

```bash
# Остановить
docker compose down

# Удалить все данные (volumes)
docker compose down -v
```
