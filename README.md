# Розподілена система збору телеметрії з поїздів

Командний проєкт з курсу «Розподілені інформаційні системи», НаУКМА.
Роман Жихор, Андрій Пермяков.

Поїзди щосекунди надсилають показники датчиків. У тунелі поїзд втрачає зв'язок і накопичує дані, а після
перепідключення відправляє все одразу. Система має витримувати такі сплески без падіння, втрат і дублів.

## Компоненти

| Проєкт | Що робить |
|---|---|
| `src/Telemetry.Emulator` | емулює поїзди: показання щосекунди, буфер, тунелі, повтори після 429 |
| `src/Telemetry.Ingest` | приймає пачки по HTTP, відкидає дублі, кладе в RabbitMQ (`telemetry.live`, `telemetry.backfill`) |
| `src/Telemetry.Writer` | забирає з черг пачками, пише історію в ClickHouse і поточний стан у PostgreSQL, live у пріоритеті |
| `src/Telemetry.Api` | API стану поїздів (PostgreSQL-репліка) та історії (ClickHouse) |
| `src/Telemetry.Verifier` | верифікатор втрат і дублів, probe «віку» стану для E3 |
| `src/Telemetry.Contracts` | формат повідомлення |
| `storage/` | схеми і конфіги ClickHouse (2 шарди), PostgreSQL (primary + репліка), Prometheus, Grafana |
| `scripts/` | прогони E3–E5, зведення і графіки |

## Запуск

Потрібні Docker і .NET 10 SDK.

```powershell
docker compose up -d --wait
dotnet run --project src/Telemetry.Ingest
dotnet run --project src/Telemetry.Writer
dotnet run --project src/Telemetry.Emulator -- --trains 10
dotnet run --project src/Telemetry.Api
```

Ingest, writer і емулятор запускаються в окремих терміналах, саме в такому порядку.

- RabbitMQ: http://localhost:15672 (guest / guest)
- Grafana: http://localhost:3000 (дашборди «Диспетчер» і «Навантаження»; перегляд без входу, адмін admin / admin)
- Prometheus: http://localhost:9090
- Метрики ingest: http://localhost:5100/metrics, writer: http://localhost:5300/metrics
- API: http://localhost:5200/api/trains

Перевірка, що дані дійшли:

```powershell
docker exec tt-clickhouse1 clickhouse-client -u telemetry --password telemetry -q "SELECT train_id, count(), max(seq) FROM telemetry.telemetry_raw GROUP BY train_id ORDER BY train_id"
dotnet run --project src/Telemetry.Verifier -- verify --expected results/<run>_expected.csv --wait 600 --optimize
```

Очищення: `docker compose down -v`.

## Емулятор

```powershell
dotnet run --project src/Telemetry.Emulator -- --trains 50 --tunnel-trains 10 --tunnel-at 60 --tunnel-for 120 --duration 300
dotnet run --project src/Telemetry.Emulator -- --trains 100 --tunnel-trains 100 --backlog 7200 --tunnel-for 10 --duration 120
dotnet run --project src/Telemetry.Emulator -- --endpoint naive --trains 100 --tunnel-trains 100 --backlog 7200 --tunnel-for 10 --duration 120
```

| Параметр | За замовч. | Опис |
|---|---|---|
| `--trains` | 10 | кількість поїздів |
| `--endpoint` | `queue` | `queue` через чергу, `naive` пряма вставка в ClickHouse |
| `--batch` | 500 | показань в одному запиті |
| `--duration` | 0 | скільки секунд генерувати, 0 до Ctrl+C |
| `--drain-timeout` | 600 | скільки чекати спорожнення буферів після `--duration` |
| `--tunnel-trains` | 0 | скільки поїздів заїжджають у тунель |
| `--tunnel-at` | 60 | секунда заїзду |
| `--tunnel-for` | 120 | секунд без зв'язку |
| `--backlog` | 0 | тунельні поїзди стартують офлайн з накопиченими N секундами даних |
| `--upload-rate` | 0 | обмеження вивантаження, показань/с на поїзд |

Емулятор пише в `results/` щосекундну статистику і `<run>_expected.csv` (train_id, last_seq) для перевірки втрат.

## Ingest

| Endpoint | Опис |
|---|---|
| `POST /api/telemetry` | приймання через чергу |
| `POST /api/telemetry/naive` | пряма вставка кожного показання в ClickHouse |
| `GET /metrics` | метрики у форматі Prometheus |
| `POST /api/admin/reset` | скинути дедуплікацію і лічильники |
| `GET /health` | перевірка |

Ingest відповідає 429, коли в обробці понад 200 запитів, коли `telemetry.backfill` має 200 000 повідомлень
або `telemetry.live` має 50 000. Ліміти налаштовуються в `src/Telemetry.Ingest/appsettings.json`.

## Сховище

| Що | Де | Деталі |
|---|---|---|
| `telemetry.telemetry_local` | ClickHouse, кожен шард | `ReplacingMergeTree`, `PARTITION BY toDate(ts)`, `ORDER BY (train_id, seq)` |
| `telemetry.telemetry_raw` | ClickHouse, обидва вузли | `Distributed(telemetry, telemetry, telemetry_local, cityHash64(train_id))` |
| `train_state` | PostgreSQL primary (5432), репліка (5433) | один рядок на поїзд, UPSERT лише свіжішим показанням |

- Кластер `telemetry` (2 шарди без реплік) описаний у `storage/clickhouse/config/cluster.xml`, схему на кожному
  вузлі створює `storage/clickhouse/init.sql`. `clickhouse1` слухає 8123/9000, `clickhouse2` 8124/9001.
- Усі показання поїзда лежать на одному шарді, тож дублі `(train_id, seq)` склеюються під час merge.
  Для точних підрахунків до merge: `FROM telemetry.telemetry_raw FINAL` або `uniqExact(train_id, seq)`.
- Репліка PostgreSQL: streaming replication, `postgres-replica` при першому старті робить `pg_basebackup -R`.
  Writer пише в primary, API і Grafana читають з репліки.

## Writer

Налаштування в `src/Telemetry.Writer/appsettings.json`, будь-яке можна перевизначити з командного рядка,
наприклад `--Writer:LivePriority false`.

| Параметр | За замовч. | Опис |
|---|---|---|
| `Writer:LivePriority` | `true` | окремі конвеєри для live і backfill, backfill чекає, поки live не розібраний; `false` — один конвеєр на обидві черги |
| `Writer:BatchSize` | 5000 | максимум показань у пачці |
| `Writer:FlushIntervalMs` | 500 | пачка пишеться не пізніше ніж через стільки мс після першого показання |
| `Writer:Prefetch` | 10000 | prefetch на кожного споживача (не менший за пачку) |
| `Writer:RetryDelayMs` | 1000 | пауза перед `BasicNack(requeue)` після невдалого запису |
| `Writer:StatsFile` | — | щосекундна статистика в CSV |

Пачка пишеться в ClickHouse (один `INSERT`, `distributed_foreground_insert=1`) і в PostgreSQL (один UPSERT)
паралельно; `BasicAck(multiple: true)` тільки після успіху обох. Кілька екземплярів writer-а можна запускати
одночасно (`--urls http://localhost:5301`), RabbitMQ роздає повідомлення між ними.

## API

| Endpoint | Опис |
|---|---|
| `GET /api/trains` | усі поїзди з останнім станом і віком стану (репліка) |
| `GET /api/trains/{id}/state` | стан одного поїзда (репліка) |
| `GET /api/trains/{id}/history?from=&to=&limit=` | історія з ClickHouse (`FINAL`), за замовчуванням остання година |

## Експерименти E3–E5

Скрипти для bash (macOS / Linux / WSL), інфраструктура має бути піднята (`docker compose up -d --wait`).
Кожен прогін очищає дані, запускає ingest, writer, probe і емулятор, наприкінці запускає верифікатор,
знімає затримки з ClickHouse і скріншот дашборда «Навантаження» (якщо є Google Chrome).

```bash
bash scripts/e3.sh            # свіжість стану: writer з пріоритетом live і без
bash scripts/e4.sh            # рестарт ingest посеред сплеску: втрати й дублі
bash scripts/e5.sh            # падіння writer-а і шарда ClickHouse
python3 scripts/summary.py e3_priority e3_shared   # зведення
python3 scripts/plots.py e3 e4 e5                  # графіки (потрібен matplotlib)
```
