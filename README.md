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
| `src/Telemetry.Writer` | забирає з черг і пише в ClickHouse |
| `src/Telemetry.Api` | API стану поїздів |
| `src/Telemetry.Contracts` | формат повідомлення |
| `storage/` | схеми ClickHouse і PostgreSQL |

## Запуск

Потрібні Docker і .NET 10 SDK.

```powershell
docker compose up -d
dotnet run --project src/Telemetry.Ingest
dotnet run --project src/Telemetry.Writer
dotnet run --project src/Telemetry.Emulator -- --trains 10
```

Ingest, writer і емулятор запускаються в окремих терміналах, саме в такому порядку.

- RabbitMQ: http://localhost:15672 (guest / guest)
- Метрики ingest: http://localhost:5100/metrics

Перевірка, що дані дійшли:

```powershell
docker exec tt-clickhouse clickhouse-client -u telemetry --password telemetry -q "SELECT train_id, count(), max(seq) FROM telemetry.telemetry_raw GROUP BY train_id ORDER BY train_id"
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
