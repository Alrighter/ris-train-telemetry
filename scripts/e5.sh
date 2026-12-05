#!/usr/bin/env bash
# E5. Відмова writer-а або шарда ClickHouse посеред сплеску.
#   e5_writer: writer вбито (SIGKILL) на 18-й секунді, новий екземпляр стартує через 45 с
#   e5_shard:  docker stop tt-clickhouse2 на 18-й секунді, docker start через 30 с
source "$(dirname "$0")/lib.sh"
build
HOLD_MERGES=1  # без фонових merge до перевірки: дублі видно до OPTIMIZE ... FINAL

begin_run e5_writer
at 18
event "writer killed (SIGKILL)"
stop_pid "$WRITER_PID" KILL
at 63
start_writer e5_writer _2
event "writer started again"
end_run --optimize

begin_run e5_shard
at 18
event "docker stop clickhouse2"
docker stop tt-clickhouse2 >/dev/null
event "clickhouse2 stopped"
at 48
docker start tt-clickhouse2 >/dev/null
event "clickhouse2 started"
until docker exec tt-clickhouse2 clickhouse-client -u telemetry --password telemetry -q "SELECT 1" >/dev/null 2>&1; do sleep 0.5; done
event "clickhouse2 ready"
merges STOP tt-clickhouse2  # після рестарту вузол знову з увімкненими merge
end_run --optimize
