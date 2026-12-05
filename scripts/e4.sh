#!/usr/bin/env bash
# E4. Втрати й дублі: посеред вивантаження backlog перезапускаємо ingest.
#   e4_term: зупинка як Ctrl+C (SIGTERM, ingest дочікується запитів, що вже в роботі)
#   e4_kill: аварійна зупинка (SIGKILL): частина пачок уже в черзі, а поїзд не отримав 202 і повторить їх
# Ingest після рестарту має порожній кеш дублів, тож повтори доходять до сховища і там склеюються.
source "$(dirname "$0")/lib.sh"
build
HOLD_MERGES=1  # без фонових merge до перевірки: дублі видно до OPTIMIZE ... FINAL

for signal in TERM KILL; do
    run="e4_$(echo "$signal" | tr '[:upper:]' '[:lower:]')"
    begin_run "$run"
    at 18
    event "ingest stop (SIG$signal)"
    stop_pid "$INGEST_PID" "$signal"
    sleep 3
    start_ingest "$run" _2
    event "ingest started again"
    end_run --optimize
done
