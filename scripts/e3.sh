#!/usr/bin/env bash
# E3. Свіжість стану під час сплеску: writer з пріоритетом live і без нього (обидві черги рівноправно).
#   e3_priority / e3_shared           — пакетний writer (5000 показань або 500 мс)
#   e3_slow_priority / e3_slow_shared — повільний writer: пачка з одного показання, як у заглушці;
#                                       writer стає вузьким місцем, і backfill накопичується в черзі
# Запуск: bash scripts/e3.sh [batch] [slow]   (інфраструктура вже піднята: docker compose up -d --wait)
source "$(dirname "$0")/lib.sh"
build
variants=("${@:-batch slow}")

for variant in ${variants[*]}; do
    for mode in priority shared; do
        [ "$mode" = priority ] && flag=true || flag=false
        if [ "$variant" = batch ]; then
            begin_run "e3_$mode" --Writer:LivePriority "$flag"
            end_run
        else
            # backlog за 180 с свідомо не встигає записатись, тому без очікування спорожнення і без верифікатора
            BURST=(--trains 200 --tunnel-trains 100 --backlog 7200 --tunnel-for 10 --duration 180 --drain-timeout 0)
            begin_run "e3_slow_$mode" --Writer:LivePriority "$flag" --Writer:BatchSize 1
            end_run_no_verify
        fi
    done
done
