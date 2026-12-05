#!/bin/bash
# Adım 11 — bir akış deneyini baştan sona çalıştırır (kit/ içinde, Git Bash):
#   bash ../analiz/akis_deney.sh <etiket> <üretici süresi s> [ek üretici argümanları...]
# Yeni konu (6 bölüm) açar → üreticiyi arka planda başlatır → akis_is.py (--sure = süre + 30) → akis_kontrol.py
set -u
E=$1; S=$2; shift 2
export MSYS_NO_PATHCONV=1
K="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$K --create --topic sensorler-$E --partitions 6 2>&1 | grep -v JAVA_TOOL
$K --create --topic uyarilar-$E --partitions 3 2>&1 | grep -v JAVA_TOOL
F="JAVA_TOOL|WARN|Scaling row group|INFO"
docker compose exec -T araclar python araclar/uretici.py --grup B231210023 --sablon iot --hiz 200 --sure $S \
    --konu sensorler-$E "$@" > ../kanit/uretici-$E.log 2>&1 &
docker compose exec -T spark spark-submit is/akis_is.py --konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E \
    --sure $((S + 30)) ${JOB_EK:-} 2>&1 | grep -vE "$F" > ../kanit/akis-$E.log
wait
tail -1 ../kanit/uretici-$E.log
docker compose exec -T spark spark-submit is/akis_kontrol.py --konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E \
    2>&1 | grep -vE "$F" > ../kanit/akis-kontrol-$E.log
cat ../kanit/akis-kontrol-$E.log | head -80
