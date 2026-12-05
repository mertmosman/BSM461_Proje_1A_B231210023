#!/bin/bash
# Adım 10 — atomik_deney.py yazmasını, DOSYA YAZIM AŞAMASI başladıktan sonra SIGINT (Ctrl+C) ile keser.
# Kullanım (kit/ içinde): bash ../analiz/kes.sh <delta|parquet> <etiket> <yazma_aşamasında_bekleme_s>
H=$1; E=$2; B=${3:-1.5}; L=../kanit/atomik-$H-$E.log
docker compose exec -T spark spark-submit is/atomik_deney.py --hedef $H --mod yaz > $L.ham 2>&1 &
for i in $(seq 1 240); do grep -q "YAZMA BASLADI" $L.ham && break; sleep 0.5; done
# Spark UI: okuma+repartition aşaması (≥10 MB shuffle yazan) TAMAMLANINCA dosya yazım aşaması başlamıştır
for i in $(seq 1 240); do
  D=$(docker compose exec -T spark sh -c 'curl -s localhost:4040/api/v1/applications/$(curl -s localhost:4040/api/v1/applications | grep -o "local-[0-9]*" | head -1)/stages?status=complete' 2>/dev/null)
  echo "$D" | grep -qE '"shuffleWriteBytes" : [0-9]{8,}' && break; sleep 0.5; done
echo "okuma+repartition aşaması tamamlandı (dosya yazımı başladı): $(date -u +%T) UTC — $B s sonra SIGINT" > $L.zaman
sleep $B
docker compose exec -T spark sh -c "pkill -INT -f '[a]tomik_deney.py --hedef $H --mod yaz'; echo SIGINT gonderildi \$(date -u +%T) UTC" >> $L.zaman
wait
{ cat $L.zaman; grep -vE "JAVA_TOOL|WARN|Scaling row group" $L.ham; } > $L; rm $L.ham $L.zaman
grep -E "YAZMA|aşaması|SIGINT|numComplete|numActive|stageId|numTasks" $L
docker compose exec -T spark spark-submit is/atomik_deney.py --hedef $H --mod kontrol --etiket $E 2>&1 | grep -vE "JAVA_TOOL|WARN|Scaling row group" | tail -32
