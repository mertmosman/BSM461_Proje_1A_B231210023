#!/bin/bash
# Adım 12 — panoyu canlı bir akışla çalıştırır (kit/ içinde, Git Bash):
#   bash ../analiz/pano_deney.sh <etiket> <üretici süresi s>
# 1) akis_deney.sh: konu + üretici + akis_is.py (--uyari-durumsuz) + akis_kontrol.py  (arka planda)
# 2) uyari_tuketici.py --surekli: uyarilar-<etiket> → MongoDB iot.uyarilar (yazildi alanıyla)
# 3) pano_topla.py: 5 s'de bir MongoDB + Delta susan → kanit/pano/veri.json, izlem.jsonl
# 4) pano_ciz.py --izle --anlik 60 (bilgisayarda): veri.json → kanit/pano/pano.png, anlik-*.png
set -u
E=$1; S=$2
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../kit"
JOB_EK="--uyari-durumsuz" bash ../analiz/akis_deney.sh "$E" "$S" > ../kanit/pano/akis-deney-$E.out 2>&1 &
AKIS=$!
until docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null \
      | grep -q "^uyarilar-$E$"; do sleep 2; done
docker compose exec -T araclar python /analiz/uyari_tuketici.py --konu uyarilar-$E --surekli \
    > ../kanit/pano/tuketici-$E.log 2>&1 &
docker compose exec -T araclar python /analiz/pano_topla.py --etiket "$E" --sure $((S + 90)) \
    > ../kanit/pano/topla-$E.log 2>&1 &
python ../analiz/pano_ciz.py --izle --anlik 60 > ../kanit/pano/ciz-$E.log 2>&1 &
CIZ=$!
wait $AKIS
sleep 100                       # toplayıcının son turları ve tüketicinin 60 s sessizlik sınırı
kill $CIZ 2>/dev/null
wait
echo "PANO DENEYI BITTI $(date +%H:%M:%S)"
