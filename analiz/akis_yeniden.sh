#!/bin/bash
# Adım 11 — yeniden başlatma deneyi (kit/ içinde, Git Bash):
#   bash ../analiz/akis_yeniden.sh <etiket> <üretici süresi s> <kaçıncı saniyede kes> <kaç saniye kapalı kalsın>
# Üretici kesintisiz çalışır; akış işi K. saniyede SIGINT (Ctrl+C) ile durdurulur, B saniye sonra AYNI checkpoint ile
# yeniden başlatılır. Sonunda akis_kontrol.py: kayıp / çift sayım var mı?
set -u
E=$1; S=$2; KES=$3; BEKLE=$4
export MSYS_NO_PATHCONV=1
K="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$K --create --topic sensorler-$E --partitions 6 2>&1 | grep -v JAVA_TOOL
$K --create --topic uyarilar-$E --partitions 3 2>&1 | grep -v JAVA_TOOL
F="JAVA_TOOL|WARN|Scaling row group|INFO"
Z=../kanit/akis-$E-zaman.txt
docker compose exec -T araclar python araclar/uretici.py --grup B231210023 --sablon iot --hiz 200 --sure $S \
    --konu sensorler-$E > ../kanit/uretici-$E.log 2>&1 &
echo "üretici başladı $(date -u +%T) UTC" > $Z
docker compose exec -T spark spark-submit is/akis_is.py --konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E \
    2>&1 | grep -vE "$F" > ../kanit/akis-$E-1.log &
sleep $KES
docker compose exec -T spark sh -c "pkill -INT -f '[a]kis_is.py --konu sensorler-$E'; echo SIGINT gonderildi \$(date -u +%T) UTC" >> $Z
sleep 15
cp ../kanit/akis-ilerleme-$E.json ../kanit/akis-ilerleme-$E-1.json 2>/dev/null
sleep $((BEKLE - 15))
echo "yeniden başlatıldı $(date -u +%T) UTC" >> $Z
docker compose exec -T spark spark-submit is/akis_is.py --konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E \
    --sure $((S - KES - BEKLE + 40)) 2>&1 | grep -vE "$F" > ../kanit/akis-$E-2.log
echo "ikinci çalıştırma bitti $(date -u +%T) UTC" >> $Z
wait
tail -1 ../kanit/uretici-$E.log >> $Z
cat $Z
docker compose exec -T spark spark-submit is/akis_kontrol.py --konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E \
    2>&1 | grep -vE "$F" > ../kanit/akis-kontrol-$E.log
head -80 ../kanit/akis-kontrol-$E.log
