#!/bin/bash
# Adım 14 (Z11) — kırılma deneyi: akış çalışırken Kafka'yı durdur, sonra başlat (kit/ içinde, Git Bash):
#   bash ../analiz/kirilma.sh <etiket> <üretim s> <kesme anı s> <kapalı kalma s>
#   GOZETMEN=1 bash ../analiz/kirilma.sh kirilma2 300 90 90      # akış işi gözetmen altında (otomatik yeniden başlatma)
# 1) yeni konu (6 bölüm) + uyarı konusu  2) üretici (200/s) ve akis_is.py (--uyari-durumsuz) arka planda
# 3) <kesme anı>'nda `docker compose stop kafka`, <kapalı kalma> sonra `docker compose start kafka`
# 4) GOZETMEN yoksa: akış işi kesinti yüzünden düştüyse aynı checkpoint ile elle yeniden başlatılır
#    (ilk deneyde iş ölü sorgularla "AKIS BITTI" yazdığı için bu dal çalışmadı; yeniden başlatma elle yapıldı,
#     kanit/kirilma-deneyi-zaman.txt'deki "OPERATÖR" satırı elle yazıldı. akis_is.py artık ölü sorguda 3 koduyla
#     çıktığı için bu dal bugünkü kodla kendiliğinden çalışır)
# Kanıttaki ilk deneyin dosyaları elle adlandırıldı: -kontrol-1 (yeniden başlatmadan önce), -kontrol-2 ve
# -ilerleme-2 (sonra). Bu betik yalnızca sondaki kontrolü yapar → -kontrol.{log,json}, -ilerleme.json
#    GOZETMEN=1 ise: analiz/gozetmen.sh, akis_is.py hata koduyla çıktıkça yeniden başlatır
# 5) akis_kontrol.py: Kafka'daki gerçekle karşılaştırma
# Çıktılar: kanit/kirilma-deneyi-* (ilk deney) ya da kanit/kirilma-deneyi-gozetmen-* (GOZETMEN=1)
set -u
E=$1; S=$2; KES=$3; KAPALI=$4
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../kit"
P=../kanit/kirilma-deneyi${GOZETMEN:+-gozetmen}
Z=$P-zaman.txt
F="JAVA_TOOL|WARN Scaling|Scaling row group"
ARG="--konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E --uyari-durumsuz --sorgular uyari,susan,sayim_30"
not() { echo "$(date -u +%H:%M:%S) UTC  $*" | tee -a $Z; }
: > $Z
not "deney $E: üretim ${S}s, kesme ${KES}. s, kapalı ${KAPALI}s, gözetmen ${GOZETMEN:-yok}"
K="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$K --create --topic sensorler-$E --partitions 6 2>&1 | grep -v JAVA_TOOL
$K --create --topic uyarilar-$E --partitions 3 2>&1 | grep -v JAVA_TOOL
docker compose exec -T araclar python araclar/uretici.py --grup B231210023 --sablon iot --hiz 200 --sure $S \
    --konu sensorler-$E > $P-uretici.log 2>&1 &
URET=$!
not "üretici başladı"
if [ -n "${GOZETMEN:-}" ]; then
    bash ../analiz/gozetmen.sh $((S + 60)) $P-akis $Z -- $ARG &
else
    docker compose exec -T spark spark-submit is/akis_is.py $ARG --sure $((S + 60)) 2>&1 | grep -vE "$F" > $P-akis-1.log &
fi
AKIS=$!
not "akış işi başladı"
sleep $KES
docker compose ps --format "{{.Name}} {{.Status}}" >> $Z
not "KAFKA DURDURULUYOR (docker compose stop kafka)"
docker compose stop kafka 2>&1 | tail -1
not "kafka durdu"
for i in $(seq 1 $((KAPALI / 15))); do
    sleep 15
    not "kapalı +$((i * 15))s · üretici son satır: $(tail -1 $P-uretici.log | tr -d '\r' | cut -c1-120) · akış $(kill -0 $AKIS 2>/dev/null && echo çalışıyor || echo BİTTİ)"
done
not "KAFKA BAŞLATILIYOR (docker compose start kafka)"
docker compose start kafka 2>&1 | tail -1
until docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do sleep 1; done
not "kafka yanıt veriyor"
wait $URET
not "üretici bitti: $(tail -1 $P-uretici.log | tr -d '\r')"
wait $AKIS
not "akış işi bitti"
if [ -z "${GOZETMEN:-}" ] && ! grep -q "AKIS BITTI" $P-akis-1.log; then
    not "OPERATÖR: akış işi düzgün bitmedi → aynı checkpoint ile yeniden başlatılıyor"   # kirilma_grafik.py bu satırı okur
    docker compose exec -T spark spark-submit is/akis_is.py $ARG --sure 60 2>&1 | grep -vE "$F" > $P-akis-2.log
    not "akış işi (2) bitti"
fi
docker compose exec -T spark spark-submit is/akis_kontrol.py --konu sensorler-$E --uyari-konu uyarilar-$E --etiket $E \
    2>&1 | grep -vE "$F|WARN|INFO" > $P-kontrol.log
cp ../kanit/akis-kontrol-$E.json $P-kontrol.json
cp ../kanit/akis-ilerleme-$E.json $P-ilerleme.json 2>/dev/null
not "kontrol bitti"
echo "KIRILMA DENEYI BITTI"
