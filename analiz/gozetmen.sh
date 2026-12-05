#!/bin/bash
# Adım 14 (Z11) — akış işi gözetmeni: akis_is.py hata koduyla çıkarsa aynı checkpoint ile yeniden başlatır
# (gerçek sistemde systemd `Restart=on-failure` ya da Kubernetes'in yaptığı). kit/ içinde, Git Bash:
#   bash ../analiz/gozetmen.sh <toplam süre s> <günlük öneki> <zaman dosyası> -- <akis_is.py argümanları (--sure hariç)>
# Her çalıştırmanın günlüğü <önek>-<n>.log. Yeniden başlatmalar <zaman dosyası>'na yazılır.
# --sure her seferinde kalan süreye göre verilir (en az 20 s: kesinti sonrası birikmiş veriyi bitirmek için).
set -u
TOPLAM=$1; ONEK=$2; Z=$3; shift 4
export MSYS_NO_PATHCONV=1
F="JAVA_TOOL|WARN Scaling|Scaling row group"
BITIS=$(( $(date +%s) + TOPLAM ))
BEKLE=10                                     # yeniden başlatmadan önce bekleme (Kafka hâlâ kapalıysa boşuna dönmesin)
for n in $(seq 1 30); do
    KALAN=$(( BITIS - $(date +%s) )); [ $KALAN -lt 20 ] && KALAN=20
    echo "$(date -u +%H:%M:%S) UTC  GÖZETMEN: akış işi #$n başlıyor (--sure $KALAN)" >> "$Z"
    docker compose exec -T spark spark-submit is/akis_is.py "$@" --sure $KALAN 2>&1 | grep -vE "$F" > "$ONEK-$n.log"
    KOD=${PIPESTATUS[0]}
    echo "$(date -u +%H:%M:%S) UTC  GÖZETMEN: akış işi #$n çıktı, kod $KOD · $(grep -E 'SORGU DUSTU' "$ONEK-$n.log" | head -1 | cut -c1-140)" >> "$Z"
    [ "$KOD" = "0" ] && break
    sleep $BEKLE
done
