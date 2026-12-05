#!/bin/bash
# Adım 18 — rapor/sunum.html → sunum PDF'i (Edge/Chrome başsız yazdırma; 16:9, 1280×720 px sayfa). Proje kökünde, Git Bash:
#   bash analiz/sunum_pdf.sh [şube]      → rapor/pdf/BSM461_Proje_<şube>_B231210023_sunum.pdf
# Slaytlardaki {{SUBE}} şube ile doldurulur; sunum.html değişmez. Sayfa sayısını yazar (ana makinede pymupdf).
set -eu
SUBE=${1:-sube}
cd "$(dirname "$0")/../rapor"
AD="BSM461_Proje_${SUBE}_B231210023_sunum"
TARAYICI=""
for t in "/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe" "/c/Program Files/Google/Chrome/Application/chrome.exe"; do
    [ -x "$t" ] && TARAYICI="$t" && break
done
[ -n "$TARAYICI" ] || { echo "Edge ya da Chrome bulunamadı"; exit 1; }
# ayrı geçici profil: açık bir Edge/Chrome penceresi varken başsız tarayıcı işi ona devredip hiçbir şey yazmayabiliyor
PROFIL=$(mktemp -d); PROFIL_W=$(cd "$PROFIL" && (pwd -W 2>/dev/null || pwd)); PROFIL=$PROFIL_W
trap 'rm -rf "$PROFIL" 2>/dev/null' EXIT
# Edge komutu PDF'i yazmayı bitirmeden dönebiliyor (açık bir Edge işlemi varken): dosya oluşup boyutu sabitlenene kadar bekle
bekle_pdf() {
    for _ in $(seq 1 240); do
        if [ -s "$1" ]; then a=$(stat -c%s "$1"); sleep 1; [ "$a" = "$(stat -c%s "$1")" ] && return 0; fi
        sleep 0.5
    done
    echo "HATA: PDF yazılamadı: $1"; exit 1
}
mkdir -p pdf
# geçici kopya rapor/ içinde kalır ki ../kanit/ resim yolları çalışsın
sed "s/{{SUBE}}/$SUBE/g" sunum.html > .sunum-gecici.html
KOK=$(pwd -W 2>/dev/null || pwd)
rm -f "$KOK/pdf/$AD.pdf"
"$TARAYICI" --headless --user-data-dir="$PROFIL" --disable-gpu --no-pdf-header-footer --print-to-pdf="$KOK/pdf/$AD.pdf" "file:///$KOK/.sunum-gecici.html" 2>/dev/null
bekle_pdf "$KOK/pdf/$AD.pdf"
rm -f .sunum-gecici.html
python -c "
import sys
try: import pymupdf as fitz
except ImportError: import fitz
d = fitz.open(sys.argv[1]); r = d[0].rect
print(sys.argv[1], len(d), 'sayfa', '%.0fx%.0f pt' % (r.width, r.height))" "pdf/$AD.pdf"
