#!/bin/bash
# Adım 16 — rapor/RAPOR.md → PDF (pandoc + Edge/Chrome başsız yazdırma; LaTeX gerekmez). Proje kökünde, Git Bash:
#   bash analiz/rapor_pdf.sh [şube]      → rapor/pdf/BSM461_Proje_<şube>_B231210023.pdf  (+ yalnız gövde: …-govde.pdf)
# Gövde = Kaynakça'dan önceki kısım; yönergenin 25 sayfa sınırı buna uygulanır (ekler hariç). Sayfa sayısını yazar.
# Sayfaya sığmayan geniş ASCII şemalar (satırı > 90 karakter) PDF'te aynı metnin görseline çevrilir (rapor/pdf/sema-*.png);
# RAPOR.md değişmez. Gereksinim: pandoc, Edge ya da Chrome, ana makinede Python + matplotlib + pymupdf.
set -eu
SUBE=${1:-sube}
cd "$(dirname "$0")/../rapor"
AD="BSM461_Proje_${SUBE}_B231210023"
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
# Kapaktaki teslim commit'i: RAPOR.md kendi commit kimliğini içeremez (yazınca kimlik değişir); `teslim` etiketi
# varsa kimlik yalnızca PDF kopyasına yazılır. Etiket yoksa kapakta yer tutucu kalır ve uyarı verilir.
export TESLIM_COMMIT=$(git rev-parse --verify -q "teslim^{commit}" 2>/dev/null || true)
[ -n "$TESLIM_COMMIT" ] && echo "teslim commit'i: $TESLIM_COMMIT" || echo "UYARI: 'teslim' etiketi yok — kapakta commit kimliği yer tutucu kalacak"
python - <<'PY'
import re
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

t = open("RAPOR.md", encoding="utf-8").read()
n = 0


def gorsel(m):
    global n
    satir = m.group(1).rstrip("\n").split("\n")
    if max(len(s) for s in satir) <= 90:
        return m.group(0)
    n += 1
    gen = max(len(s) for s in satir)
    # her karakter sabit bir ızgara hücresine çizilir: ①–⑩ gibi yedek fonttan gelen işaretler de hizayı bozmaz
    fig = plt.figure(figsize=(gen * 0.075, len(satir) * 0.155))
    for y, s in enumerate(satir):
        for x, c in enumerate(s):
            if c != " ":
                fig.text(x / gen, 1 - y / len(satir), c, family=["DejaVu Sans Mono", "Segoe UI Symbol"],
                         fontsize=9, va="top", ha="left")
    yol = f"pdf/sema-{n}.png"
    fig.savefig(yol, dpi=200, bbox_inches="tight", pad_inches=0.05)
    plt.close(fig)
    return f"![](sema-{n}.png){{.sema}}"


import os
if os.environ.get("TESLIM_COMMIT"):
    t = t.replace("`<git rev-parse teslim>`", "`" + os.environ["TESLIM_COMMIT"] + "`")
t = re.sub(r"```\n(.*?)```", gorsel, t, flags=re.S)
t = t.replace("](../kanit/", "](../../kanit/").replace("](sekil/", "](../sekil/")
open("pdf/rapor.md", "w", encoding="utf-8").write(t)
open("pdf/govde.md", "w", encoding="utf-8").write(t[:t.index("## Kaynakça")])
print("görsele çevrilen şema:", n)
PY
KOK=$(pwd -W 2>/dev/null || pwd)
cd pdf
for g in "rapor.md:$AD" "govde.md:$AD-govde"; do
    kaynak=${g%%:*}; hedef=${g##*:}
    pandoc "$kaynak" -s -o "$hedef.html" --css ../rapor.css --embed-resources --resource-path=. --metadata title="BSM461 Proje"
    rm -f "$KOK/pdf/$hedef.pdf"
    "$TARAYICI" --headless --user-data-dir="$PROFIL" --disable-gpu --no-pdf-header-footer --print-to-pdf="$KOK/pdf/$hedef.pdf" "file:///$KOK/pdf/$hedef.html" 2>/dev/null
    bekle_pdf "$KOK/pdf/$hedef.pdf"
    rm -f "$hedef.html"
done
rm -f rapor.md govde.md sema-*.png
python -c "
import sys
try: import pymupdf as fitz
except ImportError: import fitz
for f in sys.argv[1:]: print(f, len(fitz.open(f)), 'sayfa')" "$AD-govde.pdf" "$AD.pdf"
