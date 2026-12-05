"""kanit/olcumler.csv dosyasına ölçüm satırı ekler.

Raporda geçen her sayı buradan gelmeli (yönerge Adım 16). Birim ve yöntem zorunludur.

Komut satırından:
    python analiz/olcum.py --adim 6 --bilesen Z2 --olcum json_boyut --deger 1830.4 \
        --birim MB --tekrar 1 --yontem "du -sh s3://ham/log, 4.2M olay"

Python'dan:
    from olcum import kaydet
    kaydet(adim=8, bilesen="Z5", olcum="toplu_sure_once", deger=41.2, birim="s",
           tekrar=3, yontem="toplu_is.py, shuffle.partitions=200")

Birden çok tekrarın ortalaması için --degerler kullanın (ortalamayı kendisi alır,
tek tek değerleri not sütununa yazar):
    python analiz/olcum.py ... --degerler 41.8 40.9 40.9 --birim s
"""

from __future__ import annotations

import argparse
import csv
import statistics
from datetime import datetime
from pathlib import Path

CSV_YOLU = Path(__file__).resolve().parent.parent / "kanit" / "olcumler.csv"
SUTUNLAR = ["tarih", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "yontem", "not"]


def kaydet(*, adim, bilesen: str, olcum: str, deger: float, birim: str,
           tekrar: int = 1, yontem: str, not_: str = "", yol: Path = CSV_YOLU) -> dict:
    if not birim.strip():
        raise ValueError("birim boş olamaz")
    if not yontem.strip():
        raise ValueError("yöntem boş olamaz: nasıl ölçüldüğünü yazın")
    yol.parent.mkdir(parents=True, exist_ok=True)
    yeni = not yol.exists() or yol.stat().st_size == 0
    satir = {
        "tarih": datetime.now().isoformat(timespec="seconds"),
        "adim": adim, "bilesen": bilesen, "olcum": olcum,
        "deger": deger, "birim": birim, "tekrar": tekrar,
        "yontem": yontem, "not": not_,
    }
    with yol.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=SUTUNLAR)
        if yeni:
            w.writeheader()
        w.writerow(satir)
    return satir


def main() -> None:
    p = argparse.ArgumentParser(description="olcumler.csv'ye ölçüm ekle")
    p.add_argument("--adim", required=True)
    p.add_argument("--bilesen", required=True, help="Z0..Z12")
    p.add_argument("--olcum", required=True, help="ne ölçüldü (kısa ad)")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--deger", type=float)
    g.add_argument("--degerler", type=float, nargs="+", help="tekrarların değerleri; ortalaması yazılır")
    p.add_argument("--birim", required=True)
    p.add_argument("--tekrar", type=int, default=1)
    p.add_argument("--yontem", required=True)
    p.add_argument("--not", dest="not_", default="")
    a = p.parse_args()

    if a.degerler:
        deger = round(statistics.mean(a.degerler), 4)
        tekrar = len(a.degerler)
        ek = "degerler=" + ";".join(str(d) for d in a.degerler)
        if len(a.degerler) > 1:
            ek += f"; std={statistics.stdev(a.degerler):.4f}"
        not_ = f"{a.not_} {ek}".strip()
    else:
        deger, tekrar, not_ = a.deger, a.tekrar, a.not_

    satir = kaydet(adim=a.adim, bilesen=a.bilesen, olcum=a.olcum, deger=deger,
                   birim=a.birim, tekrar=tekrar, yontem=a.yontem, not_=not_)
    print("eklendi:", satir)


if __name__ == "__main__":
    main()
