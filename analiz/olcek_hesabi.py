"""Z1 — Ölçek ve eşik kararı: zarf arkası hacim hesabı.

Formül (yönerge Adım 4):  olay/s × bayt × 86.400 × saklama günü = saklanan ham veri

Girdilerin kaynağı:
  --hiz, --tepe-carpani, --saklama-gun  → senaryo kartı (kanit/senaryo.txt)
  --bayt                                → ÖLÇÜLÜR (ya da --ornek ile dosyadan ölçülür)
  --parquet-oran                        → Adım 6'da ölçülen JSON/Parquet boyut oranı

Olay başına baytı örnek dosyadan ölçmek için (her satır bir JSON olay):
  docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 --topic sensorler --from-beginning \
      --max-messages 10000 > veri/ornek.jsonl
  python analiz/olcek_hesabi.py --ornek veri/ornek.jsonl --hiz ... --tepe-carpani ... --saklama-gun ...

Birimler ondalıktır: 1 KB = 1000 B, 1 GB = 10^9 B, 1 TB = 10^12 B.
"""

from __future__ import annotations

import argparse
import statistics
import sys
from pathlib import Path

GUN_SANIYE = 86_400


def ornekten_bayt(yol: Path) -> tuple[float, float, int]:
    """JSONL dosyasındaki satırların UTF-8 bayt boyutlarının ortalaması, medyanı, satır sayısı."""
    boyutlar = []
    with yol.open("rb") as f:
        for satir in f:
            satir = satir.rstrip(b"\r\n")
            if satir.strip().startswith(b"{"):
                boyutlar.append(len(satir))
    if not boyutlar:
        sys.exit(f"{yol}: JSON satırı bulunamadı")
    return statistics.mean(boyutlar), statistics.median(boyutlar), len(boyutlar)


def bicim(bayt: float) -> str:
    for birim, bolen in (("TB", 1e12), ("GB", 1e9), ("MB", 1e6), ("KB", 1e3)):
        if bayt >= bolen:
            return f"{bayt / bolen:,.2f} {birim}"
    return f"{bayt:,.0f} B"


def hesapla(hiz: float, tepe_carpani: float, bayt: float, saklama_gun: float,
            parquet_oran: float | None, kat: int) -> dict:
    h = hiz * kat
    tepe = h * tepe_carpani
    gunluk_olay = h * GUN_SANIYE
    gunluk_bayt = gunluk_olay * bayt
    toplam = gunluk_bayt * saklama_gun
    return {
        "kat": kat,
        "ort_olay_s": h,
        "tepe_olay_s": tepe,
        "ort_bant": h * bayt,          # B/s
        "tepe_bant": tepe * bayt,      # B/s
        "gunluk_olay": gunluk_olay,
        "gunluk_json": gunluk_bayt,
        "toplam_json": toplam,
        "toplam_parquet": toplam / parquet_oran if parquet_oran else None,
    }


def main() -> None:
    p = argparse.ArgumentParser(description="Z1 zarf arkası ölçek hesabı")
    p.add_argument("--hiz", type=float, required=True, help="ortalama olay/s (senaryo kartı)")
    p.add_argument("--tepe-carpani", type=float, required=True, help="tepe yük çarpanı (senaryo kartı)")
    p.add_argument("--saklama-gun", type=float, required=True, help="saklama süresi, gün (senaryo kartı)")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--bayt", type=float, help="olay başına ortalama bayt (ölçülmüş)")
    g.add_argument("--ornek", type=Path, help="olay başına baytı ölçmek için JSONL örnek dosyası")
    p.add_argument("--parquet-oran", type=float, help="JSON boyutu ÷ Parquet boyutu (Adım 6'da ölçülen)")
    p.add_argument("--kaydet", action="store_true", help="sonuçları kanit/olcumler.csv'ye ekle")
    a = p.parse_args()

    if a.ornek:
        bayt, medyan, n = ornekten_bayt(a.ornek)
        kaynak = f"{a.ornek} dosyasından ölçüldü: {n} olay, ortalama {bayt:.1f} B, medyan {medyan:.0f} B"
    else:
        bayt = a.bayt
        kaynak = "--bayt ile verildi"

    print("Girdiler")
    print(f"  ortalama hız      : {a.hiz:,.1f} olay/s   (senaryo kartı)")
    print(f"  tepe çarpanı      : ×{a.tepe_carpani:g}         (senaryo kartı)")
    print(f"  saklama süresi    : {a.saklama_gun:g} gün        (senaryo kartı)")
    print(f"  olay başına bayt  : {bayt:,.1f} B        ({kaynak})")
    if a.parquet_oran:
        print(f"  JSON/Parquet oranı: {a.parquet_oran:g}           (Adım 6 ölçümü)")
    else:
        print("  JSON/Parquet oranı: — (Adım 6'da ölçülünce --parquet-oran ile ekleyin)")
    print()

    sonuclar = [hesapla(a.hiz, a.tepe_carpani, bayt, a.saklama_gun, a.parquet_oran, k)
                for k in (1, 10, 100)]

    basliklar = ["", "1×", "10×", "100×"]
    satirlar = [
        ("Ortalama hız", lambda r: f"{r['ort_olay_s']:,.0f} olay/s"),
        ("Tepe hız", lambda r: f"{r['tepe_olay_s']:,.0f} olay/s"),
        ("Ortalama yazma bandı", lambda r: bicim(r["ort_bant"]) + "/s"),
        ("Tepe yazma bandı", lambda r: bicim(r["tepe_bant"]) + "/s"),
        ("Günlük olay", lambda r: f"{r['gunluk_olay']:,.0f}"),
        ("Günlük ham (JSON)", lambda r: bicim(r["gunluk_json"])),
        (f"Toplam ham, {a.saklama_gun:g} gün (JSON)", lambda r: bicim(r["toplam_json"])),
        (f"Toplam, {a.saklama_gun:g} gün (Parquet)",
         lambda r: bicim(r["toplam_parquet"]) if r["toplam_parquet"] is not None else "—"),
    ]
    tablo = [basliklar] + [[ad] + [f(r) for r in sonuclar] for ad, f in satirlar]
    gen = [max(len(s[i]) for s in tablo) for i in range(len(basliklar))]
    for i, s in enumerate(tablo):
        print("  ".join(h.ljust(gen[j]) if j == 0 else h.rjust(gen[j]) for j, h in enumerate(s)))
        if i == 0:
            print("  ".join("-" * w for w in gen))
    print("\nNot: 1 GB = 10^9 B. Tek makine / dağıtık kararı için H1 eşik tablosuyla karşılaştırın.")

    if a.kaydet:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from olcum import kaydet
        yontem = f"olcek_hesabi.py; hiz={a.hiz}, tepe=x{a.tepe_carpani}, saklama={a.saklama_gun}g; bayt: {kaynak}"
        r = sonuclar[0]
        kaydet(adim=4, bilesen="Z1", olcum="olay_basina_bayt", deger=round(bayt, 1), birim="B",
               tekrar=1, yontem=yontem)
        kaydet(adim=4, bilesen="Z1", olcum="gunluk_ham_json", deger=round(r["gunluk_json"] / 1e9, 3),
               birim="GB", yontem=yontem, not_="hesap")
        kaydet(adim=4, bilesen="Z1", olcum="toplam_ham_json", deger=round(r["toplam_json"] / 1e9, 3),
               birim="GB", yontem=yontem, not_="hesap")
        if r["toplam_parquet"] is not None:
            kaydet(adim=4, bilesen="Z1", olcum="toplam_parquet", deger=round(r["toplam_parquet"] / 1e9, 3),
                   birim="GB", yontem=yontem, not_="hesap")
        print(f"kanit/olcumler.csv'ye eklendi.")


if __name__ == "__main__":
    main()
