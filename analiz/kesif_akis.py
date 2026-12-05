"""Adım 3 — Verinizi tanıyın: Kafka'daki olayları okuyup üreticinin dört kusurunu ÖLÇER.

araclar kapsayıcısında çalışır (kit/docker-compose.yml analiz/ ve kanit/ klasörlerini bağlar):

    docker compose exec araclar python /analiz/kesif_akis.py --kaydet

Ne ölçülür:
  1. Çarpık anahtar  — sensor_id / bolge başına olay payı; Kafka bölümlerine ve 8 kovaya dağılım (en dolu ÷ ortalama)
  2. Geç olay        — Kafka zaman damgası (gönderim anı) − olay_zamani; 1 sn'den fazlası "geç" sayılır
  3. Tekrar          — bayt bayt aynı mesajın ikinci kez gelmesi
  4. Kirli kayıt     — beklenen alanlardan eksik olan ya da değeri null olan kayıt
Ek olarak: olay başına bayt (Z1 için), sensör başına olay sayısı dağılımı.

Çıktılar: kanit/kesif-akis.json (bütün sonuçlar) · kanit/ornek-olaylar.jsonl (ilk 20 olay, veri sözlüğü için)
          --kaydet ile özet sayılar kanit/olcumler.csv'ye eklenir.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import uuid
import zlib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parent))
from olcum import kaydet  # noqa: E402

KANIT = Path("/kanit") if Path("/kanit").exists() else Path(__file__).resolve().parent.parent / "kanit"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
GEC_ESIK_S = 1.0


def yuzdelik(v: list[float], p: float) -> float:
    if not v:
        return float("nan")
    s = sorted(v)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def dagilim(sayac: Counter, kova: int | None = None) -> dict:
    """Anahtar sayaçlarından çarpıklık ölçüleri; kova verilirse crc32(anahtar) % kova ile bölümlere dağıtır."""
    toplam = sum(sayac.values())
    en_buyuk, en_buyuk_n = sayac.most_common(1)[0]
    sonuc = {
        "farkli_anahtar": len(sayac),
        "en_buyuk_anahtar": en_buyuk,
        "en_buyuk_pay_yuzde": round(100 * en_buyuk_n / toplam, 3),
        "ilk5_pay_yuzde": round(100 * sum(n for _, n in sayac.most_common(5)) / toplam, 3),
        "anahtar_basina_min": min(sayac.values()),
        "anahtar_basina_ort": round(toplam / len(sayac), 1),
        "anahtar_basina_max": max(sayac.values()),
    }
    if kova:
        kovalar = Counter()
        for k, n in sayac.items():
            kovalar[zlib.crc32(str(k).encode()) % kova] += n
        dolu = [kovalar.get(i, 0) for i in range(kova)]
        sonuc[f"{kova}_bolum_en_dolu_bolu_ort"] = round(max(dolu) / (toplam / kova), 3)
        sonuc[f"{kova}_bolum_dagilimi"] = dolu
    return sonuc


def main() -> None:
    p = argparse.ArgumentParser(description="Adım 3: Kafka'daki olayların kusurlarını ölç")
    p.add_argument("--konu", default="sensorler")
    p.add_argument("--kafka", default="kafka:29092")
    p.add_argument("--bosta-sn", type=float, default=10, help="bu kadar saniye yeni mesaj gelmezse dur")
    p.add_argument("--kaydet", action="store_true", help="özet sayıları kanit/olcumler.csv'ye ekle")
    a = p.parse_args()

    c = Consumer({"bootstrap.servers": a.kafka, "group.id": f"kesif-{uuid.uuid4()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    meta = c.list_topics(a.konu, timeout=10)
    if a.konu not in meta.topics or meta.topics[a.konu].error:
        sys.exit(f"konu bulunamadı: {a.konu}")
    bolumler = sorted(meta.topics[a.konu].partitions)
    c.assign([TopicPartition(a.konu, b, 0) for b in bolumler])

    toplam = 0
    boyutlar: list[int] = []
    gecikmeler: list[float] = []          # tüm olaylar: gönderim − olay_zamani (s)
    gorulen: Counter = Counter()           # mesaj değeri → kaç kez
    bolum_sayac: Counter = Counter()
    sensor_sayac: Counter = Counter()
    bolge_sayac: Counter = Counter()
    eksik_alan: Counter = Counter()
    bos_deger: Counter = Counter()
    kirli_kayit = 0
    cozulemeyen = 0
    ornekler: list[str] = []
    ilk_ts = son_ts = None

    son_mesaj = time.time()
    while time.time() - son_mesaj < a.bosta_sn:
        m = c.poll(1.0)
        if m is None:
            continue
        if m.error():
            print("hata:", m.error(), file=sys.stderr)
            continue
        son_mesaj = time.time()
        toplam += 1
        deger = m.value()
        boyutlar.append(len(deger))
        gorulen[deger] += 1
        bolum_sayac[m.partition()] += 1
        ts_ms = m.timestamp()[1]
        ilk_ts = ts_ms if ilk_ts is None else min(ilk_ts, ts_ms)
        son_ts = ts_ms if son_ts is None else max(son_ts, ts_ms)
        if len(ornekler) < 20:
            ornekler.append(deger.decode("utf-8"))
        try:
            o = json.loads(deger)
        except ValueError:
            cozulemeyen += 1
            continue
        kusurlu = False
        for alan in ALANLAR:
            if alan not in o:
                eksik_alan[alan] += 1
                kusurlu = True
            elif o[alan] is None:
                bos_deger[alan] += 1
                kusurlu = True
        kirli_kayit += kusurlu
        if o.get("sensor_id") is not None:
            sensor_sayac[o["sensor_id"]] += 1
        if o.get("bolge") is not None:
            bolge_sayac[o["bolge"]] += 1
        if o.get("olay_zamani"):
            oz = datetime.fromisoformat(o["olay_zamani"].replace("Z", "+00:00"))
            gecikmeler.append(ts_ms / 1000 - oz.timestamp())
    c.close()

    if not toplam:
        sys.exit("konuda hiç mesaj yok — önce üreticiyi çalıştırın")

    tekrar_fazlasi = sum(n - 1 for n in gorulen.values() if n > 1)
    gec = [g for g in gecikmeler if g > GEC_ESIK_S]
    zamaninda = [g for g in gecikmeler if g <= GEC_ESIK_S]
    sure_s = (son_ts - ilk_ts) / 1000 if ilk_ts is not None else 0

    sonuc = {
        "olculme_zamani": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "konu": a.konu,
        "toplam_mesaj": toplam,
        "kafka_zaman_araligi_s": round(sure_s, 1),
        "gozlenen_hiz_mesaj_s": round(toplam / sure_s, 1) if sure_s else None,
        "olay_bayt": {"ort": round(statistics.mean(boyutlar), 1), "medyan": statistics.median(boyutlar),
                      "p95": yuzdelik(boyutlar, 95), "max": max(boyutlar)},
        "tekrar": {"tekrarlanan_farkli_mesaj": sum(1 for n in gorulen.values() if n > 1),
                   "fazladan_mesaj": tekrar_fazlasi,
                   "oran_yuzde": round(100 * tekrar_fazlasi / toplam, 3)},
        "kirli": {"kirli_kayit": kirli_kayit, "oran_yuzde": round(100 * kirli_kayit / toplam, 3),
                  "eksik_alan": dict(eksik_alan), "bos_deger": dict(bos_deger),
                  "json_cozulemeyen": cozulemeyen},
        "gec": {"esik_s": GEC_ESIK_S, "gec_olay": len(gec),
                "oran_yuzde": round(100 * len(gec) / len(gecikmeler), 3) if gecikmeler else None,
                "gec_gecikme_s": ({"min": round(min(gec), 1), "p50": round(yuzdelik(gec, 50), 1),
                                   "p90": round(yuzdelik(gec, 90), 1), "p98": round(yuzdelik(gec, 98), 1),
                                   "max": round(max(gec), 1)} if gec else None),
                "zamaninda_gecikme_ms_p99": round(1000 * yuzdelik(zamaninda, 99), 1) if zamaninda else None},
        "carpiklik": {"kafka_bolum_sayisi": len(bolumler),
                      "kafka_bolum_dagilimi": {str(b): bolum_sayac.get(b, 0) for b in bolumler},
                      "kafka_en_dolu_bolu_ort": round(max(bolum_sayac.values()) / (toplam / len(bolumler)), 3),
                      "sensor_id": dagilim(sensor_sayac, kova=8),
                      "bolge": dagilim(bolge_sayac, kova=8)},
        "sensor_sayisi_gorulen": len(sensor_sayac),
    }

    KANIT.mkdir(exist_ok=True)
    (KANIT / "kesif-akis.json").write_text(json.dumps(sonuc, ensure_ascii=False, indent=2), encoding="utf-8")
    (KANIT / "ornek-olaylar.jsonl").write_text("\n".join(ornekler) + "\n", encoding="utf-8")
    print(json.dumps(sonuc, ensure_ascii=False, indent=2))

    if a.kaydet:
        y = f"kesif_akis.py; konu={a.konu}; {toplam} mesaj, {sure_s:.0f} s"
        satirlar = [
            ("Z1", "olay_basina_bayt_ort", sonuc["olay_bayt"]["ort"], "B"),
            ("Z10", "tekrar_orani", sonuc["tekrar"]["oran_yuzde"], "%"),
            ("Z10", "kirli_kayit_orani", sonuc["kirli"]["oran_yuzde"], "%"),
            ("Z8", "gec_olay_orani", sonuc["gec"]["oran_yuzde"], "%"),
        ]
        if gec:
            satirlar += [("Z8", "gec_gecikme_p98", sonuc["gec"]["gec_gecikme_s"]["p98"], "s"),
                         ("Z8", "gec_gecikme_max", sonuc["gec"]["gec_gecikme_s"]["max"], "s")]
        satirlar += [
            ("Z3", "sensor_id_en_buyuk_pay", sonuc["carpiklik"]["sensor_id"]["en_buyuk_pay_yuzde"], "%"),
            ("Z3", "sensor_id_8bolum_en_dolu_bolu_ort", sonuc["carpiklik"]["sensor_id"]["8_bolum_en_dolu_bolu_ort"], "oran"),
            ("Z3", "bolge_8bolum_en_dolu_bolu_ort", sonuc["carpiklik"]["bolge"]["8_bolum_en_dolu_bolu_ort"], "oran"),
            ("Z3", "kafka_bolum_en_dolu_bolu_ort", sonuc["carpiklik"]["kafka_en_dolu_bolu_ort"], "oran"),
        ]
        for bilesen, ad, deger, birim in satirlar:
            kaydet(adim=3, bilesen=bilesen, olcum=ad, deger=deger, birim=birim, yontem=y)
        print("kanit/olcumler.csv'ye eklendi.")


if __name__ == "__main__":
    main()
