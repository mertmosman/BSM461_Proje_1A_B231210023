# -*- coding: utf-8 -*-
"""Adım 12 (Z9) — pano veri toplayıcısı. araclar kapsayıcısında çalışır (pymongo + duckdb orada var):

    docker compose exec araclar python /analiz/pano_topla.py --etiket pano [--aralik 5] [--sure 0]

Her --aralik saniyede bir, panonun gösterdiği her şeyi kaynağından okur ve /kanit/pano/veri.json'a yazar
(önce geçici dosyaya, sonra os.replace — çizici yarım dosya görmez). Çizici: analiz/pano_ciz.py (bilgisayarda).

Kaynaklar (pano yeni bir kopya tutmaz, servis katmanını ve akış çıktısını okur):
  MongoDB iot.uyarilar     canlı: A1 uyarıları (Kafka → uyari_tuketici.py --surekli → MongoDB)
  Delta akis/<etiket>/susan canlı: A2 susan sensör olayları (akis_is.py yazar). Yalnızca _delta_log'daki
                            commit'li dosyalar okunur (add − remove); yarım kalmış yazmanın yetim dosyası sayılmaz.
  MongoDB iot.sensorler    toplu: sensör sağlığı (kayıp / anomali oranı, 14 günlük toplu iş)
  MongoDB iot.bolge_profil toplu: bölge × TR saati ortalama sıcaklık
Her turun özeti /kanit/pano/izlem.jsonl'e de eklenir (güncellenme kanıtı).
"""
import argparse, json, os, time
from datetime import datetime, timedelta, timezone

import duckdb
from pymongo import DESCENDING, MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="pano")
ap.add_argument("--aralik", type=float, default=5)
ap.add_argument("--sure", type=int, default=0, help="saniye; 0 = sonsuz")
a = ap.parse_args()

db = MongoClient("mongodb://mongo:27017")["iot"]
c = duckdb.connect()
c.execute("LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
          "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")
SUSAN = f"s3://tablolar/akis/{a.etiket}/susan"
os.makedirs("/kanit/pano", exist_ok=True)


def ms(t0):
    return round((time.perf_counter() - t0) * 1000, 1)


def susan_oku():
    """Delta tablosunun commit'li dosyaları: _delta_log/*.json içindeki add yolları − remove yolları."""
    try:
        log = c.execute(f"SELECT add.path, remove.path FROM read_json('{SUSAN}/_delta_log/*.json', "
                        "format='newline_delimited', columns={'add': 'STRUCT(path VARCHAR)', "
                        "'remove': 'STRUCT(path VARCHAR)'})").fetchall()
    except Exception:  # noqa: BLE001 — tablo henüz yok (akış işi ilk susan olayını yazmadı)
        return [], 0
    ekle = {x for x, _ in log if x} - {r for _, r in log if r}
    if not ekle:
        return [], 0
    dosyalar = ", ".join(f"'{SUSAN}/{p}'" for p in sorted(ekle))
    satir = c.execute(f"SELECT sensor_id, durum, son_olcum, tespit FROM read_parquet([{dosyalar}]) "
                      "ORDER BY tespit").fetchall()
    return satir, len(ekle)


def tur():
    simdi = datetime.now(timezone.utc).replace(tzinfo=None)          # MongoDB tarihleri UTC, saf datetime
    out = {"zaman_utc": simdi.isoformat(timespec="seconds"), "etiket": a.etiket, "sorgu_ms": {}}

    # ── A1 uyarıları (canlı) ──
    t0 = time.perf_counter()
    son15 = list(db.uyarilar.find({"olay_zamani": {"$gte": simdi - timedelta(minutes=15)}},
                                  {"sensor_id": 1, "bolge": 1, "olay_zamani": 1, "titresim": 1, "sicaklik": 1,
                                   "kaynak_kafka_zamani": 1, "yazildi": 1}).sort("olay_zamani", DESCENDING))
    out["sorgu_ms"]["uyari_son15dk"] = ms(t0)
    dk = {}
    bolge = {}
    for u in son15:
        k = u["olay_zamani"].replace(second=0, microsecond=0).isoformat()
        dk[k] = dk.get(k, 0) + 1
        bolge[u["bolge"] or "(boş)"] = bolge.get(u["bolge"] or "(boş)", 0) + 1
    out["uyari_dakika"] = dict(sorted(dk.items()))
    out["uyari_bolge_15dk"] = dict(sorted(bolge.items(), key=lambda x: -x[1]))
    out["uyari_son"] = [{"sensor_id": u["sensor_id"], "bolge": u["bolge"], "olay_zamani": u["olay_zamani"].isoformat(),
                         "titresim": u["titresim"], "sicaklik": u["sicaklik"]} for u in son15[:8]]
    t0 = time.perf_counter()
    out["uyari_toplam"] = db.uyarilar.count_documents({})
    out["uyari_son60s_yazilan"] = db.uyarilar.count_documents({"yazildi": {"$gte": simdi - timedelta(seconds=60)}})
    out["sorgu_ms"]["uyari_sayim"] = ms(t0)
    # uçtan uca gecikme: kaynak mesajın Kafka'ya girişi → uyarı belgesinin MongoDB'ye yazılışı (son 2 dk)
    gec = sorted((u["yazildi"] - datetime.fromisoformat(u["kaynak_kafka_zamani"].replace("Z", "+00:00"))
                  .replace(tzinfo=None)).total_seconds()
                 for u in db.uyarilar.find({"yazildi": {"$gte": simdi - timedelta(minutes=2)}},
                                           {"yazildi": 1, "kaynak_kafka_zamani": 1}))
    out["gecikme_s_son2dk"] = ({"n": len(gec), "p50": round(gec[len(gec) // 2], 2),
                                "p95": round(gec[min(len(gec) - 1, int(len(gec) * 0.95))], 2), "max": round(gec[-1], 2)}
                               if gec else None)

    # ── A2 susan sensörler (canlı, Delta) ──
    t0 = time.perf_counter()
    satir, ndosya = susan_oku()
    out["sorgu_ms"]["susan_delta"] = ms(t0)
    durum = {}
    for s, d, son_olcum, tespit in satir:                              # sensör başına son durum
        durum[s] = (d, son_olcum, tespit)
    out["susan_simdi"] = sorted([{"sensor_id": s, "son_olcum": v[1].isoformat(), "tespit": v[2].isoformat()}
                                 for s, v in durum.items() if v[0] == "sustu"], key=lambda x: x["son_olcum"])
    out["susan_olay_toplam"] = len(satir)
    out["susan_geri_donen"] = sum(1 for _, d, _, _ in satir if d.startswith("geri"))
    out["susan_delta_dosya"] = ndosya

    # ── toplu: sensör sağlığı ve bölge sıcaklık profili ──
    t0 = time.perf_counter()
    out["saglik_kayip_ilk10"] = [{"sensor_id": d["_id"], "bolge": d["bolge"], **d["saglik"]}
                                 for d in db.sensorler.find({}, {"bolge": 1, "saglik": 1})
                                 .sort("saglik.kayip_orani", DESCENDING).limit(10)]
    out["saglik_anomali_ilk10"] = [{"sensor_id": d["_id"], "bolge": d["bolge"], **d["saglik"]}
                                   for d in db.sensorler.find({}, {"bolge": 1, "saglik": 1})
                                   .sort("saglik.anomali_orani", DESCENDING).limit(10)]
    out["sorgu_ms"]["saglik"] = ms(t0)
    t0 = time.perf_counter()
    out["bolge_sicaklik"] = {d["_id"]: [s["ort_sicaklik"] for s in sorted(d["saatler"], key=lambda s: s["tr_saat"])]
                             for d in db.bolge_profil.find().sort("_id")}
    out["sorgu_ms"]["bolge_profil"] = ms(t0)
    return out


bas = time.time()
n = 0
while True:
    t0 = time.perf_counter()
    o = tur()
    o["tur"] = n
    o["tur_ms"] = ms(t0)
    with open("/kanit/pano/veri.json.tmp", "w", encoding="utf-8") as f:
        json.dump(o, f, ensure_ascii=False, default=str)
    os.replace("/kanit/pano/veri.json.tmp", "/kanit/pano/veri.json")
    ozet = {k: o[k] for k in ("zaman_utc", "tur", "tur_ms", "uyari_toplam", "uyari_son60s_yazilan",
                              "gecikme_s_son2dk", "susan_olay_toplam", "susan_delta_dosya")}
    ozet["susan_simdi"] = len(o["susan_simdi"])
    ozet["sorgu_ms"] = o["sorgu_ms"]
    with open("/kanit/pano/izlem.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(ozet, ensure_ascii=False, default=str) + "\n")
    print(json.dumps(ozet, ensure_ascii=False, default=str), flush=True)
    n += 1
    if a.sure and time.time() - bas >= a.sure:
        break
    time.sleep(max(0.0, a.aralik - (time.perf_counter() - t0)))
