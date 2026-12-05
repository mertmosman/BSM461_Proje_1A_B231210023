# -*- coding: utf-8 -*-
"""Adım 9 (Z6) — servis verisini MongoDB'ye yükler (S3 Parquet → DuckDB → pymongo).

    docker compose --profile servis up -d
    docker compose exec araclar python /analiz/servis_yukle.py

Veri modeli (erişim desenlerine göre — rapor 9.1):
  sensorler   _id = sensor_id. Katalog + T2 sağlık + son günlerin günlük özeti GÖMÜLÜ (dizi ≤ 30: saklama 30 gün).
              P1 "sensör kartı" tek belge, tek okuma.
  saatlik     KOVA deseni: sensör başına GÜNDE BİR belge, 24 saat içinde gömülü.
              _id = "<sensor_id>|<yyyy-mm-dd>" → bir sensörün tarih aralığı _id üzerinde ARALIK taraması (P2).
  bolge_profil _id = bolge, 24 saatlik profil gömülü (P4).
  uyarilar    Akış uyarıları (uyari_tuketici.py yazar, _id = uyari_id). Bu betik yalnızca dizinlerini kurar, silmez.
Çıktı: kanit/servis-yukle.json
"""
import json
from collections import defaultdict

import duckdb
from pymongo import ASCENDING, DESCENDING, MongoClient

S3 = ("INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
      "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")
c = duckdb.connect()
c.execute(S3)


def oku(ad):
    rel = c.sql(f"SELECT * FROM read_parquet('s3://islenmis/servis/{ad}/*.parquet')")
    return [dict(zip(rel.columns, r)) for r in rel.fetchall()]


saatlik, sensor, bolge_saat = oku("saatlik"), oku("sensor"), oku("bolge_saat")
db = MongoClient("mongodb://mongo:27017")["iot"]
for k in ("sensorler", "saatlik", "bolge_profil"):
    db[k].drop()

# saatlik → kova belgeleri
kova = defaultdict(list)
for r in saatlik:
    kova[(r["sensor_id"], r["tr_tarih"])].append(
        {k: r[k] for k in ("tr_saat", "n", "ort_sicaklik", "ort_nem", "max_titresim", "anomali")})
belgeler = [{"_id": f"{s}|{t}", "sensor_id": s, "tarih": t, "saatler": sorted(h, key=lambda x: x["tr_saat"])}
            for (s, t), h in kova.items()]
db.saatlik.insert_many(belgeler)

# sensörler: katalog + sağlık + gömülü günlük özet
gunluk = defaultdict(list)
for b in belgeler:
    gunluk[b["sensor_id"]].append({"tarih": b["tarih"], "n": sum(h["n"] for h in b["saatler"]),
                                   "anomali": sum(h["anomali"] for h in b["saatler"])})
SAGLIK = ("olcum_sayisi", "beklenen", "anomali_sayisi", "kayip_orani", "anomali_orani")
db.sensorler.insert_many([{
    "_id": r["sensor_id"], "bolge": r["bolge"], "model": r["model"], "kurulum_yili": r["kurulum_yili"],
    "saglik": {k: r[k] for k in SAGLIK},
    "gunluk": sorted(gunluk[r["sensor_id"]], key=lambda g: g["tarih"], reverse=True)[:30],
} for r in sensor])
db.sensorler.create_index([("saglik.kayip_orani", DESCENDING)])      # P3 riskli sensörler
db.sensorler.create_index([("saglik.anomali_orani", DESCENDING)])

profil = defaultdict(list)
for r in bolge_saat:
    profil[r["bolge"]].append({k: r[k] for k in ("tr_saat", "ort_sicaklik", "ort_nem", "olcum_sayisi")})
db.bolge_profil.insert_many([{"_id": b, "saatler": sorted(h, key=lambda x: x["tr_saat"])} for b, h in profil.items()])

db.uyarilar.create_index([("olay_zamani", DESCENDING)])                # P5 son uyarılar
db.uyarilar.create_index([("sensor_id", ASCENDING), ("olay_zamani", DESCENDING)])

ozet = {}
for k in ("sensorler", "saatlik", "bolge_profil", "uyarilar"):
    st = db.command("collStats", k)
    ozet[k] = {"belge": st["count"], "ort_belge_bayt": st.get("avgObjSize", 0), "veri_bayt": st["size"],
               "dizinler": list(db[k].index_information())}
print(json.dumps(ozet, ensure_ascii=False, indent=1))
with open("/kanit/servis-yukle.json", "w", encoding="utf-8") as f:
    json.dump({"girdi_satir": {"saatlik": len(saatlik), "sensor": len(sensor), "bolge_saat": len(bolge_saat)},
               "koleksiyonlar": ozet}, f, ensure_ascii=False, indent=2)
