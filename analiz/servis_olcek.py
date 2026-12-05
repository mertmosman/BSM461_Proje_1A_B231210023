# -*- coding: utf-8 -*-
"""Adım 9 (Z6) — seçimi sınayan iki ek ölçüm.

    docker compose exec araclar python /analiz/servis_olcek.py

A) Alternatif: servis deposu OLMADAN, aynı P2 sorusunu doğrudan veri gölünden sormak
   (DuckDB → S3 Parquet `islenmis/servis/saatlik`, aynı önceden toplanmış veri). 1 ısınma + 100 sorgu.
B) Ölçek: `saatlik` koleksiyonunun 20 katı belge sayısı (sensör × gün) — gerçek belgelerin kopyası,
   sensör kimliği "-k<i>" ekiyle çoğaltılıyor (200 sensör × 15 gün → 4.000 sensör × 15 gün = 60.000 belge;
   ölçüm değerleri UYDURULMUYOR, yalnızca belge sayısı büyütülüyor). Aynı P2 sorusu _id aralığıyla ↔ alan
   filtresiyle (dizinsiz) ↔ alan filtresi + bileşik dizin. Ölçüm bitince koleksiyon silinir.
Çıktı: kanit/servis-olcek.json, olcumler.csv
"""
import json, random, statistics, sys, time

import duckdb
from pymongo import ASCENDING, MongoClient

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

random.seed(461)
db = MongoClient("mongodb://mongo:27017")["iot"]
SENSORLER = sorted(db.sensorler.distinct("_id"))
TARIHLER = sorted(db.saatlik.distinct("tarih"))
sonuc = {}


def yuzdelik(x, q):
    x = sorted(x)
    return x[min(len(x) - 1, int(round(q * (len(x) - 1))))]


def olc(f, n):
    for _ in range(max(1, n // 10)):
        f()
    ms = []
    for _ in range(n):
        t = time.perf_counter()
        f()
        ms.append((time.perf_counter() - t) * 1000)
    return {"n": n, "p50": round(yuzdelik(ms, .5), 3), "p99": round(yuzdelik(ms, .99), 3), "max": round(max(ms), 3)}


def gun():
    i = random.randrange(1, len(TARIHLER))
    return TARIHLER[i - 1], TARIHLER[i]


# ── A) veri gölünden doğrudan ───────────────────────────────────────────
c = duckdb.connect()
c.execute("INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
          "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")


def gol():
    s, (d1, d2) = random.choice(SENSORLER), gun()
    return c.execute("SELECT * FROM read_parquet('s3://islenmis/servis/saatlik/*.parquet') "
                     "WHERE sensor_id = ? AND tr_tarih BETWEEN ? AND ?", [s, d1, d2]).fetchall()


sonuc["A_duckdb_s3_parquet_P2"] = olc(gol, 100)
print("A", sonuc["A_duckdb_s3_parquet_P2"])

# ── B) 20 kat belge ─────────────────────────────────────────────────────
KAT = 20
db.saatlik_olcek.drop()
kaynak = list(db.saatlik.find())
for i in range(KAT):
    db.saatlik_olcek.insert_many([{**b, "_id": f"{b['sensor_id']}-k{i:02d}|{b['tarih']}",
                                   "sensor_id": f"{b['sensor_id']}-k{i:02d}"} for b in kaynak])
st = db.command("collStats", "saatlik_olcek")
sonuc["B_koleksiyon"] = {"belge": st["count"], "veri_bayt": st["size"]}
print("B koleksiyon", sonuc["B_koleksiyon"])
OS = [f"{s}-k{i:02d}" for s in SENSORLER for i in range(KAT)]


def id_araligi():
    s, (d1, d2) = random.choice(OS), gun()
    return list(db.saatlik_olcek.find({"_id": {"$gte": f"{s}|{d1}", "$lte": f"{s}|{d2}"}}))


def alan():
    s, (d1, d2) = random.choice(OS), gun()
    return list(db.saatlik_olcek.find({"sensor_id": s, "tarih": {"$gte": d1, "$lte": d2}}))


def plan(filtre):
    e = db.saatlik_olcek.find(filtre).explain()
    return {"plan": e["queryPlanner"]["winningPlan"].get("stage"),
            "taranan_belge": e["executionStats"]["totalDocsExamined"]}


s0, (d1, d2) = OS[0], (TARIHLER[0], TARIHLER[1])
sonuc["B_id_araligi"] = {**olc(id_araligi, 2000), **plan({"_id": {"$gte": f"{s0}|{d1}", "$lte": f"{s0}|{d2}"}})}
sonuc["B_alan_dizinsiz"] = {**olc(alan, 200), **plan({"sensor_id": s0, "tarih": {"$gte": d1, "$lte": d2}})}
db.saatlik_olcek.create_index([("sensor_id", ASCENDING), ("tarih", ASCENDING)])
sonuc["B_alan_bilesik_dizin"] = {**olc(alan, 2000), **plan({"sensor_id": s0, "tarih": {"$gte": d1, "$lte": d2}})}
for k in ("B_id_araligi", "B_alan_dizinsiz", "B_alan_bilesik_dizin"):
    print(k, sonuc[k])
db.saatlik_olcek.drop()

Y = "servis_olcek.py; araclar→mongo/s3 (Docker ağı); istemci tarafı süre"
for k, v in sonuc.items():
    if "p99" in v:
        kaydet(adim=9, bilesen="Z6", olcum=f"servis_{k}_p99", deger=v["p99"], birim="ms", tekrar=v["n"],
               yontem=Y + ("; 60.000 belge (gerçek belgelerin 20 kopyası)" if k.startswith("B") else ""),
               not_=f"p50={v['p50']} ms" + (f"; plan {v['plan']}, taranan belge {v['taranan_belge']}" if "plan" in v else ""))
with open("/kanit/servis-olcek.json", "w", encoding="utf-8") as fp:
    json.dump(sonuc, fp, ensure_ascii=False, indent=2)
