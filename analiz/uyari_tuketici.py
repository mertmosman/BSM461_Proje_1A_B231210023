# -*- coding: utf-8 -*-
"""Adım 11 (Z6/Z8) — Kafka "uyarilar-<etiket>" konusunu MongoDB `iot.uyarilar`'a taşır, sonra P5'i ölçer.

    docker compose exec araclar python /analiz/uyari_tuketici.py --konu uyarilar-kart

Tüketici idempotent: belge _id = uyari_id (olayın 6 ham alanının özeti) ve yazma `replace_one(upsert=True)`.
Aynı mesaj iki kez gelse (akış işi yeniden başlayıp aynı yığını tekrar yazdığında) belge sayısı değişmez.
Konu iki kez baştan okunur: ikinci okumada belge sayısının değişmediği gösterilir.
P5: "son 15 dakikanın uyarıları", olay_zamani dizini ile; 200 ısınma + 3 tur × 2.000 sorgu.
Çıktı: kanit/uyari-tuketici-<konu>.json, olcumler.csv

Adım 12 (pano) için sürekli kip:
    docker compose exec araclar python /analiz/uyari_tuketici.py --konu uyarilar-pano --surekli
Koleksiyonu silmez, P5 ölçmez; konuyu dinler, her belgeye `yazildi` (MongoDB'ye yazıldığı an, UTC) ekler.
Pano uçtan uca gecikmeyi buradan okur: yazildi − kaynak_kafka_zamani. 60 s mesaj gelmezse durur.
"""
import argparse, json, random, statistics, sys, time, uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer
from pymongo import DESCENDING, MongoClient

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--surekli", action="store_true", help="Adım 12: canlı besleme (silme yok, P5 yok)")
a = ap.parse_args()
db = MongoClient("mongodb://mongo:27017")["iot"]


def tuket(bos_sinir=5):
    c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"uyari-{uuid.uuid4()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([a.konu])
    n, bos = 0, 0
    while bos < bos_sinir:
        m = c.poll(1.0)
        if m is None:
            bos += 1
            continue
        if m.error():
            continue
        bos = 0
        u = json.loads(m.value())
        u["_id"] = u.pop("uyari_id")
        u["olay_zamani"] = datetime.fromisoformat(u["olay_zamani"])
        if a.surekli:
            u["yazildi"] = datetime.now(timezone.utc)
        db.uyarilar.replace_one({"_id": u["_id"]}, u, upsert=True)
        n += 1
    c.close()
    return n


if a.surekli:
    print("surekli kip:", a.konu, flush=True)
    print("tuketilen mesaj:", tuket(bos_sinir=60), flush=True)
    sys.exit(0)

s = {"konu": a.konu}
db.uyarilar.delete_many({})
s["okuma1_mesaj"] = tuket()
s["okuma1_sonra_belge"] = db.uyarilar.count_documents({})
s["okuma2_mesaj"] = tuket()
s["okuma2_sonra_belge"] = db.uyarilar.count_documents({})
print(s)

son = db.uyarilar.find_one(sort=[("olay_zamani", DESCENDING)])["olay_zamani"]
bas = db.uyarilar.find_one(sort=[("olay_zamani", 1)])["olay_zamani"]


def p5():
    t = bas + (son - bas) * random.random()
    return list(db.uyarilar.find({"olay_zamani": {"$gte": t - timedelta(minutes=15), "$lte": t}})
                .sort("olay_zamani", DESCENDING))


e = db.uyarilar.find({"olay_zamani": {"$gte": son - timedelta(minutes=15)}}).sort("olay_zamani", DESCENDING).explain()
s["explain"] = {"plan": e["queryPlanner"]["winningPlan"].get("stage"),
                "alt": e["queryPlanner"]["winningPlan"].get("inputStage", {}).get("stage"),
                "taranan_belge": e["executionStats"]["totalDocsExamined"], "donen": e["executionStats"]["nReturned"]}
for _ in range(200):
    p5()
turlar = []
for _ in range(3):
    ms = []
    for _ in range(2000):
        t0 = time.perf_counter()
        p5()
        ms.append((time.perf_counter() - t0) * 1000)
    ms.sort()
    turlar.append({"p50": round(ms[1000], 3), "p99": round(ms[1980], 3), "max": round(ms[-1], 3)})
s["P5_turlar"] = turlar
s["P5_p99_ort_ms"] = round(statistics.mean(t["p99"] for t in turlar), 3)
print(json.dumps(s, ensure_ascii=False, default=str))
kaydet(adim=11, bilesen="Z6", olcum="servis_P5_son15dk_uyarilar_p99", deger=s["P5_p99_ort_ms"], birim="ms", tekrar=3,
       yontem=f"uyari_tuketici.py; {s['okuma1_sonra_belge']} uyarı belgesi, olay_zamani dizini; 3 tur × 2.000 sorgu, 200 ısınma",
       not_="tur p99=" + ";".join(str(t["p99"]) for t in turlar) + f"; plan {s['explain']}")
with open(f"/kanit/uyari-tuketici-{a.konu}.json", "w", encoding="utf-8") as f:
    json.dump(s, f, ensure_ascii=False, indent=2, default=str)
