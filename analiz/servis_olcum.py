# -*- coding: utf-8 -*-
"""Adım 9 (Z6) — erişim desenlerinin gecikmesi (p50/p95/p99), kart sınırı p99 ≤ 50 ms.

    docker compose exec araclar python /analiz/servis_olcum.py [--sorgu 2000 --tur 3]

İstemci: araclar kapsayıcısı → mongo kapsayıcısı (Docker ağı üzerinden, pymongo). Her desen için
200 ısınma sorgusu, ardından --tur kez --sorgu adet rastgele parametreli sorgu; süre istemci tarafında
(perf_counter, ağ gidiş-dönüşü dahil). Ayrıca her desenin explain() özeti (plan aşaması, taranan belge).
P2'nin bir de anahtar kullanmayan sürümü ölçülür (aynı soru, _id aralığı yerine alan filtresi → COLLSCAN).
Çıktı: kanit/servis-olcum.json, olcumler.csv
"""
import argparse, json, random, statistics, sys, time

from pymongo import DESCENDING, MongoClient

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--sorgu", type=int, default=2000)
ap.add_argument("--tur", type=int, default=3)
a = ap.parse_args()

db = MongoClient("mongodb://mongo:27017")["iot"]
random.seed(461)
SENSORLER = sorted(db.sensorler.distinct("_id"))
TARIHLER = sorted(db.saatlik.distinct("tarih"))
BOLGELER = sorted(db.bolge_profil.distinct("_id"))


def gun_cifti():
    i = random.randrange(1, len(TARIHLER))
    return TARIHLER[i - 1], TARIHLER[i]


def p1():
    s = random.choice(SENSORLER)
    return db.sensorler.find_one({"_id": s})


def p2_sorgu():
    s, (d1, d2) = random.choice(SENSORLER), gun_cifti()
    return db.saatlik, {"_id": {"$gte": f"{s}|{d1}", "$lte": f"{s}|{d2}"}}


def p2_alan_sorgu():
    s, (d1, d2) = random.choice(SENSORLER), gun_cifti()
    return db.saatlik, {"sensor_id": s, "tarih": {"$gte": d1, "$lte": d2}}


def p2():
    k, f = p2_sorgu()
    return list(k.find(f))


def p2_alan():
    k, f = p2_alan_sorgu()
    return list(k.find(f))


def p3():
    return list(db.sensorler.find({}, {"gunluk": 0}).sort("saglik.kayip_orani", DESCENDING).limit(20))


def p4():
    return db.bolge_profil.find_one({"_id": random.choice(BOLGELER)})


def explain(koleksiyon, filtre, **kw):
    cur = koleksiyon.find(filtre)
    if "sort" in kw:
        cur = cur.sort(*kw["sort"]).limit(kw["limit"])
    e = cur.explain()
    plan, ex = e["queryPlanner"]["winningPlan"], e["executionStats"]
    asamalar = []
    while plan:
        asamalar.append(plan.get("stage"))
        plan = plan.get("inputStage")
    return {"plan": " ← ".join(asamalar), "taranan_belge": ex["totalDocsExamined"],
            "taranan_dizin_anahtari": ex["totalKeysExamined"], "donen": ex["nReturned"]}


DESENLER = {
    "P1_sensor_karti": (p1, lambda: explain(db.sensorler, {"_id": SENSORLER[17]})),
    "P2_sensor_48saat_id_araligi": (p2, lambda: explain(*p2_sorgu())),
    "P2_sensor_48saat_alan_filtresi": (p2_alan, lambda: explain(*p2_alan_sorgu())),
    "P3_riskli_20_sensor": (p3, lambda: explain(db.sensorler, {}, sort=("saglik.kayip_orani", DESCENDING), limit=20)),
    "P4_bolge_profili": (p4, lambda: explain(db.bolge_profil, {"_id": BOLGELER[0]})),
}


def yuzdelik(x, q):
    x = sorted(x)
    return x[min(len(x) - 1, int(round(q * (len(x) - 1))))]


YONTEM = (f"servis_olcum.py; araclar→mongo (Docker ağı), pymongo 4.10, MongoDB 7.0 tek düğüm; "
          f"{a.sorgu} rastgele sorgu/tur, 200 ısınma; istemci tarafı süre")
sonuc = {}
for ad, (f, ex) in DESENLER.items():
    for _ in range(200):
        f()
    turlar = []
    for _ in range(a.tur):
        ms = []
        for _ in range(a.sorgu):
            t = time.perf_counter()
            f()
            ms.append((time.perf_counter() - t) * 1000)
        turlar.append({"p50": round(yuzdelik(ms, .5), 3), "p95": round(yuzdelik(ms, .95), 3),
                       "p99": round(yuzdelik(ms, .99), 3), "max": round(max(ms), 3)})
    p99 = [t["p99"] for t in turlar]
    sonuc[ad] = {"turlar": turlar, "p99_ort_ms": round(statistics.mean(p99), 3), "explain": ex()}
    print(ad, json.dumps(sonuc[ad], ensure_ascii=False))
    kaydet(adim=9, bilesen="Z6", olcum=f"servis_{ad}_p99", deger=sonuc[ad]["p99_ort_ms"], birim="ms",
           tekrar=a.tur, yontem=YONTEM,
           not_="tur p99=" + ";".join(f"{x:.3f}" for x in p99) + f"; p50 ort={statistics.mean(t['p50'] for t in turlar):.3f} ms; "
                + f"plan {sonuc[ad]['explain']['plan']}, taranan belge {sonuc[ad]['explain']['taranan_belge']}")

with open("/kanit/servis-olcum.json", "w", encoding="utf-8") as fp:
    json.dump(sonuc, fp, ensure_ascii=False, indent=2)
