# -*- coding: utf-8 -*-
"""Adım 11 (Z8) — akış çalıştırmasının sonuçlarını Kafka'daki "gerçek"le karşılaştırır (toplu okuma).

    docker compose exec spark spark-submit is/akis_kontrol.py --konu <konu> --etiket <ad> [--uyari-konu uyarilar-<ad>]

Kaynak konu baştan sona toplu okunur:
  ham mesaj, tekil olay (6 alanın özeti h), tekrar; bölüm başına mesaj (denge); geç gelme (kafka_zamani − olay_zamani)
Karşılaştırılan:
  sayim_30dk / sayim_2dk Delta toplamı ↔ tekil olay → sayıma girmeyen ve fazla sayılan
  uyarılar konusu ↔ kaynaktaki tekil anomaliler; uyarı gecikmesi = uyarı mesajının Kafka zamanı − kaynak mesajın Kafka zamanı
  susan (A2) ↔ kaynaktaki gerçek sessizlikler (bir sensörün art arda iki ölçümü arasında > esik s)
Çıktı: kanit/akis-kontrol-<etiket>.json
"""
import argparse, json
from pyspark.sql import SparkSession, functions as F, Window as W

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--etiket", required=True)
ap.add_argument("--uyari-konu", default=None)
ap.add_argument("--esik", type=int, default=15)
a = ap.parse_args()

spark = SparkSession.builder.appName(f"akis-kontrol-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
KOK = f"s3a://tablolar/akis/{a.etiket}"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALAN = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]


def kafka(konu):
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", konu).option("startingOffsets", "earliest").option("endingOffsets", "latest").load())


def yuzde(df, kol, qs=(0.5, 0.95, 0.99, 1.0)):
    return dict(zip([f"p{int(q * 100)}" for q in qs], [round(x, 3) for x in df.approxQuantile(kol, list(qs), 0.0)]))


s = {"konu": a.konu, "etiket": a.etiket}
k = kafka(a.konu)
o = (k.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.col("timestamp").alias("kz"), "partition")
       .select("o.*", "kz", "partition").withColumn("h", F.xxhash64(*ALAN))
       .withColumn("oz", F.to_timestamp("olay_zamani"))
       .withColumn("gec_s", F.col("kz").cast("double") - F.col("oz").cast("double"))).cache()
s["ham_mesaj"] = o.count()
tekil = o.dropDuplicates(["h"]).cache()
s["tekil_olay"] = tekil.count()
s["tekrar_mesaj"] = s["ham_mesaj"] - s["tekil_olay"]
bol = {r["partition"]: r["count"] for r in o.groupBy("partition").count().collect()}
s["bolum_mesaj"] = dict(sorted(bol.items()))
s["bolum_en_dolu_div_ort"] = round(max(bol.values()) / (sum(bol.values()) / len(bol)), 3)
s["gec_1s_ustu"] = tekil.filter("gec_s > 1").count()
s["gec_oran"] = round(s["gec_1s_ustu"] / s["tekil_olay"], 5)
s["gec_s_yuzdelik_gec_olanlar"] = yuzde(tekil.filter("gec_s > 1"), "gec_s")
s["gec_120s_ustu"] = tekil.filter("gec_s > 120").count()
s["gec_1800s_ustu"] = tekil.filter("gec_s > 1800").count()

for dk in (30, 2):
    try:
        t = spark.read.format("delta").load(f"{KOK}/sayim_{dk}dk")
    except Exception:  # noqa: BLE001 — bu çalıştırmada sayım sorgusu yoktu (--sorgular)
        continue
    toplam = t.agg(F.sum("olay_sayisi")).first()[0] or 0
    s[f"sayim_{dk}dk"] = {"sayilan": toplam, "sayima_girmeyen": s["tekil_olay"] - toplam,
                          "sayima_girmeyen_oran": round((s["tekil_olay"] - toplam) / s["tekil_olay"], 5),
                          "ham_mesaja_gore_fark": s["ham_mesaj"] - toplam}
    # bire bir kontrol: (pencere, sensör) bazında gerçek sayım ile akışın sayımı
    gercek = (tekil.groupBy(F.window("oz", "1 minute").start.alias("pencere"), "sensor_id")
                   .agg(F.count("*").alias("gercek")))
    j = (gercek.alias("g").join(t.alias("t"), (F.col("g.pencere") == F.col("t.pencere"))
                                & F.col("g.sensor_id").eqNullSafe(F.col("t.sensor_id")), "full")   # boş sensor_id de bir grup
           .select("gercek", "olay_sayisi").fillna(0, ["gercek", "olay_sayisi"]))
    s[f"sayim_{dk}dk"]["fazla_sayilan_grup"] = j.filter("olay_sayisi > gercek").count()
    s[f"sayim_{dk}dk"]["eksik_sayilan_grup"] = j.filter("olay_sayisi < gercek").count()
    s[f"sayim_{dk}dk"]["grup"] = j.count()

if a.uyari_konu:
    u = (kafka(a.uyari_konu)
         .select(F.from_json(F.col("value").cast("string"),
                             "uyari_id STRING, sensor_id STRING, olay_zamani STRING, kaynak_kafka_zamani STRING").alias("u"),
                 F.col("timestamp").alias("uz"))
         .select("u.*", "uz")
         .withColumn("gecikme_s", F.col("uz").cast("double") - F.to_timestamp("kaynak_kafka_zamani").cast("double"))
         .cache())
    gercek_anomali = tekil.filter("titresim > 1.0")
    s["A1"] = {"uyari_mesaj": u.count(), "tekil_uyari": u.select("uyari_id").distinct().count(),
               "kaynakta_tekil_anomali": gercek_anomali.count(),
               "uyarisi_olmayan_anomali": gercek_anomali.select(F.col("h").cast("string").alias("uyari_id"))
                                                         .join(u, "uyari_id", "left_anti").count(),
               "gecikme_s": yuzde(u, "gecikme_s")}
    bas = o.agg(F.min("kz")).first()[0].timestamp()
    u2 = u.withColumn("dk", F.floor((F.to_timestamp("kaynak_kafka_zamani").cast("double") - bas) / 60))
    s["A1"]["gecikme_5s_ustu"] = u.filter("gecikme_s > 5").count()
    s["A1"]["ilk_30s_sonrasi_gecikme_s"] = yuzde(u2.filter(F.to_timestamp("kaynak_kafka_zamani").cast("double") >= bas + 30), "gecikme_s")
    s["A1"]["dakika_bazinda"] = {int(r["dk"]): {"n": r["n"], "p50": round(r["p50"], 2), "max": round(r["mx"], 2),
                                                "5s_ustu": r["ust"]}
                                 for r in u2.groupBy("dk").agg(F.count("*").alias("n"),
                                                               F.expr("percentile(gecikme_s, 0.5)").alias("p50"),
                                                               F.max("gecikme_s").alias("mx"),
                                                               F.sum((F.col("gecikme_s") > 5).cast("int")).alias("ust"))
                                                          .orderBy("dk").collect()}

# A2: gerçek sessizlikler — bir sensörün art arda iki ölçümü arasında > esik s (konunun sonuna kadar olan da dahil)
son = tekil.filter("gec_s <= 1").agg(F.max("oz")).first()[0]
w = W.partitionBy("sensor_id").orderBy("oz")
# Yalnızca ZAMANINDA gelen olaylar (gec_s <= 1): geç olaylar geçmişe dağılır ve aralarında yapay boşluk yaratır;
# canlı dedektör de bir sessizliği ancak zamanında gelen olaylarla görebilir.
g = (tekil.filter(F.col("sensor_id").isNotNull() & (F.col("gec_s") <= 1)).select("sensor_id", "oz")
         .withColumn("sonraki", F.coalesce(F.lead("oz").over(w), F.lit(son).cast("timestamp")))
         .withColumn("bosluk", F.col("sonraki").cast("double") - F.col("oz").cast("double"))
         .filter(F.col("bosluk") > a.esik))
gercek_sus = {(r["sensor_id"], round(r["oz"].timestamp(), 3)): r["bosluk"] for r in g.collect()}
try:
    t = spark.read.format("delta").load(f"{KOK}/susan").filter("durum = 'sustu'").collect()
except Exception:  # noqa: BLE001
    t = []
tespit = {(r["sensor_id"], round(r["son_olcum"].timestamp(), 3)): r["tespit"].timestamp() - r["son_olcum"].timestamp()
          for r in t}
dogru = set(tespit) & set(gercek_sus)
gec = sorted(tespit[x] for x in dogru)
s["A2"] = {"esik_s": a.esik, "gercek_sessizlik": len(gercek_sus),
           "gercek_sessizlik_60s_ustu": sum(1 for v in gercek_sus.values() if v > 60),
           "tespit": len(tespit), "dogru_tespit": len(dogru),
           "yanlis_alarm": len(set(tespit) - set(gercek_sus)), "kacan": len(set(gercek_sus) - set(tespit)),
           "kacan_ornek": sorted(set(gercek_sus) - set(tespit))[:5],
           "tespit_gecikmesi_s_son_olcumden": {"p50": round(gec[len(gec) // 2], 2), "max": round(gec[-1], 2)} if gec else None}
print(json.dumps(s, ensure_ascii=False, indent=1, default=str))
with open(f"/kanit/akis-kontrol-{a.etiket}.json", "w", encoding="utf-8") as f:
    json.dump(s, f, ensure_ascii=False, indent=2, default=str)
spark.stop()
