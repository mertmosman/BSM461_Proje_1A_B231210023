# -*- coding: utf-8 -*-
"""Adım 13 (Z10) — akış çıktısından grafik verisi: dakika başına gerçek olay ↔ akışın saydığı.

    docker compose exec spark spark-submit is/akis_dakika.py --etiket gec03

Gerçek: Kafka sensorler-<etiket> konusunun tamamı toplu okunur, tekil olaylar (6 ham alanın xxhash64'ü,
akis_is.py ile aynı tanım) olay zamanının dakikasına göre sayılır.
Akış: tablolar/akis/<etiket>/sayim_30dk ve sayim_2dk Delta tabloları (pencere başına toplam).
Çıktı: kanit/sonuc/akis_dakika_<etiket>.csv  (dakika, gercek, sayim_30dk, sayim_2dk, gec_1s_ustu)
Grafik: analiz/grafikler.py çizer.
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
a = ap.parse_args()
spark = SparkSession.builder.appName(f"akis-dakika-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALAN = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
KOK = f"s3a://tablolar/akis/{a.etiket}"

k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
     .option("subscribe", f"sensorler-{a.etiket}").option("startingOffsets", "earliest")
     .option("endingOffsets", "latest").load())
o = (k.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.col("timestamp").alias("kz"))
      .select("o.*", "kz").withColumn("h", F.xxhash64(*ALAN)).dropDuplicates(["h"])
      .withColumn("oz", F.to_timestamp("olay_zamani")))
gercek = (o.groupBy(F.date_trunc("minute", "oz").alias("dakika"))
           .agg(F.count("*").alias("gercek"),
                F.sum(((F.col("kz").cast("double") - F.col("oz").cast("double")) > 1).cast("int")).alias("gec_1s_ustu")))
sonuc = gercek
for dk in (30, 2):
    t = (spark.read.format("delta").load(f"{KOK}/sayim_{dk}dk")
         .groupBy(F.col("pencere").alias("dakika")).agg(F.sum("olay_sayisi").alias(f"sayim_{dk}dk")))
    sonuc = sonuc.join(t, "dakika", "full")
KOL = ["gercek", "sayim_30dk", "sayim_2dk", "gec_1s_ustu"]
satir = sonuc.fillna(0, KOL).orderBy("dakika").collect()          # Spark kapsayıcısında pandas yok
with open(f"/kanit/sonuc/akis_dakika_{a.etiket}.csv", "w", encoding="utf-8") as f:
    f.write("dakika_utc," + ",".join(KOL) + "\n")
    for r in satir:
        f.write(r["dakika"].strftime("%Y-%m-%dT%H:%M") + "," + ",".join(str(int(r[c])) for c in KOL) + "\n")
        print(r["dakika"].strftime("%H:%M"), *(int(r[c]) for c in KOL))
print("toplam", {c: sum(int(r[c]) for r in satir) for c in KOL})
spark.stop()
