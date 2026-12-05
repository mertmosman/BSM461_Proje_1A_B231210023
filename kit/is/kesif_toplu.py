# -*- coding: utf-8 -*-
"""Adım 8 öncesi keşif — anomali eşiğini ve "veri kaybı" tanımını VERİDEN belirlemek için.

    docker compose exec spark spark-submit is/kesif_toplu.py

  1. titresim ve sıcaklık dağılımı (yüzdelikler + kova histogramı): normal ile anomali arasında boşluk var mı?
  2. Sensörün kendi medyanından sıcaklık sapması: titreşim anomalisiyle birlikte mi geliyor?
  3. Sensör başına günlük olay sayısı: sensörler eşit mi gönderiyor, eksik gönderenler var mı?
Çıktı: kanit/kesif-toplu.json
"""
import json
from pyspark.sql import SparkSession, functions as F, types as T, Window as W

SEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("olay_zamani", T.StringType()), ("sensor_id", T.StringType()), ("bolge", T.StringType()),
    ("sicaklik", T.DoubleType()), ("nem", T.DoubleType()), ("titresim", T.DoubleType())]])
spark = SparkSession.builder.appName("kesif-toplu").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = (spark.read.schema(SEMA).json("s3a://ham/iot/")
      .withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani")))
      .filter(F.col("sensor_id").isNotNull())
      .dropDuplicates(["sensor_id", "olay_zamani"])).cache()
s = {}

# 1. dağılımlar
q = [0.5, 0.9, 0.99, 0.995, 0.999, 1.0]
s["titresim_yuzdelik"] = dict(zip(map(str, q), df.approxQuantile("titresim", q, 0.0001)))
kova = (df.filter(F.col("titresim").isNotNull())
          .groupBy((F.floor(F.col("titresim") * 4) / 4).alias("kova")).count().orderBy("kova").collect())
s["titresim_histogram_0.25"] = {f"{r['kova']:.2f}": r["count"] for r in kova}
print("titresim yüzdelik:", s["titresim_yuzdelik"])
print("titresim histogram (0.25 genişlik):", s["titresim_histogram_0.25"])

# 2. sensörün kendi medyanından sıcaklık sapması
med = df.groupBy("sensor_id").agg(F.expr("percentile_approx(sicaklik, 0.5)").alias("med_sic"))
d = df.join(F.broadcast(med), "sensor_id").withColumn("sapma", F.col("sicaklik") - F.col("med_sic"))
kova2 = (d.filter(F.col("sapma").isNotNull())
          .groupBy((F.floor(F.col("sapma") / 5) * 5).alias("kova")).count().orderBy("kova").collect())
s["sicaklik_sapma_histogram_5C"] = {str(int(r["kova"])): r["count"] for r in kova2}
s["birlikte"] = d.agg(
    F.sum(((F.col("titresim") > 1.0)).cast("int")).alias("titresim_gt_1"),
    F.sum(((F.col("sapma") > 10)).cast("int")).alias("sapma_gt_10"),
    F.sum(((F.col("titresim") > 1.0) & (F.col("sapma") > 10)).cast("int")).alias("ikisi_birden"),
).first().asDict()
print("sıcaklık sapması histogramı (5 °C):", s["sicaklik_sapma_histogram_5C"])
print("birlikte görülme:", s["birlikte"])

# 3. sensör başına günlük olay sayısı
g = df.groupBy("sensor_id", "tarih").count()
gq = g.approxQuantile("count", [0.0, 0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 1.0], 0.0)
s["sensor_gun_sayisi_yuzdelik"] = dict(zip(["min", "p1", "p5", "p25", "p50", "p75", "p95", "max"], gq))
ort = (g.groupBy("sensor_id").agg(F.avg("count").alias("gunluk_ort"))
         .withColumn("medyana_orani", F.col("gunluk_ort") / F.lit(gq[4])))
oran_kova = (ort.groupBy((F.floor(F.col("medyana_orani") * 10) / 10).alias("kova")).count()
               .orderBy("kova").collect())
s["sensor_medyana_orani_histogram_0.1"] = {f"{r['kova']:.1f}": r["count"] for r in oran_kova}
print("sensör-gün olay sayısı yüzdelik:", s["sensor_gun_sayisi_yuzdelik"])
print("sensörlerin günlük ortalaması ÷ medyan (0.1 kova):", s["sensor_medyana_orani_histogram_0.1"])

with open("/kanit/kesif-toplu.json", "w", encoding="utf-8") as f:
    json.dump(s, f, ensure_ascii=False, indent=2)
spark.stop()
