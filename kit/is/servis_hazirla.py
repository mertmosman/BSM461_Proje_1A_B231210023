# -*- coding: utf-8 -*-
"""Adım 9 (Z6) — servis deposuna gidecek, ÖNCEDEN TOPLANMIŞ veriyi hazırlar (Spark → S3 Parquet).

    docker compose exec spark spark-submit is/servis_hazirla.py

Servis deposuna ham ölçüm (3 milyon satır) değil, panonun soracağı sorulara hazır cevaplar gider:
  s3a://islenmis/servis/saatlik/  sensör × gün (TR) × saat (TR): n, ort sıcaklık/nem, en yüksek titreşim, anomali
  s3a://islenmis/servis/sensor/   sensör kataloğu + T2 sağlık satırı
  s3a://islenmis/servis/bolge_saat/  T1 (bölge × saat)
Ardından: docker compose exec araclar python /analiz/servis_yukle.py
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("servis-hazirla").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
HEDEF = "s3a://islenmis/servis"

olcum = spark.read.format("delta").load("s3a://tablolar/iot_olcum")
tr = F.from_utc_timestamp("ts", "Europe/Istanbul")
saatlik = (olcum.withColumn("tr_tarih", F.date_format(tr, "yyyy-MM-dd"))
                .groupBy("sensor_id", "tr_tarih", "tr_saat")
                .agg(F.count("*").alias("n"),
                     F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                     F.round(F.avg("nem"), 2).alias("ort_nem"),
                     F.round(F.max("titresim"), 3).alias("max_titresim"),
                     F.sum(F.col("anomali").cast("int")).alias("anomali")))
saatlik.coalesce(1).write.mode("overwrite").parquet(f"{HEDEF}/saatlik")

katalog = (spark.read.option("header", True).option("inferSchema", True)
                .csv("s3a://ham/boyut/iot/sensorler.csv"))
t2 = spark.read.format("delta").load("s3a://tablolar/iot_t2_sensor_saglik").drop("model", "kurulum_yili")
katalog.join(t2, "sensor_id", "left").coalesce(1).write.mode("overwrite").parquet(f"{HEDEF}/sensor")

spark.read.format("delta").load("s3a://tablolar/iot_t1_bolge_saat").coalesce(1) \
     .write.mode("overwrite").parquet(f"{HEDEF}/bolge_saat")

print("saatlik satır:", spark.read.parquet(f"{HEDEF}/saatlik").count(),
      "| sensör:", spark.read.parquet(f"{HEDEF}/sensor").count(),
      "| bölge-saat:", spark.read.parquet(f"{HEDEF}/bolge_saat").count())
spark.stop()
