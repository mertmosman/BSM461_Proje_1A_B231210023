# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 3 (IoT), grup B231210023.  (Kitin orijinal iskeleti: is/toplu_is_iskelet.py)

    ham JSON (s3://ham/iot) ─▶ temizleme ─▶ Delta iot_olcum ─▶ T1 ve T2 ─▶ Delta sonuç tabloları + kanit/sonuc/*.csv
                                  ▲ sensorler.csv (boyut tablosu, join)

Sorular:
  T1 — Bölgelere göre sıcaklık ve nem günün saatine (Türkiye saati) göre nasıl değişiyor?
  T2 — Sensör başına veri kaybı oranı ve anomali sıklığı; model / kurulum yılına göre fark var mı?

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py                          # tam hat
  docker compose exec spark spark-submit is/toplu_is.py --sadece-sorgu --join smj --tekrar 3   # performans ölçümü
  ... --bekle 300      # iş bitince Spark UI'ı (localhost:4040) 300 s açık tut — ekran görüntüsü için

Kararlar (gerekçe ve ölçümler: rapor Bölüm 7 ve 10):
  • Anomali  = titresim > 1.0. Veride normal ölçümler 0–0,5 arasında, anomaliler 1,5–4,0 arasında; arada hiç
               ölçüm yok (kanit/kesif-toplu.json). 1.0 bu boşluğun ortası. Sıcaklık sıçramaları (sensör
               medyanından > 10 °C) neredeyse birebir aynı olaylar (12.155 / 12.162).
  • Kayıp    = 1 − (sensörün o günkü ölçüm sayısı ÷ o günün sensör medyanı). Sensörler aynı sıklıkta ölçmeli;
               medyandan eksik olan kısım "gelmeyen veri"dir.
  • Kirli kayıt: sensor_id yok → karantina tablosu (hiçbir sensöre bağlanamaz); bolge yok → boyut tablosundan
               DÜZELTİLİR; ölçüm değeri yok → satır tutulur (ölçüm GELDİ, kayıp hesabına girer), ortalamalara
               null olarak girmez; tekrar → 6 ham alanın tamamıyla (tam satır) tekilleştirilir
               (ilk denemedeki (sensor_id, olay_zamani) anahtarı gerçek ölçümleri de siliyordu: rapor 6.2).
"""
import argparse, json, statistics, sys, time, urllib.request
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot", choices=["iot"])
ap.add_argument("--join", default="otomatik", choices=["otomatik", "broadcast", "smj"],
                help="T2'deki olay ⋈ sensorler join stratejisi")
ap.add_argument("--sadece-sorgu", action="store_true", help="temizleme/yazma yapma; yalnızca T2'yi ölç")
ap.add_argument("--tekrar", type=int, default=1, help="T2 sorgusunu kaç kez ölç (1 ısınma ayrıca)")
ap.add_argument("--bekle", type=int, default=0, help="bitince Spark UI'ı bu kadar saniye açık tut")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-iot-{a.join}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
if a.join == "smj":                         # broadcast'i tamamen kapat → sort-merge join
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")   # Adım 6 kararı

HAM = "s3a://ham/iot/"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
KARANTINA = "s3a://islenmis/iot_karantina"
OLCUM = "s3a://tablolar/iot_olcum"
T1_TABLO = "s3a://tablolar/iot_t1_bolge_saat"
T2_TABLO = "s3a://tablolar/iot_t2_sensor_saglik"
SONUC = "/kanit/sonuc"
ANOMALI_ESIK = 1.0

SEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("olay_zamani", T.StringType()), ("sensor_id", T.StringType()), ("bolge", T.StringType()),
    ("sicaklik", T.DoubleType()), ("nem", T.DoubleType()), ("titresim", T.DoubleType())]])
BOYUT_SEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("sensor_id", T.StringType()), ("bolge", T.StringType()),
    ("model", T.StringType()), ("kurulum_yili", T.IntegerType())]])

sensorler = spark.read.option("header", True).schema(BOYUT_SEMA).csv(BOYUT)
import os  # noqa: E402
_bellek_gb = round(int(next(l.split()[1] for l in open("/proc/meminfo") if l.startswith("MemTotal"))) / 1e6, 1)
y = f"toplu_is.py; 3.000.000 satır; Spark local[*], Docker {_bellek_gb} GB, {os.cpu_count()} çekirdek"  # makineden okunur

# ── 1–2. Oku ve temizle ────────────────────────────────────────────────────
if not a.sadece_sorgu:
    t0 = time.time()
    ham = (spark.read.schema(SEMA).json(HAM)                       # şema elle: çıkarım için fazladan okuma yok
           .withColumn("ts", F.to_timestamp("olay_zamani")))
    n_ham = ham.count()

    karantina = ham.filter(F.col("sensor_id").isNull())
    n_karantina = karantina.count()
    karantina.write.mode("overwrite").parquet(KARANTINA)

    # Tekrar = altı alanın hepsi aynı. İlk denemede (sensor_id, olay_zamani) anahtarı 5.926 satır attı; gerçek
    # tekrar 5.912 → 14 farklı ölçüm aynı sensörde aynı milisaniyeye düşmüş ve yanlışlıkla silinmişti.
    tekil = ham.filter(F.col("sensor_id").isNotNull()).dropDuplicates(
        ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"])
    n_tekil = tekil.count()

    bolgesiz = tekil.filter(F.col("bolge").isNull()).count()
    temiz = (tekil.join(F.broadcast(sensorler.select("sensor_id", F.col("bolge").alias("bolge_boyut"))),
                        "sensor_id", "left")
             .withColumn("bolge_duzeltildi", F.col("bolge").isNull())
             .withColumn("bolge", F.coalesce("bolge", "bolge_boyut")).drop("bolge_boyut")
             .withColumn("tarih", F.to_date("ts"))
             .withColumn("tr_saat", F.hour(F.from_utc_timestamp("ts", "Europe/Istanbul")))
             .withColumn("anomali", F.col("titresim") > ANOMALI_ESIK))
    temiz.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
         .partitionBy("tarih").save(OLCUM)
    sure_temizle = time.time() - t0

    eksik_olcum = (spark.read.format("delta").load(OLCUM)
                   .filter(F.col("sicaklik").isNull() | F.col("nem").isNull() | F.col("titresim").isNull()).count())
    kirli = {"ham": n_ham, "karantina_sensor_id_yok": n_karantina,
             "tekrar_atilan": n_ham - n_karantina - n_tekil, "bolge_duzeltilen": bolgesiz,
             "olcum_degeri_eksik_tutulan": eksik_olcum, "temiz": n_tekil, "sure_s": round(sure_temizle, 1)}
    print("temizleme:", json.dumps(kirli, ensure_ascii=False))
    with open("/kanit/toplu-temizleme.json", "w", encoding="utf-8") as f:
        json.dump(kirli, f, ensure_ascii=False, indent=2)
    for k in ["karantina_sensor_id_yok", "tekrar_atilan", "bolge_duzeltilen", "olcum_degeri_eksik_tutulan", "temiz"]:
        kaydet(adim=8, bilesen="Z10", olcum=f"temizleme_{k}", deger=kirli[k], birim="satır", yontem=y)

olcum = spark.read.format("delta").load(OLCUM)

# ── 3. T1: bölge × Türkiye saati ───────────────────────────────────────────
t1 = (olcum.groupBy("bolge", "tr_saat")
           .agg(F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                F.round(F.avg("nem"), 2).alias("ort_nem"),
                F.count("*").alias("olcum_sayisi"))
           .orderBy("bolge", "tr_saat"))


# ── 4. T2: sensör sağlığı (olay ⋈ sensorler — join stratejisi burada ölçülür) ──
def t2_sorgu():
    s = sensorler.select("sensor_id", "model", "kurulum_yili")
    s = F.broadcast(s) if a.join == "broadcast" else s
    ev = olcum.select("sensor_id", "tarih", "anomali").join(s, "sensor_id")
    gunluk = (ev.groupBy("sensor_id", "model", "kurulum_yili", "tarih")
                .agg(F.count("*").alias("n"), F.sum(F.col("anomali").cast("int")).alias("a")))
    medyan = gunluk.groupBy("tarih").agg(F.expr("percentile_approx(n, 0.5)").alias("gun_medyan"))
    return (gunluk.join(medyan, "tarih")
                  .groupBy("sensor_id", "model", "kurulum_yili")
                  .agg(F.sum("n").alias("olcum_sayisi"), F.sum("gun_medyan").alias("beklenen"),
                       F.sum("a").alias("anomali_sayisi"))
                  .withColumn("kayip_orani", F.round(1 - F.col("olcum_sayisi") / F.col("beklenen"), 4))
                  .withColumn("anomali_orani", F.round(F.col("anomali_sayisi") / F.col("olcum_sayisi"), 5))
                  .orderBy(F.desc("kayip_orani")))


t2 = t2_sorgu()
with open(f"/kanit/explain-t2-{a.join}.txt", "w", encoding="utf-8") as f:
    f.write(t2._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")))
print(f"explain → kanit/explain-t2-{a.join}.txt")

t2_sorgu().collect()                                   # ısınma (sayılmaz)
sureler = []
for _ in range(a.tekrar):
    t0 = time.time()
    t2_sorgu().collect()
    sureler.append(time.time() - t0)
print(f"T2 süresi [{a.join}]: {', '.join(f'{x:.2f}' for x in sureler)} s → ort {statistics.mean(sureler):.2f} s")
if a.tekrar >= 3:
    kaydet(adim=8, bilesen="Z5", olcum=f"t2_sure_{a.join}", deger=round(statistics.mean(sureler), 3), birim="s",
           tekrar=len(sureler), yontem=y + f"; T2 sorgusu collect(); join={a.join}; 1 ısınma",
           not_="degerler=" + ";".join(f"{x:.3f}" for x in sureler))

# ── 5. Yaz: Delta sonuç tabloları + grafik için küçük CSV'ler ──────────────
if not a.sadece_sorgu:
    import csv, os
    os.makedirs(SONUC, exist_ok=True)

    def csv_yaz(df, ad):                     # spark kapsayıcısında pandas yok; sonuçlar küçük (≤ 200 satır)
        satirlar = df.collect()
        with open(f"{SONUC}/{ad}", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(df.columns)
            w.writerows([list(r) for r in satirlar])

    t1.write.format("delta").mode("overwrite").save(T1_TABLO)
    t2.write.format("delta").mode("overwrite").save(T2_TABLO)
    csv_yaz(t1, "t1_bolge_saat.csv")
    csv_yaz(t2, "t2_sensor_saglik.csv")
    csv_yaz(olcum.filter("anomali").join(F.broadcast(sensorler.select("sensor_id", "model")), "sensor_id")
                 .groupBy("model", "tr_saat").count().orderBy("model", "tr_saat"), "t2_model_saat_anomali.csv")
    print("Delta:", T1_TABLO, T2_TABLO, "· CSV:", SONUC)
    spark.sql(f"DESCRIBE HISTORY delta.`{OLCUM}`").select("version", "timestamp", "operation").show(truncate=False)

# ── 6. Spark UI kanıtı: aşamalar ve görev süresi dağılımı (REST API) ──────
try:
    app = spark.sparkContext.applicationId
    taban = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{app}"   # 4040 doluysa 4041…
    asamalar = json.load(urllib.request.urlopen(f"{taban}/stages"))
    ozet = []
    for st in sorted(asamalar, key=lambda s: s["stageId"]):
        if st.get("status") != "COMPLETE":
            continue
        q = json.load(urllib.request.urlopen(
            f"{taban}/stages/{st['stageId']}/{st['attemptId']}/taskSummary?quantiles=0.0,0.25,0.5,0.75,1.0"))
        ozet.append({"stage": st["stageId"], "ad": st["name"][:60], "gorev": st["numTasks"],
                     "sure_ms_dagilim_min_p25_p50_p75_max": q.get("executorRunTime"),
                     "shuffle_okuma_bayt": st.get("shuffleReadBytes"), "shuffle_yazma_bayt": st.get("shuffleWriteBytes")})
    with open(f"/kanit/spark-ui-asamalar-{a.join}{'-sorgu' if a.sadece_sorgu else ''}.json", "w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)
    print(f"Spark UI aşamaları → kanit/spark-ui-asamalar-*.json ({len(ozet)} aşama)")
except Exception as e:                                  # UI kapalıysa iş yine de başarılı sayılır
    print("Spark UI REST okunamadı:", e)

if a.bekle:
    print(f"Spark UI açık: http://localhost:4040 — {a.bekle} s bekleniyor (ekran görüntüsü alın)")
    time.sleep(a.bekle)
spark.stop()
