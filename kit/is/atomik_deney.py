# -*- coding: utf-8 -*-
"""Adım 10 (Z7) — atomik yazma deneyi: Delta ↔ çıplak Parquet.

    docker compose exec spark spark-submit is/atomik_deney.py --hedef delta   --mod yaz      # sağlam ilk sürüm
    docker compose exec spark spark-submit is/atomik_deney.py --hedef delta   --mod yaz      # → yazma sırasında Ctrl+C (SIGINT)
    docker compose exec spark spark-submit is/atomik_deney.py --hedef delta   --mod kontrol
    (aynısı --hedef parquet ile)

Yazılan veri: ham JSON'un tamamı (3.000.000 satır, 410 MB) şemayla okunup tarih'e göre bölümlenmiş olarak.
Ham JSON'dan okumak yazmayı ~15-20 s'ye uzatır → kesmeye zaman kalır. Ana tablolara (iot_olcum) dokunulmaz:
  delta   → s3a://tablolar/iot_atomik_delta
  parquet → s3a://islenmis/iot_atomik_parquet
Her iki hedefte de mod "overwrite": günlük işin aynı gün yeniden çalıştırılması gibi.
kontrol: okunabiliyor mu, kaç satır, klasördeki dosya sayısı, (Delta) geçmiş ve günlükte kayıtlı dosya sayısı.
Çıktı (kontrol): kanit/atomik-<hedef>-<etiket>.json
"""
import argparse, json, time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--hedef", choices=["delta", "parquet"], required=True)
ap.add_argument("--mod", choices=["yaz", "kontrol"], required=True)
ap.add_argument("--etiket", default="")
a = ap.parse_args()

YOL = {"delta": "s3a://tablolar/iot_atomik_delta", "parquet": "s3a://islenmis/iot_atomik_parquet"}[a.hedef]
spark = SparkSession.builder.appName(f"atomik-{a.hedef}-{a.mod}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")
jvm = spark.sparkContext._jvm
yol_j = jvm.org.apache.hadoop.fs.Path(YOL)
fs = yol_j.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def dosyalar():
    """Klasördeki bütün dosyalar (özyinelemeli): veri parquet'leri, _temporary, _SUCCESS, _delta_log."""
    if not fs.exists(yol_j):
        return []
    it, out = fs.listFiles(yol_j, True), []
    while it.hasNext():
        out.append(str(it.next().getPath()).replace(YOL + "/", ""))
    return out


if a.mod == "yaz":
    SEMA = T.StructType([T.StructField(c, t) for c, t in [
        ("olay_zamani", T.StringType()), ("sensor_id", T.StringType()), ("bolge", T.StringType()),
        ("sicaklik", T.DoubleType()), ("nem", T.DoubleType()), ("titresim", T.DoubleType())]])
    df = (spark.read.schema(SEMA).json("s3a://ham/iot/")
          .withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani")))
          .withColumn("yazim", F.lit(time.strftime("%H:%M:%S"))))
    print(f"YAZMA BASLADI {time.strftime('%H:%M:%S')} → {YOL}", flush=True)
    t = time.time()
    (df.repartition(14, "tarih").write.format(a.hedef).mode("overwrite").partitionBy("tarih").save(YOL))
    print(f"YAZMA BITTI {time.strftime('%H:%M:%S')} ({time.time() - t:.1f} s)", flush=True)
else:
    s = {"hedef": a.hedef, "yol": YOL, "zaman": time.strftime("%Y-%m-%dT%H:%M:%S")}
    d = dosyalar()
    s["klasordeki_dosya"] = len(d)
    s["klasordeki_parquet"] = sum(1 for x in d if x.endswith(".parquet") and "_delta_log" not in x)
    s["_temporary_dosya"] = sum(1 for x in d if "_temporary" in x)
    s["_SUCCESS_var"] = any(x.endswith("_SUCCESS") for x in d)
    try:
        oku = spark.read.format(a.hedef).load(YOL)
        s["okuma"] = "başarılı"
        s["satir"] = oku.count()
        s["yazim_damgalari"] = {r["yazim"]: r["count"] for r in oku.groupBy("yazim").count().collect()}
    except Exception as e:                                     # okunamıyorsa hatanın ilk satırı kanıttır
        s["okuma"] = "HATA: " + str(e).strip().splitlines()[0][:300]
    if a.hedef == "delta" and s["okuma"] == "başarılı":
        g = spark.sql(f"DESCRIBE HISTORY delta.`{YOL}`").orderBy("version").collect()
        s["gecmis"] = [{"version": r["version"], "timestamp": str(r["timestamp"]), "operation": r["operation"],
                        "numOutputRows": r["operationMetrics"].get("numOutputRows"),
                        "numFiles": r["operationMetrics"].get("numFiles")} for r in g]
        s["gunlukte_kayitli_dosya"] = len(oku.inputFiles())
        s["gunlukte_olmayan_parquet"] = s["klasordeki_parquet"] - s["gunlukte_kayitli_dosya"]
    print(json.dumps(s, ensure_ascii=False, indent=1))
    with open(f"/kanit/atomik-{a.hedef}-{a.etiket or 'kontrol'}.json", "w", encoding="utf-8") as f:
        json.dump(s, f, ensure_ascii=False, indent=2)
spark.stop()
