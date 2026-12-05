# -*- coding: utf-8 -*-
"""Adım 6 — Z2 (dosya biçimi), Z4 (nesne deposu), Z10 (kirli veri sayımı) ölçümleri.

    docker compose exec spark spark-submit is/bicim_olcum.py --tekrar 3

Ölçülenler (hepsi kanit/olcumler.csv'ye ve kanit/bicim-olcum.json'a yazılır):
  1. Ham JSON: toplam boyut, dosya sayısı, ortalama dosya boyutu
  2. Kirli veri: eksik alan, boş (null) değer, bayt bayt aynı tekrar satır — ham metin üzerinden
  3. Parquet'e yazma: snappy / zstd / gzip için boyut, dosya sayısı, yazma süresi
  4. Aynı sorgunun JSON'da ve her Parquet kodeğinde süresi (1 ısınma + --tekrar ölçüm, ortalama)
     Sorgu: titreşimi 1.0'ın üstünde olan ölçümleri sensöre göre say (2 sütun okur, 1 filtre)
"""
import argparse, json, statistics, sys, time
from functools import reduce
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot")
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()

spark = SparkSession.builder.appName("bicim-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()

HAM = f"s3a://ham/{a.sablon}/"
CIKTI = f"s3a://islenmis/{a.sablon}_bicim"
ALANLAR = ["sensor_id", "bolge", "sicaklik", "nem", "titresim"]   # olay_zamani üretici tarafından hiç bozulmaz
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("sicaklik", T.DoubleType()),
    T.StructField("nem", T.DoubleType()),
    T.StructField("titresim", T.DoubleType()),
])
sonuc = {"sablon": a.sablon, "tekrar": a.tekrar}


def ozet(yol, uzanti):
    """S3'teki bir yolun toplam boyutu ve (uzantıya göre) veri dosyası sayısı."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    boyut, n = 0, 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().getName()
        if ad.endswith(uzanti):
            boyut += f.getLen()
            n += 1
    return boyut, n


def sure(fn):
    t0 = time.time()
    fn()
    return time.time() - t0


def sorgu(df):
    return df.filter(F.col("titresim") > 1.0).groupBy("sensor_id").count().collect()


def olc(etiket, oku):
    sure(lambda: sorgu(oku()))                       # ısınma: JVM, önbellek, S3 bağlantısı — sayılmaz
    s = [sure(lambda: sorgu(oku())) for _ in range(a.tekrar)]
    print(f"  sorgu [{etiket}]: {', '.join(f'{x:.2f}' for x in s)} s → ort {statistics.mean(s):.2f} s")
    return s


# ── 1. Ham JSON ────────────────────────────────────────────────────────────
json_bayt, json_dosya = ozet(HAM, ".jsonl")
sonuc["json"] = {"bayt": json_bayt, "dosya": json_dosya, "ort_dosya_bayt": json_bayt // max(json_dosya, 1)}
print(f"ham JSON: {json_bayt/1e6:.1f} MB, {json_dosya} dosya")

# ── 2. Kirli veri sayımı (ham metin üzerinden: eksik alan ile null ayrımı ancak metinde görülür) ──
# Önbellek yok: ilk denemede .cache() + distinct() 1 GB'lık sürücüde OutOfMemoryError verdi (kanit/bicim-olcum.log)
metin = spark.read.text(HAM)
satir = metin.count()
ifadeler = []
for al in ALANLAR:
    ifadeler.append(F.sum((~F.col("value").contains(f'"{al}":')).cast("int")).alias(f"eksik_{al}"))
    ifadeler.append(F.sum(F.col("value").contains(f'"{al}": null').cast("int")).alias(f"bos_{al}"))
kirli = metin.agg(*ifadeler).first().asDict()
kirli_satir = metin.filter(reduce(lambda x, y: x | y, [
    (~F.col("value").contains(f'"{al}":')) | F.col("value").contains(f'"{al}": null') for al in ALANLAR])
).count()
# Tekrar: satırın tamamı yerine 64 bit hash'i karşılaştırılır (shuffle'a ~140 B yerine 8 B girer);
# 3 milyon satırda çakışma olasılığı ~2,4e-7, ihmal edilebilir
farkli = metin.select(F.xxhash64("value").alias("h")).distinct().count()
sonuc["kirli"] = {
    "satir": satir, "farkli_satir": farkli, "tekrar_fazlasi": satir - farkli,
    "kirli_satir": kirli_satir,
    "eksik": {al: kirli[f"eksik_{al}"] for al in ALANLAR},
    "bos": {al: kirli[f"bos_{al}"] for al in ALANLAR},
}
print("kirli:", json.dumps(sonuc["kirli"], ensure_ascii=False))

# ── 3. Parquet'e yazma — üç kodek ──────────────────────────────────────────
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))
sonuc["parquet"] = {}
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"{CIKTI}/{kodek}"
    t = sure(lambda: ham.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(yol))
    b, n = ozet(yol, ".parquet")
    sonuc["parquet"][kodek] = {"bayt": b, "dosya": n, "yazma_s": round(t, 2),
                               "json_bolu_parquet": round(json_bayt / b, 2)}
    print(f"parquet {kodek}: {b/1e6:.1f} MB, {n} dosya, yazma {t:.1f} s, JSON/Parquet = {json_bayt/b:.2f}")

# ── 4. Aynı sorgu: JSON ve Parquet ─────────────────────────────────────────
print(f"sorgu süreleri (1 ısınma + {a.tekrar} ölçüm):")
sonuc["sorgu"] = {"json": olc("json", lambda: spark.read.schema(SEMA).json(HAM))}
for kodek in ["snappy", "zstd", "gzip"]:
    sonuc["sorgu"][kodek] = olc(kodek, lambda k=kodek: spark.read.parquet(f"{CIKTI}/{k}"))

with open("/kanit/bicim-olcum.json", "w", encoding="utf-8") as f:
    json.dump(sonuc, f, ensure_ascii=False, indent=2)

# ── olcumler.csv ───────────────────────────────────────────────────────────
y = f"bicim_olcum.py; {satir} satır, {json_dosya} JSON dosyası; Spark local[*], Docker 8 GB, 12 çekirdek"
kaydet(adim=6, bilesen="Z2", olcum="json_boyut", deger=round(json_bayt / 1e6, 2), birim="MB", yontem=y)
kaydet(adim=6, bilesen="Z4", olcum="json_dosya_sayisi", deger=json_dosya, birim="dosya", yontem=y)
for kodek, v in sonuc["parquet"].items():
    kaydet(adim=6, bilesen="Z2", olcum=f"parquet_{kodek}_boyut", deger=round(v["bayt"] / 1e6, 2), birim="MB", yontem=y)
    kaydet(adim=6, bilesen="Z2", olcum=f"json_bolu_parquet_{kodek}", deger=v["json_bolu_parquet"], birim="oran", yontem=y)
    kaydet(adim=6, bilesen="Z2", olcum=f"parquet_{kodek}_yazma_suresi", deger=v["yazma_s"], birim="s", yontem=y)
    kaydet(adim=6, bilesen="Z4", olcum=f"parquet_{kodek}_dosya_sayisi", deger=v["dosya"], birim="dosya", yontem=y)
for bicim, s in sonuc["sorgu"].items():
    kaydet(adim=6, bilesen="Z2", olcum=f"sorgu_suresi_{bicim}", deger=round(statistics.mean(s), 3), birim="s",
           tekrar=len(s), yontem=y + "; sorgu: titresim>1.0 → groupBy(sensor_id).count()",
           not_="degerler=" + ";".join(f"{x:.3f}" for x in s))
k = sonuc["kirli"]
kaydet(adim=6, bilesen="Z10", olcum="toplu_satir", deger=satir, birim="satır", yontem=y)
kaydet(adim=6, bilesen="Z10", olcum="toplu_tekrar_fazlasi", deger=k["tekrar_fazlasi"], birim="satır", yontem=y)
kaydet(adim=6, bilesen="Z10", olcum="toplu_kirli_satir", deger=k["kirli_satir"], birim="satır", yontem=y,
       not_=f"eksik={sum(k['eksik'].values())}; bos={sum(k['bos'].values())}")
print("kanit/olcumler.csv ve kanit/bicim-olcum.json yazıldı.")
spark.stop()
