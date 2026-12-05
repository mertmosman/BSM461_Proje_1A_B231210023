# -*- coding: utf-8 -*-
"""Adım 7 — Z3: bölüm anahtarı seçimi, sıcak nokta ölçümü, tekrarın sonuca etkisi.

    docker compose exec spark spark-submit is/bolumleme_olcum.py

Spark'ın kendi hash bölümlemesi kullanılır: df.repartition(8, anahtar) satırları Murmur3(anahtar) % 8 ile
dağıtır — groupBy/join shuffle'ında olan da budur. Sonra her bölümdeki satır sayılır (spark_partition_id).

Ölçülenler:
  1. Her aday anahtar için: farklı değer sayısı, en büyük anahtarın payı, 8 bölümde en dolu ÷ ortalama, boş bölüm
  2. Sıcak nokta çözümü: bolge için bileşik anahtar (bolge, saat) ve tuzlama (bolge, tuz 0..k-1) — önce/sonra
  3. Tekrar eden olaylar: sensör başına sayım tekrarlı ve tekilleştirilmiş veriyle — kaç sensörün sonucu değişiyor
Çıktı: kanit/bolumleme-olcum.json, kanit/olcumler.csv
"""
import json, sys
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

BOLUM = 8
HAM = "s3a://ham/iot/"
SEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("olay_zamani", T.StringType()), ("sensor_id", T.StringType()), ("bolge", T.StringType()),
    ("sicaklik", T.DoubleType()), ("nem", T.DoubleType()), ("titresim", T.DoubleType())]])

spark = SparkSession.builder.appName("bolumleme-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("ts", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("ts"))
       .withColumn("saat", F.hour("ts")))
toplam = ham.count()
sonuc = {"satir": toplam, "bolum_sayisi": BOLUM, "adaylar": {}}


def bolum_dagilimi(df, *anahtar):
    """repartition(8, anahtar) sonrası her bölümdeki satır sayısı."""
    r = (df.repartition(BOLUM, *anahtar)
           .groupBy(F.spark_partition_id().alias("b")).count().collect())
    d = {x["b"]: x["count"] for x in r}
    return [d.get(i, 0) for i in range(BOLUM)]


def olc(ad, *anahtar, df=ham):
    dolu = bolum_dagilimi(df, *anahtar)
    ort = toplam / BOLUM
    anahtar_say = df.groupBy(*anahtar).count()
    farkli = anahtar_say.count()
    en_buyuk = anahtar_say.orderBy(F.desc("count")).first()
    v = {
        "farkli_deger": farkli,
        "en_buyuk_anahtar": {k: str(en_buyuk[k]) for k in en_buyuk.asDict() if k != "count"},
        "en_buyuk_pay_yuzde": round(100 * en_buyuk["count"] / toplam, 3),
        "bolumler": dolu,
        "en_dolu_bolu_ort": round(max(dolu) / ort, 3),
        "en_bos_bolu_ort": round(min(dolu) / ort, 3),
        "bos_bolum": sum(1 for x in dolu if x == 0),
    }
    sonuc["adaylar"][ad] = v
    print(f"{ad:28s} farklı={farkli:>6}  en büyük pay=%{v['en_buyuk_pay_yuzde']:<7} "
          f"en dolu÷ort={v['en_dolu_bolu_ort']:<6} boş bölüm={v['bos_bolum']}  {dolu}")
    return v


print(f"toplam satır: {toplam:,}  · {BOLUM} bölüm · ideal bölüm: {toplam / BOLUM:,.0f} satır")
if "--sadece-tuz" in sys.argv:          # ilk çalıştırmadan sonra: tuz sayısının etkisi (4 tuz yetmedi)
    y = f"bolumleme_olcum.py --sadece-tuz; {toplam} satır; repartition({BOLUM}, bolge, tuz)"
    for k in [8, 16, 32]:
        v = olc(f"bolge+tuz{k} (tuzlama)", "bolge", "tuz",
                df=ham.withColumn("tuz", (F.rand(seed=23) * k).cast("int")))
        kaydet(adim=7, bilesen="Z3", olcum=f"en_dolu_bolu_ort[bolge+tuz{k}]", deger=v["en_dolu_bolu_ort"],
               birim="oran", yontem=y, not_=f"bos_bolum={v['bos_bolum']}")
    with open("/kanit/bolumleme-tuz.json", "w", encoding="utf-8") as f:
        json.dump(sonuc, f, ensure_ascii=False, indent=2)
    spark.stop()
    sys.exit(0)
print("── 1. Aday anahtarlar")
olc("sensor_id", "sensor_id")
olc("bolge", "bolge")
olc("tarih", "tarih")
olc("sensor_id+tarih", "sensor_id", "tarih")
olc("bolge+tarih", "bolge", "tarih")

print("── 2. Sıcak nokta çözümü (bolge) — önce/sonra")
olc("bolge+saat (bileşik)", "bolge", "saat")
TUZ = 4
tuzlu = ham.withColumn("tuz", (F.rand(seed=23) * TUZ).cast("int"))
olc(f"bolge+tuz{TUZ} (tuzlama)", "bolge", "tuz", df=tuzlu)

print("── 3. Tekrar eden olaylar sonucu değiştiriyor mu?")
tekil = ham.dropDuplicates(["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"])
tekil_n = tekil.count()
karsi = (ham.groupBy("sensor_id").count().withColumnRenamed("count", "tekrarli")
         .join(tekil.groupBy("sensor_id").count().withColumnRenamed("count", "tekil"), "sensor_id")
         .withColumn("fark", F.col("tekrarli") - F.col("tekil")))
etkilenen = karsi.filter("fark > 0")
ozet = etkilenen.agg(F.count("*").alias("sensor"), F.max("fark").alias("en_fazla"),
                     F.sum("fark").alias("toplam")).first()
# anomali sayımı da etkileniyor mu? (titreşim > 1.0 olan ölçümler)
anomali_tekrarli = ham.filter("titresim > 1.0").count()
anomali_tekil = tekil.filter("titresim > 1.0").count()
sonuc["tekrar"] = {"satir_tekrarli": toplam, "satir_tekil": tekil_n, "fazladan": toplam - tekil_n,
                   "sayimi_degisen_sensor": ozet["sensor"], "sensor_basina_en_fazla_fark": ozet["en_fazla"],
                   "anomali_tekrarli": anomali_tekrarli, "anomali_tekil": anomali_tekil}
print(json.dumps(sonuc["tekrar"], ensure_ascii=False))

with open("/kanit/bolumleme-olcum.json", "w", encoding="utf-8") as f:
    json.dump(sonuc, f, ensure_ascii=False, indent=2)

y = f"bolumleme_olcum.py; {toplam} satır; repartition({BOLUM}, anahtar) + spark_partition_id"
for ad, v in sonuc["adaylar"].items():
    kaydet(adim=7, bilesen="Z3", olcum=f"en_dolu_bolu_ort[{ad}]", deger=v["en_dolu_bolu_ort"], birim="oran",
           yontem=y, not_=f"bos_bolum={v['bos_bolum']}; en_buyuk_pay=%{v['en_buyuk_pay_yuzde']}")
t = sonuc["tekrar"]
kaydet(adim=7, bilesen="Z3", olcum="tekrar_fazladan_satir", deger=t["fazladan"], birim="satır", yontem=y)
kaydet(adim=7, bilesen="Z3", olcum="tekrar_sayimi_degisen_sensor", deger=t["sayimi_degisen_sensor"], birim="sensör",
       yontem=y, not_=f"sensör başına en fazla fark={t['sensor_basina_en_fazla_fark']}")
kaydet(adim=7, bilesen="Z3", olcum="tekrar_anomali_sayimi_farki", deger=anomali_tekrarli - anomali_tekil,
       birim="ölçüm", yontem=y + "; titresim>1.0", not_=f"tekrarli={anomali_tekrarli}; tekil={anomali_tekil}")
print("kanit/bolumleme-olcum.json ve olcumler.csv yazıldı.")
spark.stop()
