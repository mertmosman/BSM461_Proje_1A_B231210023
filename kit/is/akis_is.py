# -*- coding: utf-8 -*-
"""Adım 11 (Z8) — akış hattı: Kafka → Spark Structured Streaming → Delta.

    docker compose exec spark spark-submit is/akis_is.py --konu <konu> --etiket <ad> [--sure 360]

Aynı Kafka konusunu okuyan dört sorgu (her birinin kendi checkpoint'i var):
  uyari     (A1) titresim > 1,0 olan ölçüm → anomali uyarısı. Filtre + yalnızca anomalilerde tekrar ayıklama.
            Tetikleyici 1 s. Çıktı: Kafka konusu --uyari-konu (anahtar sensor_id). İlk denemede Delta'ya yazıyorduk:
            commit başına ~2 s → p99 15,6 s; uyarı yolu hızlı kanala alındı (rapor 8).
  susan     (A2) sensörün son ölçümünden bu yana olay saatiyle ESIK saniyeden uzun süre geçtiyse "sustu".
            Tetikleyici 2 s. Çıktı: tablolar/akis/<etiket>/susan
  sayim_30  1 dakikalık sabit pencerede sensör başına ölçüm sayısı, watermark 30 dk (kart: geç veri en fazla 30 dk)
  sayim_2   aynısı, watermark 2 dk (karşılaştırma). Tetikleyici 10 s, update kipi, Delta MERGE (pencere, sensör).
Tekrar ayıklama: 6 ham alanın xxhash64'ü üzerinden dropDuplicatesWithinWatermark (toplu hatla aynı tanım).
İlerleme (numRowsDroppedByWatermark vb.) her 10 s'de kanit/akis-ilerleme-<etiket>.json'a yazılır.
--sure: o kadar saniye sonra, bütün sorguların toplam girdisi 3 kontrol (15 s) boyunca değişmeyince düzgünce durur (0 = sonsuz).
Bir sorgu hata ile biterse (ör. Kafka 60 s'den uzun yanıt vermez) süreç 3 çıkış koduyla çıkar; gözetmen
(analiz/gozetmen.sh) aynı checkpoint ile yeniden başlatır (Adım 14).
"""
import argparse, json, sys, threading, time
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--etiket", required=True)
ap.add_argument("--sure", type=int, default=0)
ap.add_argument("--uyari-konu", default="uyarilar")
ap.add_argument("--uyari-durumsuz", action="store_true",
                help="A1'de tekrar ayıklamayı akışta yapma (durum deposu yok); tekrarları idempotent tüketici ayıklar")
ap.add_argument("--sorgular", default="uyari,susan,sayim_30,sayim_2", help="çalışacak sorgular (virgülle)")
ap.add_argument("--esik", type=int, default=15, help="A2: kaç saniyelik sessizlik 'sustu' sayılır")
a = ap.parse_args()

spark = (SparkSession.builder.appName(f"akis-{a.etiket}")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .config("spark.sql.streaming.numRecentProgressUpdates", "100000")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
KOK = f"s3a://tablolar/akis/{a.etiket}"
CP = f"s3a://islenmis/_checkpoint/akis/{a.etiket}"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALAN = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]

ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", "earliest")          # yeni konu: baştan; yeniden başlatmada checkpoint kazanır
       .option("failOnDataLoss", "true")
       .load())
olay = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                   F.col("timestamp").alias("kafka_zamani"), "partition", "offset")
           .select("o.*", "kafka_zamani", "partition", "offset")
           .withColumn("h", F.xxhash64(*ALAN))                         # ham 6 alanın özeti = olay kimliği
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))


def txn(df, yol, batch_id, ad):
    """Delta'ya idempotent ekleme: aynı (txnAppId, txnVersion) ikinci kez gelirse Delta yazmaz."""
    (df.write.format("delta").mode("append")
       .option("txnAppId", f"{a.etiket}-{ad}").option("txnVersion", batch_id).save(yol))


# ── A1: anomali uyarısı → Kafka "uyarilar" (hızlı kanal; servis deposu bu konudan beslenir) ─────────
SEC = a.sorgular.split(",")
anomali = olay.filter(F.col("titresim") > 1.0)
if not a.uyari_durumsuz:
    anomali = anomali.withWatermark("olay_zamani", "30 minutes").dropDuplicatesWithinWatermark(["h"])
q_uyari = None if "uyari" not in SEC else (anomali
               .select(F.col("sensor_id").cast("string").alias("key"),
                       F.to_json(F.struct(F.col("h").cast("string").alias("uyari_id"), "sensor_id", "bolge",
                                          F.date_format("olay_zamani", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("olay_zamani"),
                                          "titresim", "sicaklik",
                                          F.date_format("kafka_zamani", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("kaynak_kafka_zamani"))
                               ).alias("value"))
               .writeStream.queryName("uyari").format("kafka")
               .option("kafka.bootstrap.servers", "kafka:29092").option("topic", a.uyari_konu)
               .option("checkpointLocation", f"{CP}/uyari").trigger(processingTime="1 second").start())

# ── A2: susan sensör ──────────────────────────────────────────────────────
son_gorulme, susan, susan_kayit = {}, {}, []


def susan_yaz(df, batch_id):
    # yalnızca ZAMANINDA gelen olaylar (Kafka'ya varışı − olay_zamani ≤ 1 s): geç gelen eski bir ölçüm sensörün
    # şu an yaşadığını göstermez. (İlk sürümde bu süzgeç yoktu; ilk görülen ölçümü geç olan sensör "sustu" sanıldı.)
    for r in (df.filter(F.col("sensor_id").isNotNull()
                        & (F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double") <= 1))
                .groupBy("sensor_id").agg(F.max("olay_zamani").alias("son")).collect()):
        s, t = r["sensor_id"], r["son"].timestamp()
        if t > son_gorulme.get(s, 0):
            son_gorulme[s] = t
    if not son_gorulme:
        return
    saat = max(son_gorulme.values())                                  # olay zamanı saati
    simdi, yeni = time.time(), []
    for s, t in son_gorulme.items():
        if saat - t > a.esik and s not in susan:
            susan[s] = t
            yeni.append((s, "sustu", t, simdi))
        elif saat - t <= a.esik and s in susan:
            bas = susan.pop(s)
            yeni.append((s, f"geri dondu ({t - bas:.0f} s sessiz)", t, simdi))
    if yeni:
        susan_kayit.extend(yeni)
        rows = [(s, d, float(t), float(n), batch_id) for s, d, t, n in yeni]
        txn(spark.createDataFrame(rows, "sensor_id STRING, durum STRING, son_olcum DOUBLE, tespit DOUBLE, batch LONG")
                 .withColumn("son_olcum", F.col("son_olcum").cast("timestamp"))
                 .withColumn("tespit", F.col("tespit").cast("timestamp")),
            f"{KOK}/susan", batch_id, "susan")


q_susan = None if "susan" not in SEC else (olay.select("sensor_id", "olay_zamani", "kafka_zamani").writeStream.queryName("susan").foreachBatch(susan_yaz)
               .option("checkpointLocation", f"{CP}/susan").trigger(processingTime="2 seconds").start())


# ── Sayım: 1 dk pencere × sensör, iki watermark ───────────────────────────
def sayim_sorgu(dk):
    yol = f"{KOK}/sayim_{dk}dk"

    def yaz(df, batch_id):
        df = df.select(F.col("window.start").alias("pencere"), "sensor_id", "olay_sayisi")
        if not DeltaTable.isDeltaTable(spark, yol):
            df.limit(0).write.format("delta").save(yol)
        (DeltaTable.forPath(spark, yol).alias("t")
            .merge(df.alias("s"), "t.pencere = s.pencere AND t.sensor_id <=> s.sensor_id")
            .whenMatchedUpdate(set={"olay_sayisi": "s.olay_sayisi"})       # update kipi: grubun GÜNCEL toplamı
            .whenNotMatchedInsertAll().execute())                          # → aynı yığın iki kez gelse de sonuç aynı

    return (olay.withWatermark("olay_zamani", f"{dk} minutes")
                .dropDuplicatesWithinWatermark(["h"])
                .groupBy(F.window("olay_zamani", "1 minute"), "sensor_id")
                .agg(F.count("*").alias("olay_sayisi"))
                .writeStream.queryName(f"sayim_{dk}").outputMode("update").foreachBatch(yaz)
                .option("checkpointLocation", f"{CP}/sayim_{dk}").trigger(processingTime="10 seconds").start())


q_s30 = sayim_sorgu(30) if "sayim_30" in SEC else None
q_s2 = sayim_sorgu(2) if "sayim_2" in SEC else None
SORGULAR = [q for q in (q_uyari, q_susan, q_s30, q_s2) if q is not None]


def dok():
    out = {"etiket": a.etiket, "konu": a.konu, "esik_s": a.esik, "yazildi": time.strftime("%Y-%m-%dT%H:%M:%S"),
           "sorgular": {}}
    for q in SORGULAR:
        ps = q.recentProgress
        dusen = sum(op.get("numRowsDroppedByWatermark", 0) for p in ps for op in p.get("stateOperators", []))
        out["sorgular"][q.name] = {
            "yigin": len(ps), "girdi_satir": sum(p.get("numInputRows", 0) for p in ps),
            "watermark_ile_dusen": dusen,
            "son_watermark": ps[-1]["eventTime"].get("watermark") if ps and "eventTime" in ps[-1] else None,
            "yigin_suresi_ms_ort": round(sum(p["durationMs"].get("triggerExecution", 0) for p in ps) / max(1, len(ps))),
            "en_yuksek_islenen_satir_s": max([p.get("processedRowsPerSecond", 0) for p in ps] or [0]),
            "durum_satiri_son": [op.get("numRowsTotal") for op in ps[-1].get("stateOperators", [])] if ps else None,
        }
    out["A2_olaylar"] = [{"sensor_id": s, "durum": d, "son_olcum": t, "tespit": n} for s, d, t, n in susan_kayit]
    with open(f"/kanit/akis-ilerleme-{a.etiket}.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    return out


def izle():
    while any(q.isActive for q in SORGULAR):
        time.sleep(10)
        try:
            o = dok()
            print(time.strftime("%H:%M:%S"), {k: (v["girdi_satir"], v["watermark_ile_dusen"]) for k, v in o["sorgular"].items()},
                  "A2 olay:", len(o["A2_olaylar"]), flush=True)
        except Exception as e:  # noqa: BLE001
            print("izleme:", e, flush=True)


def olu_sorgu_var_mi():
    """Adım 14: bir sorgu hata ile bittiyse süreç de hata koduyla çıkar (önceden süreç ayakta kalıyordu,
    sorgular ölüyken 'AKIS BITTI' yazıp düzgün bitmiş görünüyordu). Gözetmen (analiz/gozetmen.sh) yeniden başlatır;
    checkpoint + idempotent yazma sayesinde yeniden başlatma güvenli (kanit/kirilma-deneyi-kontrol-2.json)."""
    olu = [q for q in SORGULAR if not q.isActive and q.exception() is not None]
    if not olu:
        return
    for q in olu:
        print(f"SORGU DUSTU {time.strftime('%H:%M:%S')} {q.name}: {str(q.exception()).splitlines()[0][:200]}", flush=True)
    try:
        dok()
    except Exception:  # noqa: BLE001
        pass
    for q in SORGULAR:
        if q.isActive:
            q.stop()
    print(f"AKIS HATA ILE CIKIYOR {time.strftime('%H:%M:%S')} (cikis kodu 3)", flush=True)
    spark.stop()
    sys.exit(3)


threading.Thread(target=izle, daemon=True).start()
print(f"AKIS BASLADI {time.strftime('%H:%M:%S')} konu={a.konu} etiket={a.etiket}", flush=True)
if a.sure:
    bitis = time.time() + a.sure
    while time.time() < bitis:                  # önceden: time.sleep(a.sure) — ölü sorgu görülmüyordu
        time.sleep(2)
        olu_sorgu_var_mi()
    onceki, sabit = None, 0                     # bütün sorguların toplam girdisi 3 kontrol (15 s) boyunca değişmeyince dur
    for _ in range(60):
        time.sleep(5)
        olu_sorgu_var_mi()                      # ölü sorgunun toplamı da değişmez: "durdu" sanılmasın
        t = tuple(sum(p.get("numInputRows", 0) for p in q.recentProgress) for q in SORGULAR)
        sabit = sabit + 1 if t == onceki else 0
        onceki = t
        if sabit >= 3:
            break
    dok()
    for q in SORGULAR:
        q.stop()
    print(f"AKIS BITTI {time.strftime('%H:%M:%S')}", flush=True)
else:
    try:
        spark.streams.awaitAnyTermination()
    except Exception:  # noqa: BLE001 — StreamingQueryException: sorgu hata ile bitti
        pass
    olu_sorgu_var_mi()
