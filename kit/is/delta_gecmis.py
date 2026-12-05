# -*- coding: utf-8 -*-
"""Adım 10 (Z7) — Delta sürümleri ve zaman yolculuğu.

    docker compose exec spark spark-submit is/delta_gecmis.py

iot_olcum tablosunun sürümleri toplu işin gerçek çalıştırmalarından geliyor:
  v0  ilk çalıştırma — tekilleştirme anahtarı (sensor_id, olay_zamani)  → hatalı
  v1  düzeltme       — tam satır tekilleştirme
  v2  aynı işin yeniden çalıştırılması (Spark UI ekran görüntüsü için, --bekle 300)
Bu betik: DESCRIBE HISTORY, her sürümün satır sayısı (versionAsOf), v0 ile v1 arasındaki satır farkı
(v0'ın yanlışlıkla sildiği ölçümler), v1 ile v2'nin aynı olup olmadığı (yeniden çalıştırma idempotent mi).
Çıktı: kanit/delta-gecmis.json

Sıfırdan kurulumda tabloda bu üç tarihî sürüm olmaz (v0'ı üreten hatalı anahtar artık kodda yok; toplu iş
bir kez çalışınca yalnızca v0 vardır). Betik o zaman yalnızca olan sürümleri karşılaştırır: geçmiş + satır
sayıları her zaman, v0↔v1 farkı ≥ 2 sürümde, v1↔v2 farkı ≥ 3 sürümde. Kanıttaki tarihî çıktının üzerine
yazmamak için 3'ten az sürüm varsa çıktı kanit/delta-gecmis-yeniden.json olur.
"""
import json
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("delta-gecmis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
YOL = "s3a://tablolar/iot_olcum"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]

gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{YOL}`")
gecmis.select("version", "timestamp", "operation", "operationParameters", "operationMetrics").show(truncate=60)
s = {"gecmis": [{"version": r["version"], "timestamp": str(r["timestamp"]), "operation": r["operation"],
                 "mode": r["operationParameters"].get("mode"),
                 "numOutputRows": r["operationMetrics"].get("numOutputRows"),
                 "numFiles": r["operationMetrics"].get("numFiles"),
                 "numOutputBytes": r["operationMetrics"].get("numOutputBytes")}
                for r in gecmis.orderBy("version").collect()]}

surum = {v["version"]: spark.read.format("delta").option("versionAsOf", v["version"]).load(YOL)
         for v in s["gecmis"]}
s["satir"] = {v: df.count() for v, df in surum.items()}
print("sürüm → satır:", s["satir"])

if len(surum) >= 2:
    # v0'ın kaybettiği satırlar: v1'de olup v0'da olmayanlar (6 ham alan üzerinden)
    fark = surum[1].select(ALANLAR).exceptAll(surum[0].select(ALANLAR))
    ters = surum[0].select(ALANLAR).exceptAll(surum[1].select(ALANLAR)).count()
    kayip = fark.orderBy("sensor_id", "olay_zamani").collect()
    # her kayıp satırın v1'de aynı (sensor_id, olay_zamani) ile bir "ikizi" var mı?
    ikiz = (surum[1].groupBy("sensor_id", "olay_zamani").count().filter("count > 1")
            .join(fark.select("sensor_id", "olay_zamani").distinct(), ["sensor_id", "olay_zamani"]))
    s["v1_eksi_v0"] = len(kayip)
    s["v0_eksi_v1"] = ters
    s["kayip_satirlarin_ayni_ms_ikizi_olan"] = ikiz.count()
    s["kayip_ornek"] = [r.asDict() for r in kayip[:5]]
    print(f"v1'de olup v0'da olmayan: {len(kayip)} | ters yön: {ters} | aynı ms'de ikizi olan: {s['kayip_satirlarin_ayni_ms_ikizi_olan']}")
    for r in kayip[:5]:
        print("  ", r.asDict())

if len(surum) >= 3:
    # v1 ↔ v2: aynı işin yeniden çalıştırılması aynı tabloyu üretti mi?
    s["v2_eksi_v1"] = surum[2].select(ALANLAR).exceptAll(surum[1].select(ALANLAR)).count()
    s["v1_eksi_v2"] = surum[1].select(ALANLAR).exceptAll(surum[2].select(ALANLAR)).count()
    print("v1 ↔ v2 fark:", s["v1_eksi_v2"], s["v2_eksi_v1"])

# zaman yolculuğu zaman damgasıyla da: v0'ın commit anı
ts0 = s["gecmis"][0]["timestamp"]
s["timestampAsOf_v0_satir"] = spark.read.format("delta").option("timestampAsOf", ts0).load(YOL).count()
print("timestampAsOf", ts0, "→", s["timestampAsOf_v0_satir"])

CIKTI = "/kanit/delta-gecmis.json" if len(surum) >= 3 else "/kanit/delta-gecmis-yeniden.json"
print("yazılıyor:", CIKTI)
with open(CIKTI, "w", encoding="utf-8") as f:
    json.dump(s, f, ensure_ascii=False, indent=2, default=str)
spark.stop()
