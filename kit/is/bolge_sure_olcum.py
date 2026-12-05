# -*- coding: utf-8 -*-
"""Adım 7 tamamlayıcı (Z3) — çarpık anahtarın SÜREYE etkisi: `bolge` ↔ `bolge + tr_saat`.

    docker compose exec spark spark-submit is/bolge_sure_olcum.py [--tekrar 5]

Sorgu: her (bolge, saat) için sıcaklığın TAM medyanı — percentile kısmi toplanamaz gibi
davranır; satırların tamamı shuffle'dan geçer, yani bölüm dengesizliği doğrudan görev süresine yansır.
  önce : repartition(8, bolge)            → 7 değer 8 bölüme; bazı bölümler boş, biri çift yüklü
  sonra: repartition(8, bolge, tr_saat)   → 168 değer 8 bölüme
groupBy(bolge, tr_saat) her iki durumda da mevcut bölümlemeyi kullanır (ek Exchange yok — explain'de görülür).
Her deneme 1 ısınma + N tekrar; son tekrarın shuffle-okuma aşaması Spark UI REST'ten okunur.
Çıktı: kanit/bolge-sure.json, kanit/explain-bolge-{once,sonra}.txt, olcumler.csv
"""
import argparse, json, statistics, sys, time, urllib.request
from contextlib import redirect_stdout
import io
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/analiz")
from olcum import kaydet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=5)
a = ap.parse_args()

spark = SparkSession.builder.appName("bolge-sure").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
sc = spark.sparkContext
df = spark.read.format("delta").load("s3a://tablolar/iot_olcum").select("bolge", "tr_saat", "sicaklik")

DENEMELER = {"once": ["bolge"], "sonra": ["bolge", "tr_saat"]}
YONTEM = (f"bolge_sure_olcum.py; iot_olcum 2.992.890 satır; repartition(8, anahtar) + groupBy(bolge,tr_saat) "
          f"tam medyan; Spark local[*], Docker 8 GB, 12 çekirdek; 1 ısınma")
sonuc = {}


def sorgu(anahtar):
    return (df.repartition(8, *anahtar).groupBy("bolge", "tr_saat")
              .agg(F.expr("percentile(sicaklik, 0.5)").alias("medyan"), F.count("*").alias("n")))


def ui(yol):
    return json.load(urllib.request.urlopen(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}{yol}"))


for ad, anahtar in DENEMELER.items():
    q = sorgu(anahtar)
    buf = io.StringIO()
    with redirect_stdout(buf):
        q.explain(mode="formatted")
    with open(f"/kanit/explain-bolge-{ad}.txt", "w", encoding="utf-8") as f:
        f.write(buf.getvalue())
    sureler = []
    for i in range(a.tekrar + 1):
        sc.setJobDescription(f"bolge-{ad}-{i}")
        t = time.perf_counter()
        satir = q.collect()
        s = time.perf_counter() - t
        if i:                                   # 0 = ısınma
            sureler.append(round(s, 3))
    # son tekrarın shuffle'ı okuyan (8 görevli) aşaması
    asama = [st for st in ui("/stages?status=complete")
             if st.get("description") == f"bolge-{ad}-{a.tekrar}" and st["numTasks"] == 8 and st["shuffleReadBytes"] > 0]
    st = max(asama, key=lambda s: s["stageId"])
    ts = ui(f"/stages/{st['stageId']}/{st['attemptId']}/taskSummary?quantiles=0.0,0.25,0.5,0.75,1.0")
    gorevler = ui(f"/stages/{st['stageId']}/{st['attemptId']}/taskList?length=100")
    kayit = sorted(g["taskMetrics"]["shuffleReadMetrics"]["recordsRead"] for g in gorevler)
    sure = ts["executorRunTime"]
    sonuc[ad] = {
        "anahtar": anahtar, "sonuc_satir": len(satir), "sureler_s": sureler, "ort_s": round(statistics.mean(sureler), 3),
        "asama": st["stageId"], "gorev_sure_ms_min_p25_p50_p75_max": sure,
        "gorev_kayit_sirali": kayit, "bos_gorev": sum(1 for k in kayit if k == 0),
        "en_yavas_div_medyan": round(sure[4] / sure[2], 2) if sure[2] else None,
        "en_dolu_div_ort": round(max(kayit) / statistics.mean(kayit), 3),
    }
    print(ad, json.dumps(sonuc[ad], ensure_ascii=False))
    kaydet(adim=7, bilesen="Z3", olcum=f"bolge_medyan_sure_{ad}", deger=sonuc[ad]["ort_s"], birim="s",
           tekrar=a.tekrar, yontem=YONTEM, not_="degerler=" + ";".join(f"{x:.3f}" for x in sureler))
    kaydet(adim=7, bilesen="Z3", olcum=f"bolge_medyan_en_yavas_gorev_{ad}", deger=sure[4], birim="ms",
           yontem=YONTEM + "; son tekrarın shuffle-okuma aşaması, Spark UI REST",
           not_=f"medyan görev {sure[2]} ms; boş görev {sonuc[ad]['bos_gorev']}/8")

with open("/kanit/bolge-sure.json", "w", encoding="utf-8") as f:
    json.dump(sonuc, f, ensure_ascii=False, indent=2)
spark.stop()
