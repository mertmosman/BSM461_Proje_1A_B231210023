# -*- coding: utf-8 -*-
"""Adım 17 — raporda geçip kanıt dosyası olmayan değerleri sistemden okur (elle yazılmaz):
  1) iot_olcum Delta tablosunun şeması (sütun sayısı; rapor 7.3)  ← son commit'in metaData.schemaString'i
  2) s3://islenmis/servis/saatlik/ Parquet dosyalarının boyutu (rapor 9.1)
  3) iot_olcum'un dosya sayısı / toplam boyutu (commit'li dosyalar: add − remove; rapor 5.2, Z4)
  5) boyut tablosu s3://ham/boyut/iot/sensorler.csv: sütunlar, örnek satır, model dağılımı (Ek B)
  4) akış hattının Delta tabloları (tablolar/akis/<etiket>/<tablo>): sürüm (= commit) sayısı, commit'li dosya
     sayısı ve ortalama boyutu; klasördeki toplam nesne (yetim/eski dosyalar dahil) — küçük dosya problemi (Z4)
    docker compose exec araclar python /analiz/ek_kanit.py      → kanit/ek-kanit.json
"""
import json
from collections import Counter

import boto3

s3 = boto3.client("s3", endpoint_url="http://s3:8333", aws_access_key_id="bsm461",
                  aws_secret_access_key="bsm461-gizli", region_name="us-east-1")


def listele(kova, onek):
    out, tok = [], None
    while True:
        k = {"Bucket": kova, "Prefix": onek, **({"ContinuationToken": tok} if tok else {})}
        r = s3.list_objects_v2(**k)
        out += r.get("Contents", [])
        if not r.get("IsTruncated"):
            return out
        tok = r["NextContinuationToken"]


def delta(kova, onek):
    gunluk = sorted(o["Key"] for o in listele(kova, onek + "_delta_log/") if o["Key"].endswith(".json"))
    ekli, sema = {}, None
    for g in gunluk:
        for satir in s3.get_object(Bucket=kova, Key=g)["Body"].read().decode().splitlines():
            e = json.loads(satir)
            if "metaData" in e:
                sema = json.loads(e["metaData"]["schemaString"])
            if "add" in e:
                ekli[e["add"]["path"]] = e["add"]["size"]
            if "remove" in e:
                ekli.pop(e["remove"]["path"], None)
    return {"surum_sayisi": len(gunluk), "sutunlar": [f["name"] for f in sema["fields"]],
            "sutun_sayisi": len(sema["fields"]), "commitli_dosya": len(ekli),
            "toplam_bayt": sum(ekli.values()), "ort_dosya_bayt": round(sum(ekli.values()) / max(len(ekli), 1)),
            # bölümlü tabloda (tarih=…/) bölüm başına commit'li dosya sayısı: {dosya sayısı: kaç bölümde}
            "bolum_basina_dosya": dict(Counter(Counter(p.split("/")[0] for p in ekli if "=" in p.split("/")[0]).values()))}


def akis_tablolari():
    nes = listele("tablolar", "akis/")
    tablolar = sorted({"/".join(o["Key"].split("/")[1:3]) for o in nes if "/_delta_log/" in o["Key"]})
    out = {}
    for tb in tablolar:
        d = delta("tablolar", f"akis/{tb}/")
        d.pop("sutunlar")
        d["klasordeki_parquet"] = sum(1 for o in nes if o["Key"].startswith(f"akis/{tb}/") and o["Key"].endswith(".parquet"))
        out[tb] = d
    return out


def boyut_tablosu():
    satir = s3.get_object(Bucket="ham", Key="boyut/iot/sensorler.csv")["Body"].read().decode().splitlines()
    bas, veri = satir[0].split(","), [s.split(",") for s in satir[1:]]
    yil = [int(r[bas.index("kurulum_yili")]) for r in veri]
    return {"satir": len(veri), "sutunlar": bas, "ornek": satir[1],
            "model_dagilimi": dict(sorted(Counter(r[bas.index("model")] for r in veri).items())),
            "kurulum_yili_aralik": [min(yil), max(yil)]}


saatlik = [o for o in listele("islenmis", "servis/saatlik/") if o["Key"].endswith(".parquet")]
sonuc = {
    "iot_olcum": delta("tablolar", "iot_olcum/"),
    "akis_delta": akis_tablolari(),
    "boyut_sensorler_csv": boyut_tablosu(),
    "servis_saatlik_parquet": [{"anahtar": o["Key"], "bayt": o["Size"]} for o in saatlik],
}
with open("/kanit/ek-kanit.json", "w", encoding="utf-8") as f:
    json.dump(sonuc, f, ensure_ascii=False, indent=1)
print(json.dumps(sonuc, ensure_ascii=False, indent=1))
