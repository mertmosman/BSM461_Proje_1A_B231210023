# -*- coding: utf-8 -*-
"""Adım 14 (Z11) — kırılma deneylerinin zaman çizelgesi grafiği. İki aşama:

    docker compose exec araclar python /analiz/kirilma_grafik.py --topla --konu uyarilar-kirilma  --onek kirilma-deneyi
    docker compose exec araclar python /analiz/kirilma_grafik.py --topla --konu uyarilar-kirilma2 --onek kirilma-deneyi-gozetmen
    python analiz/kirilma_grafik.py                                     # CSV'ler + zaman çizelgeleri → PNG

--topla: uyarı konusunu baştan okur; her uyarı için kaynak mesajın Kafka zamanı ve uyarının Kafka zamanı
         → kanit/<önek>-uyarilar.csv
Çizim:   olay anları kanit/<önek>-zaman.txt ve <önek>-akis-*.log'dan okunur (elle yazılmaz). x ekseni: Kafka'nın
         durdurulmasından bu yana geçen saniye, iki deney aynı ölçekte → kanit/kirilma-deneyi.png
"""
import argparse, csv, json, re, sys, uuid
from datetime import datetime, timezone
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--topla", action="store_true")
ap.add_argument("--konu", default="uyarilar-kirilma")
ap.add_argument("--onek", default="kirilma-deneyi")
a = ap.parse_args()

if a.topla:
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"kirilma-{uuid.uuid4()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([a.konu])
    satir, bos = [], 0
    while bos < 5:
        m = c.poll(1.0)
        if m is None:
            bos += 1
            continue
        if m.error():
            continue
        bos = 0
        u = json.loads(m.value())
        uz = m.timestamp()[1] / 1000
        kz = datetime.fromisoformat(u["kaynak_kafka_zamani"].replace("Z", "+00:00")).timestamp()
        satir.append((u["uyari_id"], u["sensor_id"], round(kz, 3), round(uz, 3), round(uz - kz, 3)))
    c.close()
    with open(f"/kanit/{a.onek}-uyarilar.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["uyari_id", "sensor_id", "kaynak_kafka_unix", "uyari_kafka_unix", "gecikme_s"])
        w.writerows(sorted(satir, key=lambda r: r[2]))
    print("yazıldı:", len(satir), "uyarı")
    sys.exit(0)

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

K = Path(__file__).resolve().parent.parent / "kanit"
METIN, IKINCIL, IZGARA, MAVI, KIRMIZI, GRI = "#191919", "#666666", "#e6e6e6", "#257de0", "#c2410c", "#b3b3b3"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.edgecolor": IZGARA, "xtick.color": IKINCIL,
                     "ytick.color": IKINCIL, "axes.labelcolor": IKINCIL, "figure.dpi": 150, "savefig.bbox": "tight"})


def oku(onek):
    csvp = K / f"{onek}-uyarilar.csv"
    r = list(csv.DictReader(open(csvp, encoding="utf-8")))
    # zaman dosyası yalnızca saat tutar; günü verinin kendisinden al (dosya değişiklik zamanı klonda değişir)
    gun = datetime.fromtimestamp(float(r[0]["kaynak_kafka_unix"]), timezone.utc).date()
    an = lambda hms: datetime.combine(gun, datetime.strptime(hms, "%H:%M:%S").time(), timezone.utc).timestamp()  # noqa: E731
    zaman = (K / f"{onek}-zaman.txt").read_text(encoding="utf-8")
    z = lambda desen: [an(m.group(1)) for m in re.finditer(r"^(\d\d:\d\d:\d\d) UTC  " + desen, zaman, re.M)]  # noqa: E731
    k_dur, k_bas = z("kafka durdu")[0], z("kafka yanıt veriyor")[0]
    olum = []
    for log in sorted(K.glob(f"{onek}-akis-*.log")):
        olum += [(m.group(2), an(m.group(1))) for m in re.finditer(
            r"^(\d\d:\d\d:\d\d) ERROR MicroBatchExecution: Query (\w+) .*terminated with error",
            log.read_text(encoding="utf-8"), re.M)]
    yeniden = z("OPERATÖR") + z(r"GÖZETMEN: akış işi #([2-9]|\d\d) başlıyor")
    return {"k_dur": k_dur, "k_bas": k_bas, "olum": olum, "yeniden": yeniden,
            "x": [float(s["kaynak_kafka_unix"]) - k_dur for s in r], "y": [float(s["gecikme_s"]) for s in r]}


deneyler = [(o, ad) for o, ad in [("kirilma-deneyi", "(a) gözetmen yok — elle yeniden başlatma"),
                                   ("kirilma-deneyi-gozetmen", "(b) gözetmen: akis_is.py ölü sorguda çıkar, gozetmen.sh yeniden başlatır")]
            if (K / f"{o}-uyarilar.csv").exists()]
fig, eksenler = plt.subplots(len(deneyler), 1, figsize=(9, 3.3 * len(deneyler) + 0.9), sharex=True, sharey=True)
eksenler = [eksenler] if len(deneyler) == 1 else list(eksenler)
for ax, (onek, ad) in zip(eksenler, deneyler):
    d = oku(onek)
    t0 = d["k_dur"]
    ax.axvspan(0, d["k_bas"] - t0, color=GRI, alpha=0.45, lw=0, label="Kafka kapalı")
    ilk = min(t for _, t in d["olum"]) - t0 if d["olum"] else None
    son_yeniden = max(d["yeniden"]) - t0 if d["yeniden"] else None
    if ilk is not None and son_yeniden is not None:
        ax.axvspan(ilk, son_yeniden, color=KIRMIZI, alpha=0.12, lw=0, label="ilk sorgu ölümünden son yeniden başlatmaya")
    for _, t in d["olum"]:
        ax.axvline(t - t0, color=KIRMIZI, lw=0.7, zorder=2)
    for t in d["yeniden"]:
        ax.axvline(t - t0, color=METIN, lw=1, zorder=2)
    ax.scatter(d["x"], d["y"], s=12, color=MAVI, zorder=3, label="uyarı (kaynak Kafka zamanı → uyarı Kafka zamanı)")
    ax.axhline(5, color=METIN, lw=0.8, ls="--", zorder=2)
    etkilenen = [y for x, y in zip(d["x"], d["y"]) if x >= -5]
    ozet = (f"{len(d['y'])} uyarı · Kafka {d['k_bas'] - t0:.0f} s kapalı · sorgu ölümü {len(d['olum'])} · "
            f"yeniden başlatma {len(d['yeniden'])} · kesintiden sonraki uyarılar: en çok {max(etkilenen, default=0):.0f} s")
    ax.set_title(ad, loc="left", fontsize=9.5, color=METIN, fontweight="bold", pad=16)
    ax.text(0, 1.015, ozet, transform=ax.transAxes, fontsize=8, color=IKINCIL, va="bottom")
    ax.set_yscale("log")
    ax.set_ylim(0.5, 800)
    ax.set_ylabel("uyarı gecikmesi (s, log)")
    ax.grid(axis="y", color=IZGARA)
eksenler[-1].set_xlabel("kaynak mesajın üreticide oluşturulduğu an (Kafka CreateTime) — Kafka'nın durdurulmasından bu yana (s)")
from matplotlib.lines import Line2D  # noqa: E402
h, l = eksenler[0].get_legend_handles_labels()
h += [Line2D([], [], color=KIRMIZI, lw=0.8), Line2D([], [], color=METIN, lw=1), Line2D([], [], color=METIN, lw=0.8, ls="--")]
l += ["sorgu öldü", "yeniden başlatma", "kart: uyarı ≤ 5 s"]
fig.legend(h, l, frameon=False, fontsize=8, loc="upper left", ncol=3, bbox_to_anchor=(0.01, 0.95))
fig.suptitle("Kırılma deneyi — akış çalışırken Kafka 90 s durduruldu (200 olay/s)", x=0.01, ha="left",
             fontsize=12, fontweight="bold", color=METIN)
fig.tight_layout(rect=(0, 0, 1, 0.89))
fig.savefig(K / "kirilma-deneyi.png")
print("yazıldı: kirilma-deneyi.png", [o for o, _ in deneyler])
