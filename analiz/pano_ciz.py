# -*- coding: utf-8 -*-
"""Adım 12 (Z9) — pano çizici. Bilgisayarda çalışır (pandas + matplotlib, grafikler.py ile aynı ortam):

    python analiz/pano_ciz.py --izle [--aralik 5] [--anlik 60]

kanit/pano/veri.json'u (pano_topla.py yazar) okur, kanit/pano/pano.png'yi çizer. --izle: dosya her
değiştiğinde yeniden çizer; --anlik N: N saniyede bir kopyasını kanit/pano/anlik-<TR saati>.png olarak saklar.
Canlı izlemek için kanit/pano/index.html (5 s'de bir kendini yeniler) tarayıcıda açılır.
Pano hiçbir sayıyı kendisi hesaplamaz; veri.json'daki değerleri çizer.
"""
import argparse, json, shutil, time
from datetime import datetime, timedelta
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

KOK = Path(__file__).resolve().parent.parent / "kanit" / "pano"
TR = timedelta(hours=3)
MAVI, KOYU, GRI, ACIK = "#2a6fdb", "#1d2433", "#6b7280", "#e5e7eb"
KIRMIZI, TURUNCU = "#c2410c", "#b45309"          # durum renkleri: yalnızca "susan" ve "kayıp" için


def tr(iso):
    return datetime.fromisoformat(iso) + TR


def eksen(ax, baslik):
    ax.set_title(baslik, loc="left", fontsize=11, color=KOYU, fontweight="bold")
    for k in ("top", "right"):
        ax.spines[k].set_visible(False)
    for k in ("left", "bottom"):
        ax.spines[k].set_color(ACIK)
    ax.tick_params(colors=GRI, labelsize=8)


def tablo(ax, baslik, basliklar, satirlar, bos="—"):
    ax.axis("off")
    ax.set_title(baslik, loc="left", fontsize=11, color=KOYU, fontweight="bold")
    if not satirlar:
        ax.text(0.02, 0.85, bos, color=GRI, fontsize=10, transform=ax.transAxes)
        return
    t = ax.table(cellText=satirlar, colLabels=basliklar, loc="upper left", cellLoc="left", colLoc="left",
                 edges="horizontal")
    t.auto_set_font_size(False)
    t.set_fontsize(8)
    t.scale(1, 1.25)
    for (r, _), h in t.get_celld().items():
        h.set_edgecolor(ACIK)
        if r == 0:
            h.set_text_props(color=GRI, fontweight="bold")


def ciz(d):
    simdi = tr(d["zaman_utc"])
    fig = plt.figure(figsize=(17, 10.5), dpi=100, facecolor="white")
    g = fig.add_gridspec(3, 3, height_ratios=[0.42, 1, 1], hspace=0.45, wspace=0.28,
                         left=0.04, right=0.98, top=0.90, bottom=0.05)
    fig.suptitle(f"BSM461 · IoT sensör panosu  —  akış: {d['etiket']}", x=0.04, ha="left", fontsize=15,
                 color=KOYU, fontweight="bold")
    fig.text(0.04, 0.925, f"Yenilendi {simdi:%d.%m.%Y %H:%M:%S} (TR) · tur {d['tur']} · veri toplama {d['tur_ms']} ms · "
             "canlı: MongoDB uyarilar + Delta susan · toplu: MongoDB sensorler, bolge_profil",
             fontsize=9, color=GRI)

    # ── üst sıra: göstergeler ──
    gk = d["gecikme_s_son2dk"]
    kpi = [("Toplam uyarı (MongoDB)", f"{d['uyari_toplam']:,}".replace(",", "."), None),
           ("Son 60 s yazılan uyarı", str(d["uyari_son60s_yazilan"]), None),
           ("Uyarı gecikmesi, son 2 dk", f"p50 {gk['p50']} s · p95 {gk['p95']} s" if gk else "—",
            f"Kafka girişi → MongoDB, n={gk['n']}, hedef ≤ 5 s" if gk else "son 2 dk'da uyarı yok"),
           ("Şu an susan sensör", str(len(d["susan_simdi"])),
            f"{d['susan_olay_toplam']} olay, {d['susan_geri_donen']} geri dönüş"),
           ]
    ust = g[0, :].subgridspec(1, 4, wspace=0.08)
    for i, (ad, deger, alt) in enumerate(kpi):
        ax = fig.add_subplot(ust[0, i])
        ax.axis("off")
        ax.add_patch(plt.Rectangle((0, 0), 1, 1, transform=ax.transAxes, color="#f5f7fb", zorder=0))
        renk = KIRMIZI if (i == 3 and d["susan_simdi"]) else KOYU
        ax.text(0.05, 0.72, ad, fontsize=10, color=GRI, transform=ax.transAxes)
        ax.text(0.05, 0.30, deger, fontsize=20 if i != 2 else 15, color=renk, fontweight="bold", transform=ax.transAxes)
        if alt:
            ax.text(0.05, 0.07, alt, fontsize=8, color=GRI, transform=ax.transAxes)

    # ── (a) dakika başına uyarı, son 15 dk ──
    ax = fig.add_subplot(g[1, 0])
    eksen(ax, "Dakika başına anomali uyarısı (son 15 dk, olay zamanı)")
    dakikalar = [simdi.replace(second=0, microsecond=0) - timedelta(minutes=i) for i in range(14, -1, -1)]
    say = {tr(k).replace(second=0): v for k, v in d["uyari_dakika"].items()}
    y = [say.get(m, 0) for m in dakikalar]
    ax.bar(range(15), y, color=MAVI, width=0.75)
    ax.set_xticks(range(0, 15, 2), [m.strftime("%H:%M") for m in dakikalar[::2]])
    ax.set_ylabel("uyarı", color=GRI, fontsize=8)
    ax.grid(axis="y", color=ACIK, lw=0.6)
    ax.set_axisbelow(True)
    if y[-1]:
        ax.text(14, y[-1], f"{y[-1]}\n(sürüyor)", ha="center", va="bottom", fontsize=7, color=GRI)

    # ── (b) bölge başına uyarı, son 15 dk ──
    ax = fig.add_subplot(g[1, 1])
    eksen(ax, "Bölge başına uyarı (son 15 dk)")
    b = list(d["uyari_bolge_15dk"].items())[::-1]
    if b:
        ax.barh([k for k, _ in b], [v for _, v in b], color=MAVI, height=0.6)
        for i, (_, v) in enumerate(b):
            ax.text(v, i, f" {v}", va="center", fontsize=8, color=KOYU)
        ax.grid(axis="x", color=ACIK, lw=0.6)
        ax.set_axisbelow(True)
    else:
        ax.axis("off")
        ax.text(0.02, 0.85, "son 15 dk'da uyarı yok", color=GRI, transform=ax.transAxes)

    # ── (c) son uyarılar ──
    ax = fig.add_subplot(g[1, 2])
    tablo(ax, "Son anomali uyarıları (titreşim > 1,0)", ["olay (TR)", "sensör", "bölge", "titreşim", "sıcaklık"],
          [[tr(u["olay_zamani"]).strftime("%H:%M:%S"), u["sensor_id"], u["bolge"] or "(boş)",
            f"{u['titresim']:.2f}", f"{u['sicaklik']:.1f}" if u["sicaklik"] is not None else "—"]
           for u in d["uyari_son"]], bos="son 15 dk'da uyarı yok")

    # ── (d) susan sensörler ──
    ax = fig.add_subplot(g[2, 0])
    tablo(ax, "Şu an susan sensörler (A2: zamanında ölçüm yok > 15 s)", ["sensör", "son ölçüm (TR)", "tespit (TR)", "sessiz"],
          [[s["sensor_id"], tr(s["son_olcum"]).strftime("%H:%M:%S"), tr(s["tespit"]).strftime("%H:%M:%S"),
            f"{(simdi - tr(s['son_olcum'])).total_seconds():.0f} s"] for s in d["susan_simdi"][:10]],
          bos="susan sensör yok")

    # ── (e) sensör sağlığı: kayıp oranı ilk 10 (toplu) ──
    ax = fig.add_subplot(g[2, 1])
    eksen(ax, "Sensör sağlığı: en yüksek kayıp oranı (14 gün, toplu)")
    k = d["saglik_kayip_ilk10"][::-1]
    ax.barh([f"{s['sensor_id']} · {s['bolge']}" for s in k], [s["kayip_orani"] * 100 for s in k], color=TURUNCU, height=0.6)
    for i, s in enumerate(k):
        ax.text(s["kayip_orani"] * 100, i, f" %{s['kayip_orani'] * 100:.1f}", va="center", fontsize=8, color=KOYU)
    ax.set_xlabel("beklenen ölçüme göre eksik (%)", color=GRI, fontsize=8)
    ax.grid(axis="x", color=ACIK, lw=0.6)
    ax.set_axisbelow(True)

    # ── (f) bölge × saat sıcaklık (toplu) ──
    ax = fig.add_subplot(g[2, 2])
    eksen(ax, "Bölge × TR saati ortalama sıcaklık (°C, 14 gün)")
    bs = d["bolge_sicaklik"]
    im = ax.imshow([bs[b] for b in bs], aspect="auto", cmap="Oranges")
    ax.set_yticks(range(len(bs)), list(bs))
    ax.set_xticks(range(0, 24, 3), [f"{h:02d}" for h in range(0, 24, 3)])
    ax.set_xlabel("TR saati", color=GRI, fontsize=8)
    cb = fig.colorbar(im, ax=ax, fraction=0.04, pad=0.02)
    cb.ax.tick_params(labelsize=7, colors=GRI)
    cb.outline.set_visible(False)

    KOK.mkdir(parents=True, exist_ok=True)
    fig.savefig(KOK / "pano.tmp.png")
    plt.close(fig)
    (KOK / "pano.tmp.png").replace(KOK / "pano.png")
    return simdi


def html():
    (KOK / "index.html").write_text(
        '<!doctype html><meta charset="utf-8"><meta http-equiv="refresh" content="5">'
        '<title>BSM461 IoT panosu</title><body style="margin:0;background:#fff">'
        '<img src="pano.png" style="width:100%;height:auto"></body>', encoding="utf-8")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--izle", action="store_true")
    ap.add_argument("--aralik", type=float, default=5)
    ap.add_argument("--anlik", type=int, default=0, help="N saniyede bir anlık görüntüyü sakla (0 = saklama)")
    a = ap.parse_args()
    html()
    veri = KOK / "veri.json"
    son_mtime, son_anlik = None, 0.0
    while True:
        m = veri.stat().st_mtime if veri.exists() else None
        if m and m != son_mtime:
            son_mtime = m
            s = ciz(json.loads(veri.read_text(encoding="utf-8")))
            print("cizildi", s.strftime("%H:%M:%S"), flush=True)
            if a.anlik and time.time() - son_anlik >= a.anlik:
                son_anlik = time.time()
                shutil.copy(KOK / "pano.png", KOK / f"anlik-{s:%H%M%S}.png")
        if not a.izle:
            break
        time.sleep(a.aralik)
