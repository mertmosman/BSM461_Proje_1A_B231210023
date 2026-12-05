"""Adım 8 / Z10 — iki toplu soruyu cevaplayan grafikler (kanit/sonuc/*.csv → kanit/grafik-*.png).

Bilgisayarda çalışır (pandas + matplotlib):
    python analiz/grafikler.py

Girdi CSV'leri kit/is/toplu_is.py yazar; sayılar Spark sonuçlarıdır, burada yeniden hesaplanmaz.
"""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

KOK = Path(__file__).resolve().parent.parent
SONUC = KOK / "kanit" / "sonuc"
CIKTI = KOK / "kanit"

# Doğrulanmış kategorik palet (dataviz referans paleti, sabit sıra) ve metin renkleri
SERI = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]
METIN, IKINCIL, IZGARA, GRI = "#191919", "#666666", "#e6e6e6", "#b3b3b3"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": IZGARA, "axes.labelcolor": IKINCIL,
    "xtick.color": IKINCIL, "ytick.color": IKINCIL, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": IZGARA, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "figure.dpi": 150, "savefig.bbox": "tight", "text.color": METIN,
})


def baslik(ax, ust, alt):
    ax.set_title(ust, loc="left", fontsize=12, fontweight="bold", color=METIN, pad=22)
    ax.text(0, 1.02, alt, transform=ax.transAxes, fontsize=9, color=IKINCIL, va="bottom")


# ── Grafik 1 — T1: bölgelere göre sıcaklığın günlük seyri ─────────────────
t1 = pd.read_csv(SONUC / "t1_bolge_saat.csv")
pv = t1.pivot(index="tr_saat", columns="bolge", values="ort_sicaklik")
sira = pv.mean().sort_values(ascending=False).index          # lejant sırası = çizgilerin dikey sırası
fig, ax = plt.subplots(figsize=(8, 4.6))
for i, b in enumerate(sira):
    ax.plot(pv.index, pv[b], color=SERI[i], linewidth=2, label=b, solid_capstyle="round")
tepe = pv.mean(axis=1).idxmax()
dip = pv.mean(axis=1).idxmin()
for x, ad in [(tepe, f"en sıcak saat {tepe:02d}:00"), (dip, f"en serin saat {dip:02d}:00")]:
    ax.axvline(x, color=GRI, linewidth=1, linestyle=(0, (3, 3)), zorder=0)
    ax.text(x + 0.2, ax.get_ylim()[0] + 0.4, ad, fontsize=8.5, color=IKINCIL)
ax.set_xticks(range(0, 24, 3))
ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)])
ax.set_xlim(0, 23)
ax.set_xlabel("Türkiye saati")
ax.set_ylabel("Ortalama sıcaklık (°C)")
ax.legend(title="Bölge", frameon=False, loc="center left", bbox_to_anchor=(1.0, 0.5), fontsize=9,
          title_fontsize=9, labelcolor=METIN)
baslik(ax, "Şekil 10.1 — Bölgelere göre sıcaklığın gün içindeki seyri (T1)",
       "14 gün · " + f"{t1['olcum_sayisi'].sum():,}".replace(",", ".") + " temiz ölçüm · her nokta o bölge ve saatteki ortalama")
fig.savefig(CIKTI / "grafik-t1-bolge-saat.png")
plt.close(fig)

# ── Grafik 2 — T2: sensör başına veri kaybı ↔ anomali oranı ──────────────
t2 = pd.read_csv(SONUC / "t2_sensor_saglik.csv")
fig, ax = plt.subplots(figsize=(8, 4.8))
diger = t2[t2["model"] != "TX-200"]
tx = t2[t2["model"] == "TX-200"]
ax.scatter(diger["kayip_orani"] * 100, diger["anomali_orani"] * 100, s=34, color=GRI, marker="o",
           edgecolor="white", linewidth=1, label=f"Diğer modeller ({len(diger)} sensör)", zorder=2)
ax.scatter(tx["kayip_orani"] * 100, tx["anomali_orani"] * 100, s=46, color=SERI[0], marker="D",
           edgecolor="white", linewidth=1, label=f"TX-200 ({len(tx)} sensör)", zorder=3)
yuksek_kayip = t2[t2["kayip_orani"] > 0.3]
ax.annotate(f"{len(yuksek_kayip)} sensör ölçümlerinin\n~%{yuksek_kayip['kayip_orani'].mean()*100:.0f}'ini kaybediyor\n"
            f"(modelleri karışık)", xy=(yuksek_kayip["kayip_orani"].mean() * 100, 0.32),
            xytext=(24, 0.9), fontsize=8.5, color=IKINCIL,
            arrowprops=dict(arrowstyle="-", color=GRI, linewidth=1))
arizali = t2[t2["anomali_orani"] > 0.01].sort_values("sensor_id")
ax.annotate(f"{len(arizali)} TX-200 sensörü ({arizali['sensor_id'].iloc[0]} … {arizali['sensor_id'].iloc[-1]}, ardışık)\n"
            f"anomali ~%{arizali['anomali_orani'].mean()*100:.1f} — diğer sensörlerin ~{arizali['anomali_orani'].mean() / t2[t2['anomali_orani'] <= 0.01]['anomali_orani'].mean():.0f} katı",
            xy=(1.5, arizali["anomali_orani"].mean() * 100), xytext=(12, 1.85), fontsize=8.5, color=IKINCIL,
            arrowprops=dict(arrowstyle="-", color=GRI, linewidth=1))
orta = t2[(t2["kayip_orani"] > 0.05) & (t2["kayip_orani"] < 0.3)]
ax.annotate(f"{len(orta)} sensör ~%{orta['kayip_orani'].mean()*100:.0f}", xy=(orta["kayip_orani"].mean() * 100, 0.2),
            xytext=(10, 0.05), fontsize=8.5, color=IKINCIL, arrowprops=dict(arrowstyle="-", color=GRI, linewidth=1))
ax.set_xlabel("Veri kaybı oranı (%) — 1 − ölçüm sayısı ÷ günlük sensör medyanı")
ax.set_ylabel("Anomali oranı (%) — titreşim > 1,0")
ax.legend(frameon=False, loc="center right", fontsize=9, labelcolor=METIN)
baslik(ax, "Şekil 10.2 — Sensör sağlığı: veri kaybı ve anomali sıklığı (T2)",
       "Her nokta bir sensör (200) · 14 gün · kayıp ile anomali farklı sensörlerde yoğunlaşıyor")
fig.savefig(CIKTI / "grafik-t2-sensor-saglik.png")
plt.close(fig)

# ── Ek grafik — TX-200 anomalileri hangi saatlerde? ───────────────────────
m = pd.read_csv(SONUC / "t2_model_saat_anomali.csv")
pm = m.pivot(index="tr_saat", columns="model", values="count").fillna(0)
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.bar(pm.index, pm["TX-200"], color=SERI[0], width=0.8, label="TX-200", zorder=2)
ax.plot(pm.index, pm.drop(columns="TX-200").mean(axis=1), color=METIN, linewidth=2,
        label="Diğer modellerin ortalaması", zorder=3)
ax.set_xticks(range(0, 24, 3))
ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)])
ax.set_xlabel("Türkiye saati")
ax.set_ylabel("Anomali sayısı (14 gün)")
ax.legend(frameon=False, loc="upper right", fontsize=9, labelcolor=METIN)
baslik(ax, "Şekil C.3 — Anomalilerin saatlere dağılımı",
       "TX-200 anomalileri belirli saatlerde patlıyor; diğer modellerde saatten bağımsız")
fig.savefig(CIKTI / "grafik-ek-model-saat.png")
plt.close(fig)
# ── Grafik 4 — akış: dakika başına gerçek olay ↔ akışın saydığı (kit/is/akis_dakika.py) ──────────
deneyler = [("kart", "kart: geç oranı %5"), ("gec03", "gec03: geç oranı %30 (üretici --gec-orani 0.3)")]
deneyler = [(e, ad) for e, ad in deneyler if (SONUC / f"akis_dakika_{e}.csv").exists()]
if deneyler:
    fig, eksenler = plt.subplots(len(deneyler), 1, figsize=(8, 2.9 * len(deneyler) + 0.6), sharey=True)
    eksenler = [eksenler] if len(deneyler) == 1 else list(eksenler)
    for ax, (e, ad) in zip(eksenler, deneyler):
        d = pd.read_csv(SONUC / f"akis_dakika_{e}.csv")
        d["tr"] = pd.to_datetime(d["dakika_utc"]) + pd.Timedelta(hours=3)
        x = range(len(d))
        ax.bar(x, d["gercek"], color=GRI, width=0.8, label="Gerçek (Kafka'daki tekil olay) = 30 dk watermark", zorder=2)
        ax.bar(x, d["sayim_2dk"], color=SERI[0], width=0.5, label="2 dk watermark'ın saydığı", zorder=3)
        ax.set_yscale("log")
        bas = int((d["gec_1s_ustu"] < d["gercek"] / 2).idxmax())  # akışın ilk dakikası: olayların çoğu zamanında
        ax.axvline(bas - 0.5, color=IKINCIL, linewidth=1, linestyle="--", zorder=1)
        once = d.iloc[:bas]
        ax.text(bas - 0.8, 2500, f"akış başlamadan önceki dakikalara düşen geç olay: {int(once['gercek'].sum()):,} · "
                f"2 dk watermark saydı: {int(once['sayim_2dk'].sum()):,}  ← akış başladı".replace(",", "."),
                ha="right", va="center", fontsize=8, color=METIN)
        adim = max(1, len(d) // 8)
        ax.set_xticks(list(x)[::adim])
        ax.set_xticklabels([t.strftime("%H:%M") for t in d["tr"]][::adim])
        ax.set_ylabel("olay / dakika (log)")
        ax.set_title(f"{ad} · 30 dk: {int(d['sayim_30dk'].sum()):,} / {int(d['gercek'].sum()):,} · "
                     f"2 dk: {int(d['sayim_2dk'].sum()):,}".replace(",", "."), loc="left", fontsize=9, color=METIN)
        ax.grid(axis="x", visible=False)
    eksenler[-1].set_xlabel("Olay zamanının dakikası (Türkiye saati)")
    h, l = eksenler[0].get_legend_handles_labels()
    fig.legend(h, l, frameon=False, loc="upper left", fontsize=8, labelcolor=METIN, ncol=2, bbox_to_anchor=(0.01, 0.955))
    fig.suptitle("Şekil C.4 — Akış: dakika başına olay, watermark 30 dk ↔ 2 dk", x=0.02, ha="left",
                 fontsize=12, fontweight="bold", color=METIN)
    fig.tight_layout(rect=(0, 0, 1, 0.93))
    fig.savefig(CIKTI / "grafik-akis-dakika.png")
    plt.close(fig)

print("yazıldı:", *(p.name for p in sorted(CIKTI.glob("grafik-*.png"))))
