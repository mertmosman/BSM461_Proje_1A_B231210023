"""Şekil 3.1 — mimari diyagramı (rapor/sekil/mimari.svg). Sürümler kanit/surumler.txt'den elle aktarıldı.
Çalıştırma: python analiz/mimari_sekil.py. Genişlik = A4 metin alanı (170 mm = 643 px), yazı 11 pt."""
from pathlib import Path

W, BW, GAP = 643, 191, 35
X = [0, BW + GAP, 2 * (BW + GAP)]
LH, PAD = 18, 6
RENK = {"akis": ("#e8f0fb", "#3b6db3"), "toplu": ("#e9f5ec", "#3c8a55"), "servis": ("#f3eefa", "#7a55a8")}
kutular, oklar, yazilar = {}, [], []


def kutu(ad, sutun, y, satirlar, tur, genislik=BW):
    h = PAD * 2 + LH * len(satirlar)
    kutular[ad] = (X[sutun], y, genislik, h, satirlar, tur)


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


R = [26, 116, 206, 296, 386]
kutu("kaynak", 0, R[0], ["200 sensör", "kit uretici.py", "confluent_kafka 2.6.1"], "akis")
kutu("kafka", 1, R[0], ["Kafka 4.0.0 (KRaft, 1 düğüm)", "sensorler-<e>: 6 bölüm", "anahtar sensor_id"], "akis")
kutu("akis", 2, R[0], ["Spark 3.5.3 Streaming", "akis_is.py + gozetmen.sh", "4 sorgu · checkpoint S3"], "akis")
kutu("s3", 0, R[1], ["SeaweedFS 4.48 (S3)", "ham/iot/tarih=…/*.jsonl", "+ sensorler.csv"], "toplu")
kutu("delta_akis", 1, R[1], ["Delta 3.2.1 (akış)", "susan: append", "sayım: MERGE (30 dk / 2 dk)"], "akis")
kutu("uyarilar", 2, R[1], ["Kafka 4.0.0", "uyarilar-<e>: 3 bölüm", "anahtar sensor_id"], "akis")
kutu("toplu", 0, R[2], ["Spark 3.5.3 + Delta 3.2.1", "toplu_is.py: temizleme,", "karantina, katalog join"], "toplu")
kutu("tuketici", 2, R[2], ["uyari_tuketici.py", "pymongo 4.10.1", "upsert, _id = uyari_id"], "akis")
kutu("delta_toplu", 0, R[3], ["Delta 3.2.1 (toplu)", "iot_olcum (tarih bölümlü),", "T1, T2 + karantina"], "toplu")
kutu("mongo", 2, R[3], ["MongoDB 7.0.48 (1 düğüm)", "uyarilar · sensorler ·", "saatlik · bolge_profil"], "servis")
kutu("pano", 1, R[4], ["Python pano (5 s'de bir)", "pano_topla.py (pymongo 4.10.1 + DuckDB 1.1.3) → veri.json",
                       "pano_ciz.py (matplotlib 3.10.6) → pano.png / index.html"], "servis", genislik=W - X[1])


def kenar(ad, yon):
    x, y, w, h, *_ = kutular[ad]
    return {"s": (x, y + h / 2), "d": (x + w, y + h / 2), "u": (x + w / 2, y), "a": (x + w / 2, y + h)}[yon]


def ok(noktalar, etiket=None, ex=0, ey=0, hiza="middle"):
    oklar.append((noktalar, etiket, ex, ey, hiza))


ok([kenar("kaynak", "d"), kenar("kafka", "s")], "①", 0, -6)
ok([kenar("kafka", "d"), kenar("akis", "s")], "②", 0, -6)
ax, ay = kutular["akis"][0], kutular["akis"][1] + kutular["akis"][3]
dax = kenar("delta_akis", "u")[0]
ok([(ax + 30, ay), (ax + 30, ay + 12), (dax, ay + 12), kenar("delta_akis", "u")], "③", 33, 17)
ok([(kenar("uyarilar", "u")[0], ay), kenar("uyarilar", "u")], "④", 14, 0, "start")
ok([kenar("uyarilar", "a"), kenar("tuketici", "u")])
ok([kenar("tuketici", "a"), kenar("mongo", "u")], "⑤", 14, 0, "start")
ok([kenar("kaynak", "a"), kenar("s3", "u")], "⑥ --toplu", 10, 0, "start")
ok([kenar("s3", "a"), kenar("toplu", "u")], "⑦", 14, 0, "start")
ok([kenar("toplu", "a"), kenar("delta_toplu", "u")], "⑧", 14, 0, "start")
ok([kenar("delta_toplu", "d"), kenar("mongo", "s")], "⑨ servis_hazirla.py|+ servis_yukle.py", -46, -26, "start")
ok([kenar("mongo", "a"), (kenar("mongo", "a")[0], R[4])], "⑩", 14, 0, "start")
dx = X[1] + 40
ok([(dx, kutular["delta_akis"][1] + kutular["delta_akis"][3]), (dx, R[4])], "⑩", 10, -60, "start")

H = R[4] + kutular["pano"][3] + 2
o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
     f'font-family="Calibri, Segoe UI, sans-serif" font-size="11pt">',
     '<defs><marker id="u" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">'
     '<path d="M0,0 L10,5 L0,10 z" fill="#444"/></marker></defs>']
lx = 0
for tur, ad in [("akis", "akış yolu (uyarı ≤ 5 s)"), ("toplu", "toplu yol (günlük)"), ("servis", "servis deposu ve pano")]:
    d, c = RENK[tur]
    o.append(f'<rect x="{lx}" y="4" width="14" height="14" rx="2" fill="{d}" stroke="{c}"/>'
             f'<text x="{lx + 20}" y="16">{esc(ad)}</text>')
    lx += 215
for (x, y, w, h, satirlar, tur) in kutular.values():
    d, c = RENK[tur]
    o.append(f'<rect x="{x + 1}" y="{y}" width="{w - 2}" height="{h}" rx="5" fill="{d}" stroke="{c}" stroke-width="1.3"/>')
    for i, s in enumerate(satirlar):
        kalin = ' font-weight="bold"' if i == 0 else ""
        o.append(f'<text x="{x + w / 2}" y="{y + PAD + LH * i + 14}" text-anchor="middle"{kalin}>{esc(s)}</text>')
for noktalar, etiket, ex, ey, hiza in oklar:
    yol = " ".join(f"{px},{py}" for px, py in noktalar)
    o.append(f'<polyline points="{yol}" fill="none" stroke="#444" stroke-width="1.4" marker-end="url(#u)"/>')
    if etiket:
        (x1, y1), (x2, y2) = (noktalar[1], noktalar[2]) if len(noktalar) == 4 else (noktalar[-2], noktalar[-1])
        for k, parca in enumerate(etiket.split("|")):
            o.append(f'<text x="{(x1 + x2) / 2 + ex}" y="{(y1 + y2) / 2 + ey + LH * k}" text-anchor="{hiza}" '
                     f'fill="#222">{esc(parca)}</text>')
o.append("</svg>")
Path("rapor/sekil/mimari.svg").write_text("\n".join(o), encoding="utf-8")
print("rapor/sekil/mimari.svg", W, "x", H)
