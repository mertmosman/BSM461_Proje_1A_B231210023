# BSM461_Proje_1A_B231210023 — IoT Sensör Telemetrisi ve Anomali

> BSM 461 Büyük Veriye Giriş · 2026-2027 Güz · **Şablon 3 — IoT sensör telemetrisi ve anomali**
>
> ⚠ Teslim commit kimliği son kontrolden sonra `teslim` etiketiyle sabitlenecek.

| | |
|---|---|
| Grup kodu | `B231210023` |
| Şablon | `iot` (Kafka konusu `sensorler`) |
| Şube | 1A |
| Üyeler | Muhammed Osman Mert (B241210350) · Yusuf Erkan (G221210083) · Recep Demirel (B231210023) |
| Depo | https://github.com/mertmosman/BSM461_Proje_1A_B231210023 |
| Teslim commit'i | `teslim` etiketi; kimliği rapor kapağında |
| Senaryo kartı | [`kanit/senaryo.txt`](kanit/senaryo.txt) |

##  Ne kuruldu ?

200 sensörün sıcaklık, nem ve titreşim ölçümlerini gerçek zamanlı izleyen, anomalileri ve susan sensörleri yakalayan, geçmişe dönük sensör sağlığı analizi yapan bir telemetri hattı:

```
Üretici ──▶ Kafka (sensorler) ──▶ Spark Structured Streaming (pencere + watermark) ──▶ Servis deposu ──▶ Pano
   │                                                                                     ▲
   └──▶ S3 ham (JSON) ──▶ Parquet ──▶ Spark toplu iş + sensorler.csv join ──▶ Delta tablosu
```

Mimarinin tam hâli ve garanti tablosu: [`rapor/RAPOR.md`](rapor/RAPOR.md) → Bölüm 3.

## Gereksinimler

- Docker Desktop (Windows'ta WSL 2 arka ucu), Docker'a **en az 5 GB** bellek (pano/MongoDB açıkken 7 GB; ölçümler 8 GB / 12 çekirdekle yapıldı, `kanit/surumler.txt`)
- ~20 GB boş disk, ilk kurulumda ~3,3 GB indirme
- **Git Bash** (Windows): deney betikleri (`analiz/*.sh`) bash ister; `VAR=… bash …` biçimindeki satırlar PowerShell'de çalışmaz
- **Ana makinede Python 3 + matplotlib + pandas**: grafikleri ve panoyu çizen üç betik (`analiz/grafikler.py`, `pano_ciz.py`, `kirilma_grafik.py`) kapsayıcıda değil ana makinede çalışır (`bsm461-araclar` imajında matplotlib yok). Ölçümler Python 3.13.9, matplotlib 3.10.6, pandas 2.3.3 ile yapıldı:

```bash
pip install matplotlib pandas
```

## Hızlı yol — hattı ayağa kaldır (~10 dk + ilk indirme)

Toplu ve akış hattının çalıştığını görmek için bu beş adım yeter. Bütün deneyler (raporun her ölçümü) aşağıdaki
"Sıfırdan çalıştırma" bölümünde. Betikler `kanit/` altına yazar: **ayrı bir klonda** çalıştırın. Komutlar
**Git Bash**'te, **`kit/` klasöründe**. Süreler bizim makinemizde ölçüldü (12 çekirdek, Docker'a 8 GB); ilk
kurulumdaki ~3,3 GB indirme ve doğrulama adımı ölçülmedi.

```bash
git clone https://github.com/mertmosman/BSM461_Proje_1A_B231210023.git
cd BSM461_Proje_1A_B231210023/kit
export MSYS_NO_PATHCONV=1

# 1. Ortam: bütün denetimler geçmeli
docker compose up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py

# 2. Senaryo kartı → kanit/senaryo.txt (200 ölçüm/s, uyarı ≤ 5 s, geç veri ≤ 30 dk …)
docker compose exec araclar python araclar/senaryo.py --grup B231210023 --sablon iot

# 3. Geçmiş veri → s3://ham/iot/tarih=…/ (14 gün, 3 milyon olay; bizde 48 s)
docker compose exec araclar python araclar/uretici.py --grup B231210023 --sablon iot --toplu 3000000 --gun 14

# 4. Toplu hat: ham → temizleme → join → Delta (bizde ~47–53 s). Çıktıdaki "temizleme:" satırı (2026-12-04):
#    "ham": 3000000, "karantina_sensor_id_yok": 1201, "tekrar_atilan": 5909, "temiz": 2992890
#    (uretici.py son 14 günü çalıştırıldığı UTC gününden geriye ürettiği için farklı bir takvim gününde sayılar birkaç düzine satır oynar; ör. 2026-12-10'da 1189 / 5943 / 2992868, kanit/adim17-yusuf/toplu-temizleme.json)
docker compose exec spark spark-submit is/toplu_is.py

# 5. Akış hattı: 300 s üretim + akış işi + Kafka ile karşılaştırma (en az 5,5 dk)
bash ../analiz/akis_deney.sh kart 300
#    kanit/akis-kontrol-kart.json'da sayim_30dk.sayilan = tekil_olay, sayima_girmeyen 0,
#    fazla_sayilan_grup 0, eksik_sayilan_grup 0 olmalı (olay sayısı her çalıştırmada biraz değişir; bizde 58983 / 58983)
```

## Sıfırdan çalıştırma

> **Uyarı:** Betikler `kanit/` altına yazar; yeniden çalıştırmak teslim edilen kanıt dosyalarının (ve elle eklenmiş `# Not:` satırlarının) üzerine yazar, `olcumler.csv` ile `pano/izlem.jsonl`'e satır ekler. Denetim için **ayrı bir klonda** çalıştırın. Aynı etiketle bir deneyi ikinci kez çalıştırmak eski checkpoint'i ve Delta tablosunu kullanır; temiz başlangıç için `docker compose … down -v`.
>
> **Adım 17 sıfırdan çalıştırma doğrulaması (2026-12-10, `kanit/adim17-yusuf/`):** Yusuf Erkan tarafından ayrı bir bilgisayarda (Windows 11, Ryzen 5 7500F 12 mantıksal çekirdek, 15,7 GB RAM; Docker Desktop 29.10.1 / WSL 2, konteyner içi 8,0 GB bellek; Python 3.15.2, matplotlib 3.11.2, pandas 3.1.2) boş bir klonda uygulandı: ortam + Spark doğrulaması geçti (129 s), 3 M toplu üretim 37 s, `toplu_is.py` 47 s (temizleme + Delta yazımı 29,1 s), MongoDB dizinli servis sorguları p99 0,316–0,425 ms, `akis_deney.sh kart 300` 59.024 / 59.024 tekil olay (30 dk watermark kayıp 0, 2 dk watermark kayıp %4,35, A1 164 / 164 uyarı, A2 1 / 1 doğru tespit) ve ana makine çizim betikleri hatasız çalıştı. Not: Windows'ta yalnızca MinGit kuruluysa `analiz/*.sh` için tam Git Bash gerekir.

Komutlar **Git Bash**'te, **`kit/` klasöründe** çalıştırılır. Ana makinede çalışan çizim betikleri `../analiz/…` yoluyla çağrılır.

```bash
cd kit
export MSYS_NO_PATHCONV=1      # Git Bash, /analiz/… gibi kapsayıcı yollarını Windows yoluna çevirmesin

# 1. Ortamı başlat ve doğrula (Ek A: kanit/ortam.txt)
docker compose up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py

# 2. Senaryo kartı → kanit/senaryo.txt
docker compose exec araclar python araclar/senaryo.py --grup B231210023 --sablon iot

# 3. Verini tanı (Adım 3, Z1/Z10): 300 s akış üret, Kafka'dan oku, dört kusuru ölç → kanit/kesif-akis.json
docker compose exec araclar python araclar/uretici.py --grup B231210023 --sablon iot --hiz 200 --sure 300
docker compose exec araclar python /analiz/kesif_akis.py --kaydet

# 4. Geçmiş veri (s3://ham/iot/tarih=…/ ve s3://ham/boyut/iot/sensorler.csv)
#    --toplu bir bayrak değil, olay SAYISIDIR (3 milyon olay, 14 gün)
docker compose exec araclar python araclar/uretici.py --grup B231210023 --sablon iot --toplu 3000000 --gun 14
docker compose exec spark spark-submit is/kesif_toplu.py                       # Z10: toplu verinin kusurları, eşik histogramı

# 5. Dosya biçimi (Z2) → kanit/bicim-olcum.json; ölçek hesabı (Z1) → kanit/olcek-hesabi.txt
docker compose exec spark spark-submit is/bicim_olcum.py --tekrar 3
python ../analiz/olcek_hesabi.py --hiz 200 --tepe-carpani 2 --saklama-gun 30 --bayt 142.6 --parquet-oran 11.77 > ../kanit/olcek-hesabi.txt

# 6. Bölümleme (Z3) → kanit/bolumleme-*.json, bolge-sure.json
docker compose exec spark spark-submit is/bolumleme_olcum.py
docker compose exec spark spark-submit is/bolumleme_olcum.py --sadece-tuz
docker compose exec spark spark-submit is/bolge_sure_olcum.py --tekrar 5

# 7. Toplu hat (Z5): ham → temizleme → join → toplulaştırma → Delta; performans kararı; Spark UI
docker compose exec spark spark-submit is/toplu_is.py
docker compose exec spark spark-submit is/toplu_is.py --sadece-sorgu --join smj --tekrar 5        # → perf-join.log, explain-t2-smj.txt
docker compose exec spark spark-submit is/toplu_is.py --sadece-sorgu --join broadcast --tekrar 5
docker compose exec spark spark-submit is/toplu_is.py --bekle 300              # Spark UI 300 s açık: ekran görüntüsü (kanit/spark-ui-*)

# 8. Servis deposu (Z6, MongoDB): Spark önceden toplar → MongoDB'ye yükle → gecikme ölç
docker compose --profile servis up -d
docker compose exec spark spark-submit is/servis_hazirla.py
docker compose exec araclar python /analiz/servis_yukle.py
docker compose exec araclar python /analiz/servis_olcum.py
docker compose exec araclar python /analiz/servis_olcek.py

# 9. Delta (Z7): sürümler, zaman yolculuğu, atomik yazma deneyi
#    Not: kanit/delta-gecmis.json'daki v0 (hatalı anahtar) / v1 / v2 bizim tarihî çalıştırmalarımızdan; v0'ı üreten
#    kod artık yok. Sıfırdan kurulumda betik yalnızca olan sürümleri karşılaştırır → kanit/delta-gecmis-yeniden.json
docker compose exec spark spark-submit is/delta_gecmis.py
docker compose exec spark spark-submit is/atomik_deney.py --hedef delta --mod yaz                     # sağlam ilk yazma
docker compose exec spark spark-submit is/atomik_deney.py --hedef delta --mod kontrol --etiket 1-tam
bash ../analiz/kes.sh delta 3-yazarken-kesik 1.5                                                     # yazarken SIGINT + kontrol
docker compose exec spark spark-submit is/atomik_deney.py --hedef parquet --mod yaz
docker compose exec spark spark-submit is/atomik_deney.py --hedef parquet --mod kontrol --etiket 1-tam
bash ../analiz/kes.sh parquet 2-yazarken-kesik 1.5

# 10. Akış hattı (Z8) — her deney yeni konu açar, üretir, akış işini çalıştırır, Kafka ile karşılaştırır
bash ../analiz/akis_deney.sh kart 300                                   # kart geç oranı
bash ../analiz/akis_deney.sh gec03 300 --gec-orani 0.3                  # watermark deneyi
bash ../analiz/akis_yeniden.sh yeniden 300 120 45                       # 120. s'de Ctrl+C, 45 s sonra yeniden başlat
docker compose exec araclar python /analiz/uyari_tuketici.py --konu uyarilar-yeniden   # uyarılar → MongoDB (8.5: 1.573 mesaj → 1.569 belge)
JOB_EK="--sorgular uyari,susan" bash ../analiz/akis_deney.sh hafif 300                  # 8.4: sayım sorguları olmadan
JOB_EK="--sorgular uyari,susan --uyari-durumsuz" bash ../analiz/akis_deney.sh durumsuz 300   # son uyarı ayarı

# 11. Pano (Z9; servis profili açık olmalı) — canlı akış + tüketici + toplayıcı + çizici birlikte
#     (MongoDB'de 8.5'in 1.569 uyarısı varken çalıştırıldı: 1.569 + 161 = 1.730)
bash ../analiz/pano_deney.sh pano 300
#   canlı izlemek: kanit/pano/index.html (5 s'de bir yenilenir) · tek seferlik çizim: python ../analiz/pano_ciz.py

# 12. Bulgular (Z10): akış grafiğinin verisi, sonra bütün grafikler
docker compose exec spark spark-submit is/akis_dakika.py --etiket gec03
docker compose exec spark spark-submit is/akis_dakika.py --etiket kart
python ../analiz/grafikler.py                                                 # kanit/grafik-*.png (Şekil 10.1, 10.2, C.3, C.4)

# 13. Kırılma deneyi (Z11): akış çalışırken Kafka 90 s durur
#     (a) kanıttaki ilk deney akis_is.py'nin ESKİ sürümüyle yapıldı: sorgular ölünce süreç "AKIS BITTI" yazıp
#     bitti, yeniden başlatma elle yapıldı. Bugünkü kodda iş ölü sorguda 3 koduyla çıkar ve kirilma.sh kendisi
#     yeniden başlatır; bu yüzden aynı komut (a)'yı birebir değil, düzeltilmiş hâliyle üretir.
bash ../analiz/kirilma.sh kirilma 300 90 90
docker compose exec araclar python /analiz/kirilma_grafik.py --topla --konu uyarilar-kirilma --onek kirilma-deneyi
#     (b) aynı deney, akış işi gözetmen altında (gozetmen.sh hata koduyla çıkan işi yeniden başlatır)
GOZETMEN=1 bash ../analiz/kirilma.sh kirilma2 300 90 90
docker compose exec araclar python /analiz/kirilma_grafik.py --topla --konu uyarilar-kirilma2 --onek kirilma-deneyi-gozetmen
python ../analiz/kirilma_grafik.py                                            # Şekil 11.1 (a) ve (b)

# 14. Mimari (Z0) ve ek kanıtlar: sürümler/ayarlar/donanım, tablo şeması ve dosya boyutları
bash ../analiz/surumler.sh                                                    # → kanit/surumler.txt (Bölüm 3)
docker compose exec araclar python /analiz/ek_kanit.py                        # → kanit/ek-kanit.json
```

Spark UI: http://localhost:4040 (iş çalışırken) · S3: http://localhost:8333

Kapatmak (**bütün veriyi siler**):

```bash
docker compose --profile arama --profile pano --profile servis down -v
```

### Rapor PDF'i

`rapor/RAPOR.md` → PDF (proje kökünde, Git Bash; pandoc 3.8 + Edge/Chrome başsız yazdırma, LaTeX gerekmez; ana makinede `pip install pymupdf` de gerekir):

```bash
bash analiz/rapor_pdf.sh <şube>     # → rapor/pdf/BSM461_Proje_<şube>_B231210023.pdf (+ yalnız gövde: …-govde.pdf) ve sayfa sayıları
```

Gövde = Kaynakça'dan önceki kısım; 25 sayfa sınırı buna uygulanır. 90 karakterden geniş ASCII şemalar PDF'te aynı metnin görseline çevrilir (`RAPOR.md` değişmez).

Sunum (16:9, `rapor/sunum.html`; sayılar rapordan):

```bash
bash analiz/sunum_pdf.sh <şube>    # → rapor/pdf/BSM461_Proje_<şube>_B231210023_sunum.pdf
```

## Depo düzeni

```
├── README.md      bu dosya
├── kit/           başlangıç kiti (docker-compose.yml, araclar/, is/) — Spark işlerimiz kit/is/ altında
├── analiz/        Python analiz betikleri (ölçek hesabı, ölçüm kaydı, grafikler)
├── rapor/         rapor ve sunum kaynağı (RAPOR.md, rapor.css, sunum.html); PDF: analiz/rapor_pdf.sh, sunum_pdf.sh → rapor/pdf/ (git dışı)
└── kanit/         senaryo kartı, ekran görüntüleri, explain çıktıları, olcumler.csv
```

Kapsayıcılar `kit/` klasörünü `/kit` olarak görür; bu yüzden Spark işleri `kit/is/` altında durur.

## Kitten farklar

| Dosya | Değişiklik | Neden |
|---|---|---|
| `kit/docker-compose.yml` | `s3` sağlık denetimi `http://localhost:9333` → `http://127.0.0.1:9333` | Kapsayıcıda `localhost` IPv6 `::1`'e çözülüyor; SeaweedFS 4.48 ana sunucusu 9333'ü yalnızca `127.0.0.1`'de dinliyor. Denetim hep düştüğü için `s3` "unhealthy" kalıyor, Spark ve araçlar hiç başlamıyordu (2026-12-02, Windows 11 + Docker Desktop 29.8.2). |
| `kit/docker-compose.yml` | `araclar` ve `spark` servislerine `../analiz:/analiz` ve `../kanit:/kanit` bağlantıları eklendi | Analiz betikleri kapsayıcıda (Kafka ve S3'e erişerek) çalışsın, ölçümleri doğrudan `kanit/olcumler.csv`'ye yazsın; bilgisayara Kafka/S3/Mongo istemcisi kurmak gerekmesin (yalnızca çizim betikleri ana makinede çalışır, bkz. Gereksinimler). |
| `kit/is/toplu_is.py` | Kitin iskeleti bizim toplu hattımızla değiştirildi; orijinali değişmeden `kit/is/toplu_is_iskelet.py` olarak duruyor | Toplu hat (Adım 8, Bölüm 7) bu dosyada; `kit/is/` altındaki diğer `.py` dosyaları bizim eklediğimiz işler. `kit/araclar/` (üretici, senaryo, doğrulama) kitteki hâliyle, değiştirilmedi. |

## Yapay zekâ kullanımı.

Rapordaki "Yapay Zekâ Kullanım Beyanı" bölümüne bakın ([`rapor/RAPOR.md`](rapor/RAPOR.md) → Bölüm 12).
