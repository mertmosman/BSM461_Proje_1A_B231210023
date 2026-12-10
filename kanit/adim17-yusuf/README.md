# kanit/adim17-yusuf/ — Adım 17 Sıfırdan Çalıştırma Kanıtları

- **Tarih:** 2026-12-10
- **Uygulayan:** Yusuf Erkan (G221210083)
- **Makine ve ortam:** Windows 11 · AMD Ryzen 5 7500F (12 mantıksal çekirdek) · 15,7 GB RAM · Docker Desktop 29.10.1 (WSL 2 arka ucu, Docker'a 8,15 GB / konteyner içi 8,0 GB bellek) · Ana makinede Python 3.15.2, matplotlib 3.11.2, pandas 3.1.2
- **Yöntem:** Ana deponun `kanit/` dosyalarına dokunmamak için ayrı bir klonda (`kit/` altında, Git Bash + `export MSYS_NO_PATHCONV=1`) README'deki sıfırdan doğrulama adımları çalıştırıldı ve üretilen çıktı dosyaları buraya kopyalandı.

## Çalıştırılan Komutlar

```bash
export MSYS_NO_PATHCONV=1
cd kit

# 1. Ortam ve Spark doğrulaması
docker compose up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py

# 2. Senaryo kartı ve geçmiş veri (14 gün, 3 milyon olay)
docker compose exec araclar python araclar/senaryo.py --grup B231210023 --sablon iot
docker compose exec araclar python araclar/uretici.py --grup B231210023 --sablon iot --toplu 3000000 --gun 14

# 3. Toplu hat
docker compose exec spark spark-submit is/toplu_is.py

# 4. Servis deposu (MongoDB) yükleme ve gecikme ölçümü
docker compose --profile servis up -d
docker compose exec spark spark-submit is/servis_hazirla.py
docker compose exec araclar python /analiz/servis_yukle.py
docker compose exec araclar python /analiz/servis_olcum.py

# 5. Canlı akış hattı (300 s üretim + akış işi + Kafka doğrulaması)
bash ../analiz/akis_deney.sh kart 300
```

## Dosyalar ve İçerdikleri Sayılar

| Dosya | İçerdiği doğrulama / sayılar |
|---|---|
| `ortam.txt` | `dogrula.py` + `dogrula_spark.py` çıktısı: Kafka, S3, DuckDB, Spark Parquet, Delta Lake (2 sürüm) ve Spark → Kafka denetimlerinin tamamı geçti (`dogrulama sure: 129 s`, önbellekteki imajlarla başlatma + Spark Maven indirmeleri dahil) |
| `uretici-toplu.log` | 14 günlük (`2026-11-26` … `2026-12-09`) `3.000.000` satır S3'e yazıldı (içinde `5.945` tekrar), süre **`37 s`** |
| `toplu-temizleme.json` | `ham: 3.000.000`, `karantina_sensor_id_yok: 1.189`, `tekrar_atilan: 5.943`, `bolge_duzeltilen: 1.206`, `olcum_degeri_eksik_tutulan: 3.542`, `temiz: 2.992.868`, temizleme + Delta yazım süresi `sure_s: 29,1` s |
| `toplu-is.log` | `toplu_is.py` konsol özeti, T2 otomatik broadcast sorgu süresi `1,23 s`, toplam iş süresi **`47 s`** |
| `servis-yukle.json` | MongoDB koleksiyonları: `sensorler` (`200` belge), `saatlik` (`3.000` belge), `bolge_profil` (`7` belge) |
| `servis-olcum.json` | Servis sorgusu p99 ortalamaları: P1 `0,316 ms`, P2 (`_id` aralığı) `0,388 ms`, P3 `0,425 ms`, P4 `0,338 ms` (dizinli sorgular **`0,316–0,425 ms`**); dizinsiz P2 alan filtresi (`COLLSCAN`) `1,156 ms` |
| `uretici-kart.log` | 300 s canlı akış üretimi (`sensorler-kart`): gönderilen **`59.024`** olay |
| `akis-kart.log`, `akis-ilerleme-kart.json` | `akis_is.py` ilerleme kayıtları: `59.156` ham mesaj işlendi, 30 dk watermark düşen `0`, 2 dk watermark düşen `2.574` (geç tekrarlar dahil), A2 `sensor-171` susma tespiti |
| `akis-kontrol-kart.json`, `akis-kontrol-kart.log` | Kafka gerçeğiyle karşılaştırma: `tekil_olay: 59.024`, `sayim_30dk.sayilan: 59.024` (**`59.024 / 59.024`**, `sayima_girmeyen: 0`), `sayim_2dk` kayıp `2.570` (**`%4,35`**, `0.04354`), A1 anomali uyarısı **`164 / 164`** (`uyarisi_olmayan_anomali: 0`), A2 `1 / 1` doğru tespit (`16,99 s`, `yanlis_alarm: 0`) |
| `olcumler-adim17.csv` | Bu çalıştırma sırasında `toplu_is.py` ve `servis_olcum.py` tarafından kaydedilen 10 ölçüm satırı (`Docker 8.0 GB, 12 çekirdek`) |
