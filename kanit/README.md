# kanit/

Raporda geçen **her sayının** kaynağı bu klasördür. Raporda olup burada olmayan sayı kalmamalı (Adım 16).

| Dosya | Ne | Adım |
|---|---|---|
| `ortam.png` | `dogrula.sh --tam` (veya `dogrula.py` + `dogrula_spark.py`) çıktısı | 2 |
| `senaryo.txt` | `senaryo.py --grup B231210023 --sablon iot` çıktısı | 3 |
| `ortam.txt` | Doğrulama çıktısının metin hâli | 2 |
| `surumler.txt` | `analiz/surumler.sh`: çalışan sistemden her bileşenin sürümü (imajlar, Kafka 4.0.0, SeaweedFS 4.48, Spark 3.5.3, Delta 3.2.1, MongoDB 7.0.48, Python paketleri), donanım (Docker 12 çekirdek / 7,96 GB; ana makine 16,4 GB) ve garanti tablosunun ayarları (RF, `min.insync.replicas`, dinleyici protokolleri, saklama, Mongo replika durumu) — Bölüm 3 | 15 |
| `uretici-adim3.log` | Adım 3 akış üretimi: `--hiz 200 --sure 300` → 59.004 olay gönderildi | 3 |
| `kesif-akis.json` | `analiz/kesif_akis.py` çıktısı: dört kusurun ölçümü, olay boyutu | 3 |
| `ornek-olaylar.jsonl` | Kafka `sensorler` konusundan ilk 20 olay (veri sözlüğü için) | 3 |
| `uretici-toplu.log` | Toplu üretim: `--toplu 3000000 --gun 14` → 14 dosya, 5.912 tekrar, 48 s | 6 |
| `toplu-iskelet-ilk.txt` | `toplu_is.py` iskeletinin değiştirilmeden ilk çalıştırılması | 6 |
| `bicim-olcum.json` / `.log` | JSON ↔ Parquet, üç kodek, kirli veri sayımı | 6 |
| `bicim-olcum-oom.log` | İlk denemenin OutOfMemoryError ile düşmesi (Z11 kanıtı) | 6 |
| `bolumleme-olcum.json` / `.log` | Aday anahtarların 8 bölüme dağılımı, bileşik anahtar, tuzlama(4), tekrarın etkisi | 7 |
| `bolumleme-tuz.json` / `.log` | Tuzlama 8 / 16 / 32 | 7 |
| `bolge-sure.json` / `.log`, `explain-bolge-{once,sonra}.txt` | `bolge` ↔ `bolge + tr_saat`: tam medyan sorgusu süresi, görev başına kayıt/süre (Spark UI REST) | 7 |
| `servis-hazirla.log` | `kit/is/servis_hazirla.py`: servis verisi (saatlik 67.200, sensör 200, bölge-saat 168 satır) → `s3://islenmis/servis/` | 9 |
| `servis-yukle.json` / `.log` | `analiz/servis_yukle.py`: MongoDB koleksiyonları, belge sayısı/boyutu, dizinler | 9 |
| `servis-olcum.json` / `.log` | P1–P4 gecikme (p50/p95/p99, 3 tur × 2.000) ve explain özeti | 9 |
| `servis-olcek.json` / `.log` | DuckDB+S3 alternatifi; 60.000 belgede `_id` ↔ dizinsiz ↔ bileşik dizin | 9 |
| `mongo-replika.txt` | MongoDB 7.0.48, `rs.status()` → tek düğüm, replika kümesi yok | 9 |
| `delta-gecmis.json` / `.log` | `iot_olcum` DESCRIBE HISTORY, versionAsOf/timestampAsOf satır sayıları, v0↔v1 farkı (17 satır), v1↔v2 (0) | 10 |
| `atomik-{delta,parquet}-1-tam.*` | Atomik deney: kesintisiz ilk yazma (3.000.000 satır) ve kontrolü | 10 |
| `atomik-delta-2-kesik.*` | Delta, kesme okuma aşamasında (7 s) — tablo sağlam, yeni dosya yok | 10 |
| `atomik-delta-3-yazarken-kesik.*` | Delta, kesme dosya yazarken — tablo v0'da, 11 yetim dosya | 10 |
| `atomik-parquet-2-yazarken-kesik.*` | Çıplak Parquet, kesme dosya yazarken — klasör boş, okuma hatası | 10 |
| `akis-<etiket>.log`, `akis-ilerleme-<etiket>.json` | Akış işi günlüğü ve Spark ilerleme özeti (yığın, numRowsDroppedByWatermark, durum satırı, A2 olayları). Etiketler: `kart`, `gec03`, `yeniden` (`-1`: kesinti öncesi, `-2`: sonrası), `hafif`, `durumsuz` | 11 |
| `akis-kontrol-<etiket>.json` / `.log` | Kafka'daki gerçekle karşılaştırma: tekil/tekrar, bölüm dengesi, geç oranı, sayım kaybı, A1 gecikme, A2 doğruluk | 11 |
| `akis-ilerleme-deneme-delta-uyari.json` | İlk sürüm (uyarı → Delta) 40 s denemesi: uyarı gecikmesi p99 15,6 s | 11 |
| `akis-yeniden-zaman.txt` | Yeniden başlatma deneyinin zaman çizelgesi (SIGINT, yeniden başlatma) | 11 |
| `uretici-<etiket>.log` | Her akış deneyinde üreticinin gönderdiği olay sayısı | 11 |
| `uyari-tuketici-*.json` / `.log` | Kafka uyarı konusu → MongoDB (idempotent upsert), iki kez okuma; P5 gecikmesi | 11 |
| `pano-ekran.png` | Rapor Şekil 9.1: canlı pano, 19:47:41 (= `pano/anlik-194741.png`) | 12 |
| `pano/uyari-varis.csv` | 161 uyarının MongoDB'ye varış gecikmesi (`yazildi − kaynak_kafka_zamani`) ham dökümü; 9.2'deki p50/p95/p99 bundan (sıra yöntemi) | 17 |
| `pano/izlem.jsonl` | `pano_topla.py`: her 5 s'lik turun göstergeleri ve sorgu süreleri (79 tur) | 12 |
| `pano/veri.json`, `pano/pano.png`, `pano/index.html` | Son turun verisi, son çizim, canlı izleme sayfası | 12 |
| `pano/anlik-*.png` | Aynı deneyden dakikada bir anlık görüntü (19:44:36 → 19:50:46) | 12 |
| `pano/{topla,tuketici,ciz}-pano.log`, `pano/akis-deney-pano.out` | Pano deneyindeki süreçlerin günlükleri | 12 |
| `akis-pano.log`, `akis-ilerleme-pano.json`, `akis-kontrol-pano.json`, `uretici-pano.log` | Panoyu besleyen akış çalıştırması ve Kafka'yla karşılaştırması (161/161 uyarı, A2 1/1) | 12 |
| `olcek-hesabi.txt` | Z1 ölçek hesabı çıktısı | 4 |
| `olcumler.csv` | Bütün ölçümler: ne, kaç kez, sonuç (`analiz/olcum.py` ile eklenir) | 4–14 |
| `kesif-toplu.json` / `.log` | Titreşim/sıcaklık dağılımı, sensör-gün sayımı → anomali eşiği ve kayıp tanımı | 8 |
| `toplu-is-deneme1.log` | İlk çalıştırma: (`sensor_id`, `olay_zamani`) tekilleştirmesi 5.926 attı (17 fazla — doğru sayı 5.909) | 8 |
| `toplu-is.log` | Düzeltilmiş tam çalıştırma (tam satır tekilleştirme), 53 s | 8 |
| `karantina-anomali.txt` | Karantinadaki 1.201 satırın 6'sı `titresim > 1,0` → 6.2'deki 12.168 ile 10.2'deki 12.162 farkı (DuckDB sorgusu dosyada) | 17 |
| `ek-kanit.json` | `analiz/ek_kanit.py`: `iot_olcum` şeması (11 sütun), commit'li dosya sayısı/boyutu (112 dosya, 49.442.905 B), servis `saatlik` Parquet boyutu (472.257 B); her günde 8 dosya; akış Delta tablolarının sürüm/dosya sayıları (5.2); `sensorler.csv` sütunları ve model dağılımı (Ek B) | 16–17 |
| `toplu-temizleme.json` | Karantina / tekrar / düzeltme / tutma sayıları | 8 |
| `explain-1.txt` | T2 planı, broadcast join (raporda yorumlanan) — `explain-t2-broadcast.txt` kopyası | 8 |
| `explain-t2-{otomatik,broadcast,smj}.txt` | `explain(mode="formatted")`, üç join ayarı | 8 |
| `perf-join.log` | T2 süreleri, smj ↔ broadcast, 1 ısınma + 5 tekrar | 8 |
| `spark-ui-asamalar-*.json` | Spark UI REST API: aşama başına görev süresi dağılımı, shuffle baytı | 8 |
| `sonuc/*.csv` | T1, T2 ve model-saat anomali sonuçları (Spark çıktısı) | 8 |
| `grafik-t1-bolge-saat.png`, `grafik-t2-sensor-saglik.png`, `grafik-ek-model-saat.png` | `analiz/grafikler.py` — Şekil 10.1, 10.2 ve Ek C Şekil C.3; Adım 13'te son CSV'lerle yeniden çizildi | 8, 13 |
| `grafik-akis-dakika.png` | Ek C Şekil C.4: dakika başına gerçek olay ↔ 30 dk / 2 dk watermark sayımı (kart, gec03) | 13 |
| `sonuc/akis_dakika_{kart,gec03}.csv`, `akis-dakika-{kart,gec03}.log` | `kit/is/akis_dakika.py`: Kafka'daki tekil olay ve Delta sayım tabloları, dakika başına | 13 |
| `kvkk-alan-taramasi.json` | Ham verinin tamamında alan adı kümeleri, IP/e-posta deseni, `sensorler.csv` sütunları (DuckDB) | 13 |
| `spark-ui-asamalar.pdf` | Spark UI Stages sayfasının tamamı (`toplu_is.py --bekle 300`, uygulama `local-1796387937931`) | 8 |
| `spark-ui-asamalar.png` | Aynı sayfadan rapora kırpılan kısım (başlık + aşama 2–36) — `pymupdf` ile | 8 |
| `spark-ui-gorev-dagilim.json` | Aynı uygulamanın REST API'si: aşama 7, 27, 29 görev süresi ve kayıt dağılımı | 8 |
| `spark-ui-gorev-dagilim-{27,29}.png` | Spark UI aşama ayrıntı sayfası, "Summary Metrics" (ayrı çalıştırma, uygulama `local-1796479724443`; Rapor Ek C.9) | 8 |
| `spark-ui-gorev-dagilim-ekran.json` | Görüntülerin alındığı çalıştırmanın REST API değerleri (görev süresi, spill) | 8 |
| `kirilma-deneyi.png` | Rapor Şekil 11.1: Kafka 90 s durduruldu — (a) gözetmensiz, (b) gözetmenli; uyarı gecikmesi, sorgu ölümleri, yeniden başlatmalar (`analiz/kirilma_grafik.py`) | 14 |
| `kirilma-deneyi-zaman.txt` | Deneyin zaman çizelgesi (UTC): kesme, 15 s'de bir üretici/akış durumu, yeniden başlatma | 14 |
| `kirilma-deneyi-uretici.log` | Üretici: `Failed to resolve 'kafka:29092'` hataları, "✓ toplam 59.045 olay" | 14 |
| `kirilma-deneyi-akis-1.log` | İlk akış işi: üç sorgunun `terminated with error` kaydı ve donan ilerleme satırları | 14 |
| `kirilma-deneyi-akis-2.log`, `kirilma-deneyi-ilerleme-2.json` | Aynı checkpoint ile yeniden başlatma: birikmiş 41.408 satırın işlenmesi | 14 |
| `kirilma-deneyi-kontrol-{1,2}.json` / `.log` | Kafka'daki gerçekle karşılaştırma: yeniden başlatmadan (%71,3 sayım eksik, 99 uyarı yok) ve sonra (0 kayıp, 0 çift) | 14 |
| `kirilma-deneyi-uyarilar.csv` | `uyarilar-kirilma` konusundaki 149 uyarının kaynak ve uyarı Kafka zamanları, gecikme | 14 |
| `kirilma-deneyi-gozetmen-zaman.txt` | İkinci deney (gözetmenli): Kafka kesintisi, iki sorgu ölümü, gözetmenin iki yeniden başlatması, çıkış kodları | 14 |
| `kirilma-deneyi-gozetmen-akis-{1,2,3}.log` | Gözetmenin başlattığı üç akış işi: `SORGU DUSTU`, `AKIS HATA ILE CIKIYOR (cikis kodu 3)`, son iş `AKIS BITTI` | 14 |
| `kirilma-deneyi-gozetmen-{uretici.log,kontrol.json,kontrol.log,ilerleme.json,uyarilar.csv}` | İkinci deneyin üreticisi, Kafka'yla karşılaştırması (0 kayıp, 0 çift, 166/166 uyarı) ve uyarı gecikmeleri | 14 |

## adim17-yusuf/ — ikinci makinede sıfırdan çalıştırma (Adım 17)

Yusuf Erkan'ın 2026-12-10'da ayrı bir bilgisayarda, ayrı bir klonda README adımlarıyla ürettiği çıktılar (makine, komutlar ve dosya → sayı eşlemesi `adim17-yusuf/README.md`'de). Raporun asıl ölçümleri değildir; yalnızca rapor Bölüm 12'deki ve kök README'deki Adım 17 notunun kaynağıdır. Toplu temizleme sayıları farklı takvim gününde üretilen veriden geldiği için ana ölçümlerden birkaç düzine satır farklıdır (1.189 / 5.943 / 2.992.868); ölçümler `olcumler.csv`'ye değil `adim17-yusuf/olcumler-adim17.csv`'ye yazıldı.

## olcumler.csv sütunları

| Sütun | Anlamı | Örnek |
|---|---|---|
| `tarih` | Satırın yazıldığı an (otomatik). **Saat dilimi karışık:** konteynerde yazılan satırlar (Spark işleri, ör. 2–79) UTC, ana makinede yazılanlar (`olcum.py`, Adım 10 sonrası) Türkiye saati (UTC+3). Satır sırası ölçüm sırası değildir; deneyin asıl zamanı `yontem`'deki kanıt dosyasında | `2026-11-20T14:03:11` |
| `adim` | Yönergedeki adım no | `6` |
| `bilesen` | Zorunlu bileşen | `Z2` |
| `olcum` | Ne ölçüldü | `parquet_snappy_boyut` |
| `deger` | Sonuç (ortalama ise ortalama) | `412.7` |
| `birim` | Birim — **boş bırakılmaz** | `MB` |
| `tekrar` | Kaç kez çalıştırıldı | `3` |
| `yontem` | Nasıl ölçüldü (veri boyutu, makine, komut) | `toplu_is.py, 4.2M olay, 16GB RAM` |
| `not` | Serbest açıklama | |

**Bilinen tekrarlar.** `temizleme_*` satırları üç çalıştırmadan: 12:30 UTC çalıştırması eski tekilleştirme anahtarıyla (`sensor_id`, `olay_zamani`) yapıldı ve **geçersizdir** (tekrar 5.926, temiz 2.992.873; rapor 6.2 neden yanlış olduğunu anlatıyor). 12:31 ve 12:39 çalıştırmaları aynı kodla, sayıları aynı (5.909 / 2.992.890); rapor bunları kullanır. Satır 94–98 ve 104–108'deki Türkçe karakterler 2026-12-04 denetiminde kodlama hatasından düzeltildi (`ý→ı`, `þ→ş`, `ð→ğ`); değerler değişmedi.
