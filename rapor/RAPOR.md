# BSM 461 Büyük Veriye Giriş — Dönem Projesi

## 1. Kapak

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · 2026-2027 Güz |
| Öğretim üyesi | Dr. Öğr. Üyesi Sümeyye Kaynak |
| Şablon | Şablon 3 — IoT sensör telemetrisi ve anomali (`--sablon iot`) |
| Grup kodu | `B231210023` |
| Şube | 1A |
| Üyeler | Muhammed Osman Mert — B241210350 · Yusuf Erkan — G221210083 · Recep Demirel — B231210023 |
| Depo | `https://github.com/mertmosman/BSM461_Proje_1A_B231210023` |
| Teslim commit'i | `<git rev-parse teslim>` |

**Senaryo kartı** (`kanit/senaryo.txt`):

```
SENARYO KARTI · grup B231210023 · şablon iot
Sistem             bir sensör ağı
Ortalama hız       saniyede 200 ölçüm
Tepe yük           en yoğun saatte ortalamanın 2 katı
Uyarı süresi       akış sorusunun cevabı en geç 5 saniyede çıkmalı
Geç veri           olayların %5'i en fazla 30 dakika geç gelir
Kayıp sınırı       sayıma girmeyen (geç kalıp atılan): olayların en fazla %0.1'i
Saklama            ham veri 30 gün saklanır
Servis sorgusu     p99 en fazla 50 ms
```

---

## 2. Özet

**Akış soruları**

1. **A1 — Anomali uyarısı (eşik aşımı):** Hangi sensör anormal titreşim ölçtü (`titresim > 1,0`; eşik toplu verinin dağılımından seçildi, 10.2)? Cevap kart gereği **en geç 5 s'de** çıkmalı.
2. **A2 — Susan sensör (yokluk tespiti):** Hangi sensör ölçüm göndermeyi kesti (15 s'den uzun sessizlik, 8.6)?

**Toplu sorular**

1. **T1 — Bölgesel günlük desen (eğilim):** Bölgelere göre sıcaklık günün saatine göre nasıl değişiyor (bölge × saat)? (Tablo nem ortalamasını da tutuyor; grafik ve bulgu sıcaklık üzerine.)
2. **T2 — Sensör sağlığı sıralaması:** Sensör başına veri kaybı oranı ve anomali sıklığı nedir; en sorunlu sensörler hangileri, model ya da kurulum yılına göre fark var mı? (`sensorler.csv` ile join)

**Ne kurduk:** 200 sensörlük bir ağın ölçümlerini iki yoldan işleyen bir hat. Akış yolu: üretici → Kafka 4.0 → Spark 3.5.3 Structured Streaming. Anomali uyarısı Kafka üzerinden MongoDB'ye ve panoya gider; susan sensör ile 30 dk watermark'lı dakika sayımı Delta'ya yazılır. Toplu yol: S3'teki (SeaweedFS) 3 milyon ham olay temizlenir, sensör kataloğuyla birleştirilir, Delta tablolarına ve MongoDB servis deposuna yazılır. Hepsi tek bilgisayarda, kitin Docker ortamında çalışıyor. Bütün sayılar bu ortamda ölçüldü (`kanit/olcumler.csv`).

**En önemli üç bulgu:**

1. **Tek Kafka düğümü durunca akış işi sessizce ölüyor.** Kafka 106 s yanıt vermedi; Spark'ın üç sorgusu 58–71 s sonra hata ile bitti ama süreç çalışmaya devam etti. Kafka dönünce sayımın **%71,3'ü** eksik kaldı. Akış işi artık ölü sorguda hata koduyla çıkıyor ve bir gözetmen onu yeniden başlatıyor: aynı deneyde kayıp 0, en geç uyarı 350 s'den 112 s'ye indi (11.1).
2. **Watermark, kartın kayıp sınırını belirliyor.** 2 dk watermark kart oranındaki geç veride sayımın **%4,4'ünü**, geç oranı 0,3'te **%26'sını** sessizce düşürdü; kart en fazla %0,1'e izin veriyor. 30 dk watermark iki oranda da 0 kayıp verdi (8.3).
3. **Anomaliler bir modelde değil, ardışık 10 sensörde toplanıyor.** sensor-018 … sensor-027'nin anomali oranı %2,39, diğer 190 sensörün **7,9 katı**. Veri kaybı ise başka 6 sensörde (%37,6–39,6) (10.3).

---

## 3. Mimari

### 3.1 Omurga şeması

**Kitten farklar (bilerek).** (1) Toplu yol ile akış yolu ayrı: üretici `--toplu` ile ham JSON'u doğrudan S3'e yazar; gerçek sistemde ham katman da Kafka'dan beslenirdi. Bu yüzden toplu sayılar (3.000.000 satır) ile akış deneylerinin sayıları (≈ 59.000 olay / 300 s) karşılaştırılmaz. (2) Her akış deneyi kendi konusunu (`sensorler-<etiket>`, 6 bölüm) kullanır; kitin `sensorler` konusu (3 bölüm) yalnızca keşifte kullanıldı. Kibana / Elasticsearch yok; Şablon 3'te sunum katmanı pano (9.2).

![Şekil 3.1 — Son mimari](sekil/mimari.svg){.sekil-tam}

**Şekil 3.1 — Son mimari.** Her kutuda ürün adı ve sürüm var; sürümler çalışan sistemden okundu (`analiz/surumler.sh` → `kanit/surumler.txt`, 2026-12-04; tablo: Ek C, Tablo C.1; çizim `analiz/mimari_sekil.py`). Oklardaki ①…⑩ numaraları 3.2'deki garanti tablosunun satırlarıdır.

### 3.2 Garanti tablosu

"Ölçüldü" yazan hücrelerin deneyi parantezdeki bölümde; ötekiler tasarım kararıdır (kit tek düğüm). Kanıt dosyaları ve ayrıntılarla tam hâli: Ek C, Tablo C.7.

**Tablo 3.1 — Garanti tablosu: her ok için kopya, sıra ve bölünme**

| Ok | ① Kopya (kit → üretim) | ② Sıra garantisi | ③ Ağ bölünür / bileşen düşerse |
|---|---|---|---|
| ① Kaynak → Kafka | 1 → 3, `min.insync.replicas=2`, `acks=all` | Sensör içinde (anahtar `sensor_id`, idempotent üretici) | **Ölçüldü (11.1):** Kafka 106 s yokken üretici bellekte tuttu, kayıp 0. 300 s'yi (`message.timeout.ms`) aşan kesintide sessiz kayıp. Üretimde **C** (6.4) |
| ② Kafka → akış işi | Kafka'nın kopyası; ofset checkpoint'te (S3) | Bölüm içinde; A2 sensör içi sıraya dayanıyor | **Ölçüldü (11.1):** sorgular 58–71 s'de öldü. Gözetmenle kayıp 0, çift 0, en geç uyarı 112,4 s |
| ③ Akış → Delta (susan, sayım) | S3 kadar: 1 → 3 / EC | Gerekmez: sayım `MERGE (pencere, sensör)`, susan `txnVersion` | **Ölçüldü (8.5):** yeniden başlatmada sayım 59.024 / 59.024, 0 kayıp, 0 çift |
| ④ Akış → Kafka `uyarilar` | 1 → 3 | Sensör içinde | Yazma işlemsel değil → **en az bir kez**: 4 tekrar mesaj (8.5) |
| ⑤ Tüketici → MongoDB | 1 → 3 üyeli replika kümesi, `w:"majority"` | Gerekmez: `_id = uyari_id`, upsert | **Ölçüldü (8.5):** 1.573 mesaj → 1.569 belge: uçtan uca **tam bir kez** |
| ⑥ Kaynak → S3 ham | 1 → 3 / EC | Gerekmez: günde tek `put_object` | Yeniden çalıştırma önce siler, çift üretmez (kodda görüldü) |
| ⑦ S3 ham → toplu iş | okuma | Gerekmez (6 alanlı tekrar anahtarı) | **Ölçüldü (5.3):** iki çalıştırma arasında fark 0 (idempotent) |
| ⑧ Toplu iş → Delta | S3 kadar | Sürümler tam sıralı (v0, v1, …) | **Ölçüldü (5.3):** kesilen yazma eski sürümde kaldı; çıplak Parquet 3.000.000 → 0 |
| ⑨ Delta → servis deposu | MongoDB 1 → 3 üyeli replika | Gerekmez: deterministik `_id` | **Atomik değil** (kodda görüldü): `drop()` + `insert_many` arasında pano boş görür (11) |
| ⑩ Depo + Delta → pano | okuma; üretimde ikincilden | Gerekmez; `veri.json` `os.replace` ile atomik | **PA/EL (6.4):** depo giderse pano son resmi eskiyen "Yenilendi" saatiyle gösterir |

### 3.3 Kitin tek-bilgisayar sadeleştirmeleri

Kit dizüstünde çalışsın diye her şey tek kopya, tek düğüm (`kanit/surumler.txt`): Kafka 1 düğüm, RF=1, `min.insync.replicas=1`; SeaweedFS çoğaltma `000`; MongoDB replika kümesi yok; Spark `local[*]`, sürücü 1 GB; güvenlik kapalı (`PLAINTEXT`, S3 anahtarı düz metin); S3 / Delta'da saklama kuralı yok. Her birinin üretimde ne olması gerektiği ve nedeni: Ek C, Tablo C.8. Bunlardan yalnızca tek Kafka düğümünün sonucu denendi (11.1).

---

## 4. Ölçek ve eşik kararı

**Girdiler:** 200 olay/s, tepe ×2, saklama 30 gün (kart); olay başına **142,6 B** (Kafka'dan 59.138 mesajın ortalaması; toplu JSON'da 143,6 B); JSON ÷ Parquet **11,77** (5.1). Hesap `olay/s × bayt × 86.400 × gün` (`analiz/olcek_hesabi.py`, `kanit/olcek-hesabi.txt`), 1 GB = 10⁹ B.

**Tablo 4.1 — Hacim: 1×, 10×, 100×**

| | 1× (kart) | 10× | 100× |
|---|---|---|---|
| Ortalama / tepe hız | 200 / 400 olay/s | 2.000 / 4.000 olay/s | 20.000 / 40.000 olay/s |
| Tepe yazma bandı | 57 KB/s | 570 KB/s | 5,7 MB/s |
| Günlük olay | 17,28 milyon | 172,8 milyon | 1,728 milyar |
| Günlük ham (JSON) | 2,46 GB | 24,6 GB | 246 GB |
| 30 gün ham (JSON) | 73,9 GB | 739 GB | 7,39 TB |
| 30 gün (Parquet, zstd) | 6,28 GB | 62,8 GB | 628 GB |

**Ortalama mı tepe mi?** Depolama ortalamaya göre boyutlanır (30 günde biriken hacim). İşleme tepeye göre: "uyarı ≤ 5 s" en yoğun saatte de geçerli. Ölçülen pay: yeniden başlatmada akış işi birikmiş veriyi **6.465 olay/s** ile eritti, kart tepesinin ~16 katı.

**Tablo 4.2 — H1 eşik tablosuna göre ölçek kararı** [1] (tam hâli: Ek C, Tablo C.9)

| Ölçek | 30 gün JSON / Parquet | H1 bandı (Parquet) | Karar | İlk tıkanan |
|---|---|---|---|---|
| 1× | 73,9 GB / 6,28 GB | 1–10 GB | **Tek makine** (kit 8 GB'lık Docker'da işliyor) | Ham JSON'u saklamak; Parquet 11,8 kat küçük |
| 10× | 739 GB / 62,8 GB | 10–100 GB | **Tek güçlü makine**, ham veri Parquet | Akış işinin tek JVM'i: tepe 4.000 olay/s, eritme hızımızın %62'si |
| 100× | 7,39 TB / 628 GB | 500 GB – birkaç TB | **Dağıtık** | Akış: 40.000 olay/s, ölçtüğümüzün ~6 katı. Toplu: ~57 bin satır/s ile günlük 1,73 milyar olay ~8,5 saat |

**Mimari nasıl değişir?** 10×'te bileşenler aynı kalır: ham katman doğrudan Parquet/Delta, Kafka bölümleri baştan artırılır (6 → 12), sürücü belleği 1 GB'tan büyütülür (OOM, 11), MongoDB'de her desen dizinli olmalı (dizinsiz sorgu 60.000 belgede 28,8 ms, 9.1). 100×'te Kafka en az 3 broker, Spark kümede (akış ve toplu ayrı), çok düğümlü nesne deposu, toplu iş yalnız o günün bölümünü işler, MongoDB replika + `sensor_id` ile shard. Ölçülen yalnızca 1× davranış ve tek makinedeki hızlar; 10× / 100× doğrusal tahmindir.

---

## 5. Depolama

### 5.1 Dosya biçimi (Z2)

`kit/is/bicim_olcum.py`, 3.000.000 satır (14 gün). Sorgu: `titresim > 1.0` olanları `sensor_id`'ye göre say (6 sütundan 2'si okunur); 1 ısınma + 3 ölçüm, JSON açık şemayla (`kanit/bicim-olcum.json`). Bütün süreler aynı makinede ölçüldü (Ek A).

**Tablo 5.1 — JSON ve Parquet kodekleri: boyut ve sorgu süresi**

| Biçim | Boyut | JSON ÷ Parquet | Yazma süresi | Sorgu süresi (3 ölçüm) | Ortalama |
|---|---|---|---|---|---|
| JSON (ham) | 430,8 MB | 1 | — | 1,07 · 1,46 · 1,10 s | **1,21 s** |
| Parquet snappy | 42,1 MB | 10,22 | 9,1 s ¹ | 0,34 · 0,36 · 0,32 s | 0,34 s |
| Parquet zstd | **36,6 MB** | **11,77** | 4,1 s | 0,32 · 0,33 · 0,31 s | **0,32 s** |
| Parquet gzip | 36,5 MB | 11,81 | 5,0 s | 0,49 · 0,29 · 0,30 s | 0,36 s |

¹ İlk yazılan kodek, tek ölçüm; yazma sürelerini karara dayanak yapmıyoruz. En iyi / ortanca sorgu süresi: JSON 1,07 / 1,10 s · snappy 0,32 / 0,34 · zstd 0,31 / 0,32 · gzip 0,29 / 0,30 s.

- **Parquet ~11,8 kat küçük, aynı sorgu ~3,8 kat hızlı** (1,21 → 0,32 s): yalnız 2 sütun okunur, sayılar ikili saklanır. Asıl işte de `ReadSchema` 11 sütundan 2'sini okuyor ve filtreler Parquet okuyucusuna iniyor (7.3).
- **Kodek: zstd.** gzip ile aynı boyut (fark %0,3), snappy'den %13 küçük: 30 günde 1×'te ~0,95 GB, 100×'te ~95 GB. Okuma farkları (ortalama 0,32–0,36 s) ölçümlerin kendi dağılımından (0,29–0,49 s) küçük; karar boyuta dayanıyor.
- **Başabaş:** zstd'ye dönüştürmek (JSON'u okuyup yazmak) 4,1 s sürdü (tek ölçüm); her sorgu 0,89 s kazandırıyor (1,21 → 0,32 s) → dönüşüm ~5 sorguda kendini öder. Veri bir kez yazılıp günde defalarca okunduğu için dönüştürmeye değer.

### 5.2 Nesne deposu ve dosya düzeni (Z4)

**Anahtar düzeni:** kova = katman (`ham`, `islenmis`, `tablolar`), sonra veri kümesi, sonra Hive biçiminde `tarih=YYYY-MM-DD` (tam liste: Ek C, Tablo C.10). `tarih` çünkü (1) sorgular gün aralığıyla filtreliyor, `PartitionFilters` ilgisiz günleri hiç okumuyor; (2) 30 günlük saklama bir gün klasörünü silmek demek; (3) 14 günün payı eşit (%7,14; 6.1). `bolge` ile ikinci düzey yapmadık: 98 klasör, daha küçük dosyalar, budama kazancı yok.

**Küçük dosya problemi var** (Ek C, Tablo C.11). Delta `iot_olcum` 112 dosya, ortalama **0,44 MB**; önerilen 128 MB–1 GB'ın çok altında. Dosya sayısı veriyle değil `gün × shuffle bölümü` ile büyüyor (`shuffle.partitions=8`); Spark varsayılanı 200 olsaydı 30 günde 6.000 dosya. Çözüm: yazmadan önce `repartition("tarih")` (günde ~210 MB) ya da Delta `OPTIMIZE`. Akış sayım tablosu daha ağır: 10 s'de bir MERGE commit'i, 5 dakikalık deneyde klasörde 42 Parquet, okuyucunun kullandığı 1; çözüm düzenli `VACUUM` ve `OPTIMIZE`.

**HDFS yerine nesne deposunun bedeli:** S3'te atomik `rename` yok (kopyala + sil); sonucunu 5.3'te ölçtük. Klasör listelemek bir `LIST` isteği (istek başına en çok 1.000 anahtar [5]); Delta dosya adlarını günlüğünden okur, klasörü listelemez (süreyi ölçmedik).

### 5.3 Tablo biçimi — Delta Lake (Z7)

Toplu çıktı `iot_olcum` ile T1 ve T2 sonuçları Delta tabloları (`tarih` bölümlü, zstd).

**Zaman yolculuğu bir hatayı buldurdu.** Tablonun üç sürümü toplu işin gerçek çalıştırmalarından (`DESCRIBE HISTORY`, `kit/is/delta_gecmis.py`; çıktı Ek C.14, Tablo C.12): v0 2.992.873 satır (hatalı tekrar anahtarı), v1 düzeltme 2.992.890, v2 aynı işin yeniden çalıştırılması 2.992.890. `versionAsOf` ile: `v1 EXCEPT ALL v0` = **17 satır**, ters yönde 0. 17'sinin de aynı sensörden, aynı milisaniyede, **farklı değerli** bir ikizi var: tekrar değil, gerçek ölçüm (6.2). v1 ↔ v2 fark 0: toplu iş **idempotent**. Tablo biçimi olmasaydı v0 kalmazdı; hatayı ancak ham veriden yeniden hesaplayarak bulurduk.

**Atomik yazma deneyi** (`kit/is/atomik_deney.py`, `analiz/kes.sh`; yöntem Ek C.14). 3.000.000 satırı `overwrite` ile yeniden yazan işe, dosyalar yazılmaya başladıktan 1,5 s sonra SIGINT (Ctrl+C) gönderdik:

**Tablo 5.2 — Atomik yazma deneyi: Delta ve çıplak Parquet**

| | Kesmeden sonra okuma | Satır | Klasördeki veri dosyası | Kanıt |
|---|---|---|---|---|
| **Delta**, kesme okuma aşamasında | başarılı | **3.000.000** | 14, yeni dosya yok | `atomik-delta-2-kesik.*` |
| **Delta**, kesme dosya yazarken | başarılı, geçmişte yalnızca **v0** | **3.000.000** | **25** = 14 + **11 yetim** | `atomik-delta-3-yazarken-kesik.*` |
| **Çıplak Parquet**, kesme dosya yazarken | **HATA:** `UNABLE_TO_INFER_SCHEMA` | **0** | **0**: eski veri de gitmiş | `atomik-parquet-2-yazarken-kesik.*` |

- **Delta neden bozulmadı:** sürüm, `_delta_log/`'a tek bir JSON commit nesnesi yazılınca oluşur. Kesilen iş 11 dosya yazmış ama commit'i yazamamıştı; okuyucu yalnızca günlükteki 14 dosyayı okur.
- **Parquet neden kaybetti:** `overwrite` önce klasörü siler, sonra yazar; kesme arada kaldı. Gerçek sistemde: gece işi yarıda kalınca pano sabaha **boş** açılır.
- Yetim dosyaları `VACUUM` siler (varsayılan saklama 7 gün [4]); aynı süre zaman yolculuğunun sınırıdır ve kartın 30 günlük saklamasıyla birlikte ayarlanmalı (10.1).

---

## 6. Bölümleme, çoğaltma, tutarlılık

### 6.1 Bölüm anahtarı ve sıcak nokta

`kit/is/bolumleme_olcum.py`: 3.000.000 satır `repartition(8, anahtar)` ile (Spark'ın shuffle'daki Murmur3 hash % 8) dağıtıldı, her bölüm `spark_partition_id()` ile sayıldı; ideal bölüm 375.000 satır (`kanit/bolumleme-olcum.json`).

**Tablo 6.1 — Aday bölüm anahtarlarının dengesi**

| Anahtar | Farklı değer ¹ | En büyük anahtarın payı | En dolu ÷ ortalama | Boş bölüm |
|---|---|---|---|---|
| `sensor_id` | 201 | %0,52 | 1,32 | 0 |
| `bolge` | 8 | %14,51 | **3,43** | **3** |
| `tarih` | 14 | %7,14 | 2,29 | 1 |
| `bolge + tarih` | 112 | %1,05 | 1,63 | 0 |
| `sensor_id + tarih` | 2.814 | %0,04 | **1,06** | 0 |

¹ Bir fazlası `null`: anahtarı olmayan kirli satırlar tek bölümde toplanıyor.

**Bulgu — sıcak nokta "sıcak sensör" değil, az değerli anahtar.** En büyük sensörün payı %0,52 (eşit dağılımda %0,50). `bolge`'nin 7 değeri 8 bölüme düşünce 3 bölüm boş, biri ortalamanın 3,43 katı yük alıyor ve işin süresini o görev belirliyor. Denge, farklı değer sayısı bölüm sayısının çok üstüne çıkınca geliyor (`sensor_id + tarih` → 1,06).

**Çözüm — önce / sonra.** `bolge` ile gruplayan bir iş için bileşik anahtar `bolge + saat` dengeyi 3,43'ten **1,23**'e indirdi. Tuzlama da 16 tuzla 1,21'e iniyor ama iki aşamalı toplama gerektiriyor (Ek C, Tablo C.14). Süreye etkisi (`kanit/bolge-sure.json`; bölge × saat için tam medyan, tek `Exchange`, 1 ısınma + 5 tekrar): ortalama **0,424 → 0,204 s (%52)**, en yavaş görev 349 → 157 ms, aralıklar çakışmıyor (Ek C, Tablo C.2).

**Kararlar** (gerekçeler: Ek C, Tablo C.15): Kafka anahtarı `sensor_id` (sensör içi sıra; 6 bölümde en dolu ÷ ort 1,19–1,23, 8.1); S3/Delta fiziksel bölüm `tarih` (amaç denge değil budama); Spark shuffle `sensor_id`, bölge sorgularında `bolge + saat`; MongoDB `_id = sensor_id` / `"sensor_id|tarih"`, `bolge` ve monoton `tarih` shard anahtarı olamaz (9.1).

### 6.2 İdempotentlik — bir olay iki kez gelirse

Ham veride bayt bayt aynı 5.912 fazladan satır var. Ayıklanmazsa **sonuç değişiyor**:

**Tablo 6.2 — Tekrar ayıklamanın sonuca etkisi**

| | Tekrarlı veri | Tekilleştirilmiş | Fark |
|---|---|---|---|
| Satır | 3.000.000 | 2.994.088 | 5.912 |
| Sayımı değişen sensör | — | — | **200 / 200** (sensör başına en fazla +46) |
| Anomali sayısı (`titresim > 1.0`) | 12.191 | 12.168 | +23 (%0,19 şişme) |

Olayların kimlik alanı yok. İlk anahtarımız (`sensor_id`, `olay_zamani`) 5.926 satır attı; doğrusu 5.909, yani **17 gerçek ölçüm** de silinmişti (zaman yolculuğuyla bulundu, 5.3). Anahtarı **satırın 6 alanının tamamı** yaptık; kalan 3 tekrar zaten karantinada (5.909 + 3 = 5.912). Toplu hatta `dropDuplicates`, akışta `dropDuplicatesWithinWatermark`. Şişme küçük ama bir sensörün sayımı 46'ya kadar sapıyor; susan sensör ve kayıp oranı bu sayıma dayandığı için tekilleştirme zorunlu (ayrıntı: Ek C.15).

### 6.3 Çoğaltma

- **Kafka: RF = 3, `min.insync.replicas = 2`, `acks=all`.** Kayıp ≤ %0,1; RF=1'de tek disk o bölümün bütün olaylarını götürür. 3 kopya + 2 ISR ile bir düğüm kaybı yazmayı durdurmaz.
- **Delta kopya eklemez:** dayanıklılığını nesne deposundan alır; S3'te 3 kopya ya da erasure coding. Ham veri yeniden üretilemez.
- **MongoDB: 3 üyeli replika kümesi, `w:"majority"`.** Servis verisi Delta'dan yeniden üretilebilir; buradaki kopya **erişilebilirlik** için (tek düğüm çökünce pano kapanır).
- **Kopya yedek değildir.** Çoğaltma yanlış bir silmeyi (`drop()`, hatalı `overwrite`) de bütün kopyalara taşır. Geri dönüş yolları: Delta'da zaman yolculuğu, ama yalnızca `VACUUM` saklama süresi kadar (5.3); servis verisi Delta'dan yeniden üretilir. Ham verinin (S3) ayrı bir yedeği yok; geri yükleme denenmedi.

### 6.4 Tutarlılık: C mi A mı? PACELC

- **Yazma yolu (sensör → Kafka): PC/EC.** Yeterli kopya yoksa yazma reddedilir; sensör tarafında bu geç veri olarak döner ve 30 dk watermark onu bekler. C'nin bedeli kayıp değil gecikme; bölünme yokken de her yazma kopya onayı bekler.
- **Okuma yolu (pano): PA/EL.** Pano ikincilden okur (`secondaryPreferred`), bölünmede eski veriyle çalışmaya devam eder; servis verisi günde bir yenilendiği için kopya gecikmesi fark edilmez. MongoDB yazması `w:"majority"` (PC/EC). Uyarı ekranı (P5) ise birincilden okumalı: 5 s sınırı kopya gecikmesine bırakılamaz. *(Kit tek düğüm: tasarım kararı, ölçülmedi.)*
- **ACID ↔ BASE.** Delta tablo düzeyinde ACID: commit atomik, okuyucu yarım yazmayı görmez (5.3). MongoDB'de çok belgeli işlem kullanmıyoruz; tek belge yazması atomik, ikincilden okuma nihai tutarlı (BASE tarafı).

---

## 7. Toplu hat

İş: `kit/is/toplu_is.py`. Tam çalıştırma 53 s, bunun 30,8 s'si temizleme + Delta yazımı (`kanit/toplu-is.log`). Spark UI görüntüsü ve son sonuç CSV'leri aynı kodun 12:39 UTC çalıştırmasından (33,3 s; temizleme sayıları aynı).

### 7.1 İş akışı

`s3a://ham/iot/*.jsonl` (14 dosya, 3.000.000 satır) şemalı okunur → `sensor_id`'si olmayan 1.201 satır karantinaya → tam satır tekilleştirme (5.909 tekrar atıldı) → boş `bolge` `sensorler.csv`'den doldurulur (1.239 satır, bayraklı) → `tarih`, `tr_saat`, `anomali = titresim > 1,0` → Delta `tablolar/iot_olcum` (`tarih` bölümlü, zstd, 2.992.890 satır) → T1 (`groupBy(bolge, tr_saat)`) ve T2 (`⋈ sensorler.csv`, sensör-gün sayımı, günün medyanıyla kayıp oranı). Şema: Ek C, Şekil C.1.

### 7.2 Map / shuffle / reduce

Okuma, `sensor_id` boş olanı eleme ve `sensorler.csv` ile join **map** tarafında ve shuffle'sız (küçük tablo her görevin belleğinde). Sensör-gün sayımı göndermeden önce her görevde kısmi toplanıyor (`HashAggregate`), ağdan satır değil ara toplam geçiyor. **Shuffle kaçınılmaz:** bir sensörün bir günü 14 dosyanın hangisinde olursa olsun tek yerde toplanmalı. Medyan (`percentile_approx`) için ikinci shuffle gerekiyor (aşama tablosu: Ek C, Tablo C.16).

### 7.3 `kanit/explain-1.txt` — T2'nin fiziksel planı

Planda **6 shuffle `Exchange`** ve **2 `BroadcastExchange`** var (her birinin nedeni: Ek C, Tablo C.17). Spark'ın kendi seçimi de broadcast join (`explain-t2-otomatik.txt` aynı plan).

- **Kısmi toplama işe yarıyor:** sensör-gün shuffle'ında (9) 3 milyon satır değil, görev başına en çok 2.800 ara toplam gidiyor.
- **Aşağı itilen filtreler:** `PartitionFilters: [isnotnull(tarih)]`, `PushedFilters: [IsNotNull(sensor_id)]`, `ReadSchema: struct<sensor_id, anomali>`: 11 sütundan yalnız 2'si okunuyor.
- **Plandaki zayıflık:** (21), (9)'un aynısı; medyan kolu sensör-gün tablosunu baştan hesaplıyor ve Parquet ikinci kez taranıyor. Tablo küçük (≤ 2.800 satır); önbelleğe alınırsa bir tarama ve iki shuffle düşer. Ölçmedik, öneri.

### 7.4 Performans kararı: join stratejisi

`sensorler.csv` 200 satır; Spark eşiğin (`autoBroadcastJoinThreshold` 10 MB) altında olduğu için broadcast seçiyor. Kararın değerini görmek için aynı sorguyu **broadcast kapalıyken** (`--join smj`, sort-merge join) de çalıştırdık; aynı veri, 1 ısınma + 5 tekrar, `collect()` süresi:

**Tablo 7.1 — Join stratejisi: sort-merge ve broadcast**

| Deneme | Ayar | 1 | 2 | 3 | 4 | 5 | Ortalama | Shuffle yazma (6 çalıştırma) |
|---|---|---|---|---|---|---|---|---|
| Önce | `--join smj` — `SortMergeJoin` ×3 | 2,37 | 2,47 | 1,99 | 1,93 | 1,87 | **2,12 s** | 149,33 MB |
| Sonra | `--join broadcast` — `BroadcastHashJoin` ×2 | 1,82 | 1,46 | 1,58 | 1,75 | 1,93 | **1,71 s** | 4,16 MB |

Kaynak: `kanit/perf-join.log`, `olcumler.csv`; shuffle baytları Spark UI REST API'sinden (`kanit/spark-ui-asamalar-{smj,broadcast}-sorgu.json`).

- **Sonuç:** süre ~%20 kısaldı, shuffle ~36 kat azaldı. Süre farkının küçük kalması, tek makinede shuffle'ın ağdan gitmemesinden; kümede fark büyür. Tekrarların aralıkları kısmen çakışıyor (1,87–2,47 ↔ 1,46–1,93): ortancayla fark 1,99 → 1,75 s (~%12), en iyi değerle 1,87 → 1,46 s (~%22). Asıl kanıt shuffle baytı.
- **Neden doğru:** katalog olay sayısıyla değil sensör sayısıyla büyür; 100×'te bile birkaç bin satır. 10 MB'ı aşarsa Spark kendiliğinden SMJ'ye döner: bozulmaz, yavaşlar.

### 7.5 Spark UI — işin ağırlığı nerede?

![Şekil 7.1](../kanit/spark-ui-asamalar.png)

**Şekil 7.1 — Spark UI, Stages sekmesi** (temizleme ve Delta yazımı; sayfanın tamamı `kanit/spark-ui-asamalar.pdf`: 101 tamamlanan, 105 atlanan aşama). Görev süresi dağılımı REST API'den (`kanit/spark-ui-gorev-dagilim.json`): Ek C.9, Tablo C.6 ve Summary Metrics görüntüleri.

- **En pahalı adım T2 değil, tam satır tekilleştirme.** Aşama 27 → 29 arasındaki 115 MiB (120,6 MB) shuffle, işin tek seferde taşıdığı en büyük veri; T2'nin bir çalıştırması sort-merge ile ~24,9 MB, broadcast ile ~0,7 MB. Nedeni 6 alanın tamamının anahtar olması: 6.2'deki kararın bedeli.
- **Aşama 27 dengeli** (14 görevin kaydı birbirinden en çok %0,04 farklı). **Aşama 29'da kayıt dengeli ama süre değil:** kayıt %0,25 içinde, süre 3,7–6,1 s (1,66 kat); her görev 14 `tarih` bölümüne ayrı dosya yazıyor ve Ek C.9'daki çalıştırmada diske spill yapıyor. Sürenin nedenini ayrıca ölçmedik.

---

## 8. Akış hattı

İş: `kit/is/akis_is.py` (Kafka → Spark Structured Streaming → Kafka / Delta). Her deneyde yeni bir konu açıldı, üretici 300 s boyunca 200 olay/s gönderdi ve sonuç Kafka'daki gerçekle karşılaştırıldı (`kit/is/akis_kontrol.py`). Betikler `analiz/akis_deney.sh`, `akis_yeniden.sh`; kanıtlar `kanit/akis-*`, `uretici-*.log`.

### 8.1 Konu tasarımı

**Tablo 8.1 — Konu tasarımı kararları** (tam gerekçe: Ek C, Tablo C.18)

| Karar | Değer | Gerekçe (ölçüm) |
|---|---|---|
| Anahtar | `sensor_id` | Sıra yalnız sensör içinde garantili; A2 buna dayanıyor. Sayım olay zamanına göre, varış sırası gerekmez |
| Bölüm sayısı | **6** | Bayt gerektirmiyor (tepe 57 KB/s). Belirleyici tüketici paralelliği: 6 bölümle **6.465 olay/s** işlendi (bölüm başına ~1.080), kart tepesinin ~16 katı, 10×'u karşılar; 100× için ~40 bölüm. Sonradan artırmak sensör içi sırayı bozar |
| Denge | en dolu ÷ ort **1,19–1,23** | 200 anahtar 6 bölüme; kabul edilebilir |
| Kopya | kitte RF = 1 | Üretimde RF = 3, `min.insync.replicas = 2` (6.3) |

**Üretici `acks=all` + idempotent.** Onaylanmış mesaj lider çökse de kaybolmaz (kayıp ≤ %0,1 için); bedeli kopya onayını beklemek (kitte RF=1, fark ölçülmedi). Ama idempotentlik yalnızca *aynı gönderimin yeniden denenmesini* yakalar: her çalıştırmada Kafka'da **105–132 tekrar mesaj** vardı, üreticinin sayacı ise tekil olay sayısına eşit (ör. `kart`: 58.983 = 58.983). Yani tekrarlar ayrı gönderimler; tüketici tarafında ayıklama gerekiyor (8.3).

### 8.2 Kartın çekişmesi: uyarı ≤ 5 s ↔ geç veri 30 dk ↔ kayıp ≤ %0,1

Tek sorgu üçünü birden sağlayamaz: pencereli sayımı `append` kipinde yazmak için watermark'ın geçmesi gerekir, kayıp sınırı için watermark ≈ 30 dk olmalı; o zaman her sonuç 30 dk gecikir. Çözüm: soruları ayırdık, her biri kendi sınırına göre ayarlandı.

**Tablo 8.2 — Akış işinin sorguları**

| Sorgu | Ne | Durum / watermark | Çıktı kipi, tetikleyici | Hangi sınır |
|---|---|---|---|---|
| `uyari` (A1) | `titresim > 1,0` → uyarı | Pencere yok, **durum yok** (8.4); tekrarı MongoDB tüketicisi ayıklıyor | append → Kafka `uyarilar`, 1 s | **uyarı ≤ 5 s** |
| `susan` (A2) | 15 s'den uzun zamanında ölçüm yok | Sensör başına son görülme | foreachBatch → Delta, 2 s | eşik + 2 s |
| `sayim_30` | 1 dk sabit pencere × sensör: sayım | **watermark 30 dk** + tekrar ayıklama | **update** → Delta MERGE, 10 s | **kayıp ≤ %0,1** |
| `sayim_2` | aynısı, karşılaştırma için | watermark 2 dk | update → Delta MERGE, 10 s | — |

- **Pencere:** 1 dk sabit pencere (pano dakikalık sağlığı gösteriyor). Kayan pencere aynı olayı birçok pencerede tutup durumu büyütür; oturum penceresi geç olayla yeniden açılır. A2'yi doğrudan "son görülme" ile çözdük.
- **`update` + MERGE:** `update` her 10 s'de değişen pencerelerin güncel toplamını yazar, 30 dk içinde gelen geç olay kendi penceresini düzeltir; `MERGE (pencere, sensör)` aynı yığın iki kez işlense de aynı sonucu verir.
- **Ödün:** kayıptan değil kesinleşmeden. Sayımlar 30 dk boyunca düzeltilebilir ve bellekte 30 dk'lık durum tutulur (300 s'lik deneyde 58.983 satır; gerçek hızda ≈ 360.000, bu yüzden RocksDB). Kartın 5 s'si yalnızca **uyarıya** uygulandı.

### 8.3 Watermark deneyi

Kart oranı (`kart`) ve `--gec-orani 0.3` (`gec03`), her biri 300 s; iki watermark aynı akışı okuyan iki sorguda. "Gönderilen" = üretici günlüğü (Kafka'daki tekil olay sayısıyla birebir aynı); "sayılan" = Delta'daki `olay_sayisi` toplamı.

**Tablo 8.3 — Watermark deneyi: 30 dk ve 2 dk**

| Geç veri oranı (ölçülen) | Gönderilen | Kafka'daki mesaj (tekrar) | Watermark | Sayılan | Sayıma girmeyen | Oran |
|---|---|---|---|---|---|---|
| kart: 0,05 (%5,11) | 58.983 | 59.100 (117) | **30 dk** | **58.983** | **0** | **%0** |
| | | | 2 dk | 56.367 | 2.616 | %4,44 |
| 0,3 (%30,07) | 59.016 | 59.129 (113) | **30 dk** | **59.016** | **0** | **%0** |
| | | | 2 dk | 43.692 | 15.324 | %25,97 |

- **30 dk watermark hiçbir olayı kaçırmadı.** En geç olay 1.799,4 s (kart) ve 1.799,97 s (gec03) geç kaldı; pencere × sensör bazında kart'ta 3.318, gec03'te 6.451 grubun **hiçbirinde fark yok**.
- **2 dk watermark** kart oranında 120 s'den geç gelen 2.870 olayın 2.616'sını düşürdü; 0,3 oranında kayıp %26, kart sınırının 260 katı. Kısa watermark sonucu erken kesinleştirir, ama kayıp geç veri oranıyla büyür.
- **Sayılan gönderilenden fazla değil**, çünkü tekrarlar 6 alanın özeti üzerinden ayıklanıyor: ham mesaj 59.100 ↔ gönderilen 58.983 (117 tekrar), fazla sayılan grup 0. Spark'ın `numRowsDroppedByWatermark`'ı (2.617, 15.354) bizimkinden 1 ve 30 fazla: düşen geç **tekrar** mesajlar.

### 8.4 Uyarı gecikmesi (A1) — kart sınırı 5 s

Gecikme = uyarı mesajının Kafka zaman damgası − kaynak ölçümün Kafka zaman damgası (`akis-kontrol-*.json` → `A1`).

**Tablo 8.4 — Uyarı gecikmesi (A1)**

| Deneme | Uyarı / kaynaktaki anomali | p50 | p95 | p99 | max | > 5 s | İlk 30 s hariç p99 |
|---|---|---|---|---|---|---|---|
| İlk sürüm: uyarı → **Delta** (40 s'lik deneme) | 211 / — | 7,0 s | — | 15,6 s | 15,6 s | — | — |
| `kart`: uyarı → Kafka, 4 sorgu birlikte | 1.606 / 1.606 | 1,88 s | 4,68 s | **8,72 s** | 12,7 s | 60 (%3,7) | 5,06 s |
| `gec03`: aynısı, geç oranı 0,3 | 1.467 / 1.467 | 1,88 s | 5,06 s | 9,63 s | 11,7 s | 90 (%6,1) | 5,85 s |
| `hafif`: yalnızca uyarı + susan | 1.646 / 1.646 | 1,73 s | 4,76 s | 7,51 s | 10,7 s | 65 (%3,9) | 5,83 s |
| **`durumsuz`**: tekrar ayıklama akışta değil, tüketicide | 1.639 mesaj, 1.635 tekil / 1.635 | **1,03 s** | 2,13 s | 7,14 s | 10,1 s | 37 (%2,3), **hepsi ilk dakikada** | **2,72 s** (max 2,94 s) |

- **Hiçbir anomali kaçmadı, hiçbir uyarı iki kez çıkmadı** (kesintisiz çalıştırmalarda uyarı = kaynaktaki tekil anomali).
- **Delta → Kafka:** ilk sürüm uyarıyı Delta'ya yazıyordu; her 2 s'lik yığında commit ~2 s sürdü, p99 15,6 s. Uyarıyı hızlı kanala, Kafka'ya aldık.
- **Sebep işlemci değil:** `hafif`'te sayım sorgularını kaldırdık, ilk 30 s hariç p99 değişmedi (5,83 s); uyarı yığını tek başına ~2,1 s sürüyordu.
- **Sebep durum deposu:** tekrar ayıklama her yığında durumunu checkpoint'e (S3) yazıyordu. Onu akıştan çıkarıp idempotent MongoDB tüketicisine (`_id = uyari_id`) bırakınca yığın 2,1 → **0,62 s**, ısınmadan sonra **p99 2,72 s, en kötü 2,94 s**. Bedel: Kafka'da 4 tekrar mesaj (1.639 ↔ 1.635), tüketici tek belgeye indiriyor.
- **Karar:** uyarı yolu durumsuz (`--uyari-durumsuz`). 5 s sınırı **ısınmadan sonra tutuluyor**; ilk dakikada 37 uyarı 5 s'yi aştı (en kötü 10,1 s). Sürekli çalışan işte bu yalnızca yeniden başlatmalarda görülür.

### 8.5 Yeniden başlatma deneyi ve teslim garantisi

`analiz/akis_yeniden.sh`: üretici 300 s gönderirken akış işi **120. saniyede SIGINT** ile durduruldu, 45 s kapalı kaldı ve **aynı checkpoint ile** yeniden başlatıldı (uyarı sorgusunun ilk sürümüyle; `akis-kontrol-yeniden.json`).

**Tablo 8.5 — Yeniden başlatma deneyi: teslim garantisi**

| Çıktı | Gönderilen / gerçek | Akışın sonucu | Kayıp | Çift | Garanti |
|---|---|---|---|---|---|
| Sayım (30 dk), Delta MERGE | 59.024 tekil olay | **59.024**; 3.351 grubun hepsi birebir | **0** | **0** | **tam bir kez** |
| Uyarı konusu (Kafka) | 1.569 tekil anomali | 1.573 mesaj, 1.569 tekil | 0 | **4 mesaj** | **en az bir kez** |
| MongoDB `uyarilar` (`_id = uyari_id`) | 1.569 | **1.569 belge**; konu ikinci kez okununca da 1.569 | 0 | 0 | tam bir kez (uçtan uca) |
| Uyarı gecikmesi | — | kapalıyken gelen anomaliler 60 s'ye kadar gecikti (p99 60,5 s, max 63,6 s) | | | |

- **Kayıp yok:** Spark ofseti **önce** checkpoint'e, sonucu sonra yazar; yeniden başlayınca tamamlanmamış yığını aynı ofsetlerle yeniden işler. Kapalıyken Kafka'da bekleyen 45 s'lik veri 6.465 olay/s ile eridi.
- **Sayımda çift yok:** yeniden işlenen yığın `MERGE` ile grubun güncel toplamını yazar. Checkpoint + idempotent yazma = **tam bir kez**.
- **Uyarıda çift var:** Spark'ın Kafka'ya yazması işlemsel değil (4 mesaj). Tüketici `uyari_id` ile `replace_one(upsert)` yazıyor: 1.573 mesaj → 1.569 belge, uçtan uca tam bir kez. Kayıp sınırı yüzünden "en fazla bir kez" yetmezdi; en az bir kezin tekrarını ayıklayabildiğimiz için onu seçtik.
- **A2'nin zayıflığı:** "son görülme" sürücü belleğinde, checkpoint'te değil; yeniden başlatmada sıfırlanır ve yanlış alarm üretebilir (8.6).

### 8.6 Susan sensör (A2)

Kural: bir sensörden **olay saatiyle 15 s** zamanında ölçüm gelmezse "sustu". Her sensör saniyede ~1 ölçüm gönderiyor; beş çalıştırmada (295.244 ölçüm) zamanında ölçümler arasında 15 s'yi aşan boşluk yalnızca 8 kez görüldü. Gelmeyen veriyi görmek beklemek gerektirdiği için 5 s sınırı bu soruda **tutulamaz**: tespit son ölçümden **16,6–17,6 s** sonra.

İlk kuralla üç çalıştırmada 7 gerçek sessizliğin 6'sı yakalandı, 1'i kaçtı, **4 yanlış alarm** çıktı (Ek C, Tablo C.4). Hepsi aynı hatadan: sensörün iş başladıktan sonraki ilk ölçümü **geç gelmiş** bir olaydı (ör. `sensor-152`, olay zamanı 28 dk önce) ve dedektör onu "28 dakikadır susuyor" sandı. Düzeltme: son görülme yalnızca zamanında gelen (varış − olay zamanı ≤ 1 s) ölçümlerle güncelleniyor. Düzeltilmiş kuralla iki çalıştırmada 1 gerçek sessizlik, 1 doğru tespit, 0 yanlış alarm; örneklem küçük.

---

## 9. Servis deposu ve arama / pano

### 9.1 Servis deposu (Z6)

Kim soruyor: bakım ekibinin panosu ve uyarı ekranı; analist soruları Delta tablolarına gider. Sınır **p99 ≤ 50 ms**; sıklıklar tasarım varsayımı (tam tablo: Ek C, Tablo C.19).

**Tablo 9.1 — Servis deposu erişim desenleri**

| # | Sorgu | Sıklık (varsayım) | Anahtar / dizin |
|---|---|---|---|
| P1 | Sensör kartı: model, bölge, kayıp ve anomali oranı, günlük sayım | dakikada onlarca | `_id = sensor_id` |
| P2 | Bir sensörün son 48 saatlik saatlik seyri | P1 ile birlikte | `_id = "sensor_id\|tarih"` aralığı |
| P3 | En riskli 20 sensör | dakikada bir | dizin `saglik.kayip_orani`, `saglik.anomali_orani` |
| P4 | Bir bölgenin 24 saatlik sıcaklık profili (T1) | pano yenilemesi | `_id = bolge` |
| P5 | Son 15 dakikanın anomali uyarıları (A1) | saniyede bir | dizin `olay_zamani`, `(sensor_id, olay_zamani)` |

**Seçim: MongoDB.** Bütün desenler anahtarla tek belge ya da kısa aralık okuyor; join, serbest metin ya da çok satırlı işlem yok. Bu desenleri ilişkisel bir depo da (ör. PostgreSQL, `(sensor_id, tarih)` birincil anahtarıyla) karşılardı; MongoDB'yi seçtiren zorunluluk değil uygunluk: kitte hazır ve gün kovası ile gömülü günlük özet belge modeline doğrudan oturuyor. Depoya giden veri ölçüm hızıyla değil *sensör × gün* ile büyüyor → Cassandra'nın yazma avantajı kullanılmaz. Veri gölünden doğrudan okumak sınırda: aynı P2 sorusu S3'teki Parquet'ten DuckDB ile **p99 37,5 ms** (0,47 MB'lık tek dosyada bile sınırın dörtte üçü); MongoDB'de 0,58 ms.

**Tablo 9.2 — MongoDB veri modeli** (`analiz/servis_yukle.py`, `kanit/servis-yukle.json`)

| Koleksiyon | Belge | Ort. boyut | Model |
|---|---|---|---|
| `sensorler` | 200 | 957 B | `_id = sensor_id`; katalog + T2 sağlık satırı + günlük özet **gömülü** |
| `saatlik` | 3.000 (200 sensör × 15 gün¹) | 2.395 B | **Kova deseni:** sensör başına günde bir belge, 24 saat gömülü; `_id = "sensor-018\|2026-11-20"` |
| `bolge_profil` | 7 | 1.923 B | `_id = bolge`, 24 saat gömülü |
| `uyarilar` | 1.730 (deneylerin sonunda) | — | `_id = uyari_id` (8.5) |

¹ Ham veri 14 UTC günü; Türkiye saatine çevrilince 15 takvim gününe yayılıyor.

Günlük özet gömülü, çünkü hep sensörle birlikte okunuyor ve sınırlı (en çok 30 eleman). Saatlik veri ayrı koleksiyonda gün kovası: gömülseydi 720 elemanlı, sürekli büyüyen bir dizi olurdu; kova ile 3 milyon ölçüm → 3.000 belge. `"sensor_id|tarih"` sözlük sırası takvim sırasıyla aynı olduğu için "bir sensörün tarih aralığı" ek dizinsiz `_id` aralık taraması (taranan belge 2).

**Ölçüm** (`analiz/servis_olcum.py`, `kanit/servis-olcum.json`): araclar kapsayıcısından, her desen 200 ısınma + 3 tur × 2.000 rastgele parametreli sorgu (turlar: Ek C, Tablo C.20).

**Tablo 9.3 — Servis sorgu gecikmeleri**

| Desen | p50 (ms) | p99 (ms), 3 tur ort. | Plan (explain) | Taranan → dönen belge |
|---|---|---|---|---|
| P1 sensör kartı | 0,34 | **0,51** | `IDHACK` | 1 → 1 |
| P2 48 saat, `_id` aralığı | 0,40 | **0,58** | `FETCH ← IXSCAN` | 2 → 2 |
| P2 aynı soru, dizinsiz alan filtresi | 1,07 | 1,56 | `COLLSCAN` | 3.000 → 2 |
| P3 riskli 20 sensör | 0,43 | **0,69** | `LIMIT ← FETCH ← IXSCAN` | 20 → 20 |
| P4 bölge profili | 0,35 | **0,50** | `IDHACK` | 1 → 1 |
| P5 son 15 dk uyarılar (1.606 belge, akış deneyi çalışırken) | 0,46–0,77 | **5,98** | `FETCH ← IXSCAN` | 1.600 → 1.600 |

Bu ölçekte P1–P4 sınırın ~70–100 katı, P5 ~8 katı altında: **küçük veride anahtar tasarımının farkı görünmüyor.** Sınamak için `saatlik`'i 20 katına çıkardık (gerçek belgeler kopyalandı, değer uydurulmadı; 60.000 belge = 10 kat sensörün 30 günü): dizinli sorgu p99 0,57 ms, dizinsiz (`COLLSCAN`) **28,8 ms**, 20 kat belgede 18 kat yavaş, sınırın yarısını aştı (Ek C, Tablo C.3).

**Shard anahtarı (seçseydik):** `saatlik` için `{sensor_id: 1, tarih: 1}`: P2 tek shard'a gider. `bolge` olmaz (7 değer, 6.1'de 3,43). Monoton anahtar (`olay_zamani`, `tarih`) her yeni yazmayı son parçaya yığar (sıcak shard); `uyarilar` için `{sensor_id: "hashed"}` ya da `{sensor_id: 1, olay_zamani: 1}`.

### 9.2 Pano (Z9 — Şablon 3'te pano)

**Araç: Python** (MongoDB + Delta okuyan toplayıcı, matplotlib çizici). Kibana yalnızca Elasticsearch'ü gösterir: uyarıları üçüncü bir depoya yazmak, ikinci bir idempotent tüketici ve 16 GB'lık makinede Spark'ın yanında birkaç GB bellek demekti. Panonun soruları zaten 9.1'deki desenler (P3, P4, P5); veri tek yerde kalıyor. Grafana kitte yok.

**Nasıl çalışıyor** (`analiz/pano_deney.sh`; veri yolu Ek C, Şekil C.2; paneller Ek C, Tablo C.21): toplayıcı (`pano_topla.py`, araclar kapsayıcısı) 5 s'de bir MongoDB'yi ve Delta susan tablosunu okuyup `veri.json`'a yazar (`os.replace` ile atomik); çizici (`pano_ciz.py`) hiçbir sayı hesaplamaz, yalnız çizer. Delta tablosu DuckDB ile yalnızca `_delta_log`'daki commit'li dosyalardan okunuyor: 5.3'teki 11 yetim dosya gibi yarım yazmalar panoya girmez.

**Tablo 9.4 — Pano ölçümleri** (canlı deney `pano`, 2026-12-04, 200 olay/s × 300 s; tam hâli Ek C, Tablo C.22)

| Ölçüm | Sonuç | Kaynak |
|---|---|---|
| Yenileme aralığı | 79 tur, ardışık iki tur arası her seferinde 5,0 s | `kanit/pano/izlem.jsonl` |
| Bir turda bütün panelin verisi | p50 23,8 ms · p95 43,6 ms · en çok 101,8 ms | aynı |
| Uyarının panoya gelişi (Kafka girişi → MongoDB) | 161 uyarı: p50 1,03 s · p99 10,34 s. İlk 30 s'den sonra 134 uyarı: p99 3,89 s, en çok 4,01 s, 5 s üstü 0 | `kanit/pano/uyari-varis.csv` |
| Doğruluk | 161 anomalinin 161'i uyarıldı; MongoDB 1.569 + 161 = 1.730 belge; A2 1 / 1, yanlış alarm 0; 59.025 tekil olayın hepsi sayıldı | `kanit/akis-kontrol-pano.json` |

Kartın 5 s'si **uyarı kanalı** için karşılanıyor (8.4); pano onu 5 s'de bir okuduğu için uyarı ekranda en geç ~9 s içinde görünür. Ekranda da 5 s istenirse yenileme 1 s'ye inebilir (bir tur ~24 ms).

**Panodan okunan (Şekil 9.1, 19:47:41):** o an susan tek sensör `sensor-171` (161 s'dir sessiz). Aynı sensör toplu sağlık panelinde de var: 14 günde beklenen ölçümün %8,7'si eksik, kayıp sıralamasında 10. Canlı ve toplu görünüm aynı sensörü gösteriyor. 19:34 ve 19:38'deki tek çubuklar, akış 19:44'te başladığı hâlde, **geç gelen** olaylar: pano onları olay zamanına koyuyor.

![Şekil 9.1 — Canlı pano, akış başladıktan ~3 dk sonra](../kanit/pano-ekran.png)

**Şekil 9.1 — Canlı pano, akış başladıktan ~3 dk sonra** (`kanit/pano-ekran.png`; dakikada bir anlık görüntü `kanit/pano/anlik-*.png`).

**Sınırlar:** pano bir resim, tıklayıp süzme yok (P1 hazır, web arayüzü gerekirdi); toplayıcı durursa son resim kalır ama başlıktaki "Yenilendi" saati eskir; A2 durumu akış işi yeniden başlayınca sıfırlanır (8.5).

---

## 10. Veri kalitesi ve bulgular

### 10.1 KVKK notu

**Kişisel veri yok — varsaymadık, taradık.** Ham verinin tamamında (DuckDB, 3.000.000 satır, 1,3 s; `kanit/kvkk-alan-taramasi.json`) yalnızca altı alan adı geçiyor (`olay_zamani`, `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim`); IP adresi ya da e-posta desenine uyan satır **0**; konum yalnızca yedi bölge adı; `sensorler.csv`'de sensörü kişiye bağlayan sütun yok. Bu yüzden maskeleme ya da takma ad uygulamadık.

Sonuç sensörün nereye takıldığına bağlı: bir eve, bir çalışana ya da bir araca takılsaydı `sensor_id` dolaylı olarak kişiyi, ölçüm deseni de onun evde olup olmadığını gösterirdi. O zaman eşlemeyi erişimi kısıtlı ayrı bir tabloda tutar, analizde ve panoda anahtarlı hash ile takma kimlik kullanır, `bolge`'den ince konum saklamazdık.

**Eksiğimiz: saklama süresi.** Kart 30 gün diyor; Kafka konu verisini 168 saatte siliyor, ama **S3 ham verisi ve Delta tabloları için silme kuralı kurmadık.** Delta'da `DELETE` tek başına yetmez: eski sürümler zaman yolculuğuyla okunur kalır (5.3). Doğrusu günlük bir iş: `DELETE WHERE tarih < bugün − 30` + `VACUUM`, S3'te 30 günlük yaşam döngüsü kuralı.

### 10.2 Kirli veri

Kusurlar iki kez sayıldı: akış örneği (Kafka, 300 s, 59.138 mesaj, `kanit/kesif-akis.json`) ve toplu ham veri (3.000.000 satır, `kanit/bicim-olcum.json`). Toplu üretimin günlüğündeki "5.912 tekrar" bizim sayımımızla birebir tutuyor. Akış örneğindeki sayılar ve gerekçeler: Ek C, Tablo C.23.

**Tablo 10.1 — Kirli veri: kusur, sayı, yapılan**

| Kusur | Toplu ham veri | Toplu hatta | Akış hattında |
|---|---|---|---|
| `sensor_id` boş | 1.201 (%0,04) | **Karantina** (`islenmis/iot_karantina`): satır hiçbir sensöre bağlanamaz, kaynağı incelenebilsin | Kendi grubunda sayılır; A2 atlar |
| `bolge` boş | 1.241 | **Düzeltme:** 1.239 satır katalogdan, `bolge_duzeltildi = true` | Düzeltilmiyor, pano "(boş)" gösterir |
| Ölçüm alanı boş | 3.564 | **Tutma:** 3.560 satır `null` kalır; atmak sensörü "kayıpçı" gösterirdi, uydurma değer yok | Sayılır; `titresim` boşsa uyarı yok |
| Bayt bayt tekrar | 5.912 (%0,197) | Tam satır tekilleştirme: 5.909 atıldı (3'ü karantinada) | `dropDuplicatesWithinWatermark`; uyarıda MongoDB upsert |
| Geç olay (> 1 s) | — (akışta %4,89) | Sorun değil: olay tarihinin dosyasına yazılıyor | Watermark 30 dk: 0 kayıp (8.3) |
| Çarpık anahtar | — | Bölge sorgusunda `bolge + saat` (6.1) | Kafka `sensor_id`, en dolu ÷ ort 1,19–1,23 |

Temizlemenin sonucu (`kanit/toplu-temizleme.json`): 3.000.000 → karantina 1.201 → tekrar 5.909 → **2.992.890 temiz satır**.

**Anomali eşiği veriden:** `titresim` normalde 0–0,5, anomalide 1,5–4,0, arası boş (`kanit/kesif-toplu.json`); eşik boşluğun ortası **1,0**. Sıcaklıkta sensörün medyanından 10 °C'den büyük 12.160 sapmanın 12.155'i titreşim anomalisiyle birlikte geliyor: ikinci bir anomali tanımına gerek yok.

**Veri kaybı tanımı veriden:** "beklenen" = o günün sensör medyanı (1.083); üretim hızı değişse de çalışır. Tanım gereği sensörlerin yarısı medyanın üstünde, yani oran negatif çıkabilir (200 sensörün 123'ünde, en düşük −%2,71). Bu ±%3'lük bant gürültü; kayıp sayılan iki grup: ~%8 (10 sensör) ve ~%39 (6 sensör). Bu **sensörün** göndermediği ölçüm; kartın %0,1'i **hattın** kaybı (8.3'te 0).

### 10.3 Grafikler

Grafikler `analiz/grafikler.py` ile Spark'ın yazdığı `kanit/sonuc/*.csv`'lerden çiziliyor; sayılar grafikte yeniden hesaplanmıyor.

![Şekil 10.1](../kanit/grafik-t1-bolge-saat.png)

**Şekil 10.1 — T1.** **Bulgu:** Bütün bölgelerde sıcaklık en düşük Türkiye saatiyle 03:00'te; en yüksek altı bölgede 15:00'te (Güneydoğu'da 14–16 arası düz). Günlük salınım her bölgede ~8 °C (7,99–8,03). Bölgelerin sırası 24 saatin hiçbirinde değişmiyor: en sıcak Güneydoğu 29,8 °C, en soğuk Doğu Anadolu 14,8 °C.

![Şekil 10.2](../kanit/grafik-t2-sensor-saglik.png)

**Şekil 10.2 — T2.** **Bulgu:** Veri kaybı ile anomali farklı sensörlerde toplanıyor. Anomalinin kaynağı TX-200 modelinin tamamı değil, ardışık numaralı 10 sensör: sensor-018 … sensor-027, anomali oranı ortalama %2,39, diğer 190 sensörün (%0,30) 7,9 katı. Model ortalamasına bakılsaydı "TX-200 arızalı" sonucu çıkardı (TX-200 %1,14, diğerleri ~%0,3); oysa diğer 15 TX-200 normal (%0,31). Sorun **bir üretim partisinde**, modelde değil. Kaybın kaynağı ise modelleri karışık 6 sensör (kayıp %37,6–39,6). Kurulum yılının belirgin etkisi görülmedi.

**Toplu ve akış yolu aynı sensörleri gösteriyor.** İkinci kayıp grubu (~%8; sensor-019, -038, -057, -076, -095, -114, -133, -152, -171, -190) akışta da çıkıyor: beş akış çalıştırmasının her birinde 60 s'den uzun tek gerçek sessizlik bu gruptandı (`kart` 190, `gec03` 152, `yeniden` 019, `durumsuz` 076, `pano` 171), iki kırılma deneyinde de (152, 133). Toplu kayıp ile canlıdaki uzun susma büyük olasılıkla aynı arızanın iki görünümü; sessizlik sürelerini toplu veride ayrıca ölçmedik.

Ek grafikler Ek C'de: model × saat anomali (Şekil C.3) ve dakika başına akış sayımı (Şekil C.4: 2 dk watermark akış başlamadan önceki geç olayların ~%91'ini kaybetti).

---

## 11. Bu sistem nerede kırılır?

**Tablo 11.1 — Kırılma noktaları** (tarihler ve kanıt dosyalarıyla tam hâli: Ek C, Tablo C.24)

| Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? |
|---|---|---|---|
| Spark sürücü belleği (1 GB) — *yaşandı* | 3 M satırın ham metnini `.cache()` + `distinct()` | `OutOfMemoryError: Java heap space` (`bicim-olcum-oom.log`) | Tekrarı 8 baytlık hash üzerinden saydık → geçti. Kümede bellek ve bölüm sayısı veriye göre |
| S3 sağlık denetimi — *yaşandı* | Kapsayıcıda `localhost` → `::1`, SeaweedFS yalnızca `127.0.0.1` dinliyor | s3 "unhealthy", Spark ve araçlar başlamıyor | Denetimi `127.0.0.1`'e çevirdik (README) |
| Çıplak Parquet'e `overwrite` — *ölçüldü* | Gece işi yazarken kesilir | `UNABLE_TO_INFER_SCHEMA`; 3.000.000 → 0 satır | Tablo biçimi: Delta aynı kesmede eski sürümde kaldı (5.3) |
| Kısa watermark — *ölçüldü* | Geç veri oranı artar ya da watermark kısaltılır | Hata yok, sayım **sessizce** eksik: 2 dk'da %4,4 / %26 | Watermark en geç gelişe göre (30 dk); `numRowsDroppedByWatermark` > 0 ise uyar |
| Akış işinin yeniden başlaması — *ölçüldü* | Düğüm çökmesi, sürüm yükseltme, Ctrl+C | Kesinti kadar gecikme (p99 60,5 s); 4 tekrar uyarı; A2 sıfırlanır | Checkpoint + idempotent yazma (0 kayıp, 0 çift); A2 durumunu checkpoint'e taşımak |
| Dizinsiz servis sorgusu — *ölçüldü* | Panoya yeni soru eklenir, dizini unutulur | 3.000 belgede görünmez (1,6 ms); 60.000'de p99 28,8 ms, `COLLSCAN` | Her desene dizin; `explain()` ile `IXSCAN`; > 50 ms için profiler uyarısı |
| **Tek Kafka düğümü — *denendi (11.1)*** | Broker 106 s yanıt vermez | Üretici kaybetmedi; Spark sorguları 58–71 s'de öldü ama **süreç ayakta**; sayımın %71,3'ü, 149 anomalinin 99'u eksik | 3 broker, RF=3. **Uygulandı:** ölü sorguda çıkış kodu 3 + `gozetmen.sh` → en geç uyarı 350 → 112 s |
| Üretici tamponu — *kodda görüldü* | Kafka `message.timeout.ms`'den (300 s [3]) uzun kapalı ya da üretici kapanırken `flush(10)` yetmez | Mesajlar **sessizce** düşer; "✓ toplam N olay" `produce()` sayısı, Kafka'nın onayı değil | `on_delivery` ile hata sayacı, kapanışta tam `flush`, uzun kesintide yerel tampon |
| Servise yükleme atomik değil — *kodda görüldü* | Gece yüklemesi ortasında kesinti | `drop()` ile `insert_many` arasında pano boş ya da yarım, hata yok | Yeni koleksiyona yaz + `renameCollection(dropTarget=true)`; yükleme sonrası sayım kontrolü |

### 11.1 Denenen kırılma: akış çalışırken Kafka durur

**Ne yaptık** (`analiz/kirilma.sh kirilma 300 90 90`, 2026-12-04): yeni konu `sensorler-kirilma` (6 bölüm); üretici 200 olay/s × 300 s; `akis_is.py` (8.4'teki son ayar) çalışırken 90. saniyede `docker compose stop kafka`, 90 s sonra `start`. Kafka **106 s** yanıt vermedi. İş bitince sonucu Kafka'daki gerçekle karşılaştırdık (kontrol 1); sonra bir operatörün yapacağını yapıp işi **aynı checkpoint ile** elle yeniden başlattık (kontrol 2).

**Tablo 11.2 — Kırılma deneyi (a): yeniden başlatmadan önce ve sonra**

| | Kesintiden sonra, yeniden başlatmadan (kontrol 1) | Aynı checkpoint ile yeniden başlatınca (kontrol 2) |
|---|---|---|
| Kafka'daki tekil olay ↔ üreticinin gönderdiği | 59.045 ↔ 59.045: **üretici bir olay bile kaybetmedi** (124 tekrar mesaj, kartın tekrar kusuru) | aynı |
| 30 dk sayım | 16.932 / 59.045 sayıldı: **%71,3 eksik**; 2.603 (pencere, sensör) grubu eksik | **59.045 / 59.045**; fazla ve eksik grup 0 / 0 |
| Uyarı (A1) | 149 anomaliden **99'u uyarısız**; uyarılan 50'nin hepsi kesintiden önceki 90 s'den | **149 / 149**, 149 mesaj = 149 tekil: yeniden başlatma uyarı tekrarlamadı |
| Uyarı gecikmesi | kesinti öncesi 50 uyarı: p50 1,03 s (ilk 30 s'deki ısınmada 5'i > 5 s, en çok 9,3 s) | etkilenen 99 uyarı: p50 **259,9 s**, en az 147,1 s, en çok **350,1 s**; hepsi > 5 s |
| Susan sensör (A2) | 1 gerçek sessizlik, tespit 0; Kafka'nın susması **yanlış alarm üretmedi** | 1 / 1 doğru tespit, yanlış alarm 0; tespit son ölçümden 171 s sonra |

![Şekil 11.1](../kanit/kirilma-deneyi.png)

**Şekil 11.1 — Kırılma deneyi: uyarı gecikmesi.** Her nokta bir uyarı; x: kaynak mesajın oluşturulduğu an, Kafka'nın durdurulmasından bu yana; y: gecikme. Gri: Kafka kapalı; kırmızı: ilk sorgu ölümünden son yeniden başlatmaya. (a) gözetmensiz, (b) gözetmenli. Kaynak `kanit/kirilma-deneyi{,-gozetmen}-uyarilar.csv`.

**Neye bakınca gördük** (ayrıntı: Ek C.20):

- Üretici her birkaç saniyede `Failed to resolve 'kafka:29092'` yazdı ama durmadı; kaybetmediğini ancak Kafka'daki tekil olay sayısıyla karşılaştırınca bildik.
- Spark günlüğünde Kafka durduktan 58, 62 ve 71 s sonra `susan`, `uyari`, `sayim_30` için `terminated with error` (`TimeoutException: Timeout of 60000ms`).
- **Asıl tehlike: dışarıdan hiçbir şey "hata" demedi.** Süreç çalışmaya devam etti, ilerleme satırı 10 s'de bir yazıldı ama sayılar 17.761'de dondu; iş sonunda "AKIS BITTI" yazıp düzgün bitmiş gibi kapandı. Kafka 106 s kapalıydı, uyarılar 285 s daha gelmedi: gecikmenin büyüğü kesintiden değil, **fark edilmemekten**.
- Checkpoint işini yaptı: yeniden başlatılan iş birikmiş 41.408 satırı işledi; sayımda da uyarıda da çift yok. A2 saat olarak olay zamanını kullandığı için hat susunca 200 sensörün hepsi "sustu" denmedi.

**Düzeltme ve ikinci deney** (`GOZETMEN=1 bash ../analiz/kirilma.sh kirilma2 300 90 90`, aynı senaryo): `akis_is.py` 2 s'de bir sorgulara bakıyor, hata ile biten varsa `SORGU DUSTU` yazıp **3 koduyla** çıkıyor; `analiz/gozetmen.sh` sıfır olmayan çıkışta 10 s bekleyip aynı checkpoint ile yeniden başlatıyor. Elle hiçbir müdahale olmadı (zaman çizelgesi: Ek C, Tablo C.5).

**Tablo 11.3 — Kırılma deneyi: gözetmensiz ve gözetmenli**

| | (a) gözetmensiz, elle yeniden başlatma | (b) gözetmenli |
|---|---|---|
| Sayım / uyarı | 59.045 / 59.045 · 149 / 149 (yeniden başlatmadan sonra) | **58.984 / 58.984 · 166 / 166**; fazla/eksik grup 0, uyarı tekrarı 0 |
| Kafka **kapalıyken** üretilen olayların uyarısı | 53 uyarı: p50 300,0 s, en çok **350,1 s** | 57 uyarı: p50 63,2 s, en çok **112,4 s** |
| Kafka **döndükten sonra** üretilen olayların uyarısı | 46 uyarının 46'sı > 5 s, en çok 246,9 s | 62 uyarının 2'si > 5 s, en çok 9,2 s; Kafka döndükten 3,6 s sonra üretilenler 5 s'nin altında |
| Susan sensör (A2) | 1 / 1, tespit son ölçümden 171 s sonra | 1 / 1, **17,8 s** sonra; yanlış alarm 0 |

Gözetmenle en geç uyarı (112 s) Kafka'nın kapalı kaldığı süreye (106 s) yaklaştı: tek broker'la alt sınır bu, çünkü veri Kafka'ya ulaşmadan işlenemez. Kesintiden sonraki uyarılar hemen 5 s'nin altına döndü. 5 s'yi kesinti **sırasında** da tutmanın tek yolu kesintinin olmaması: 3 broker, RF=3, `min.insync.replicas=2` (kitte ölçülemez). Gözetmen uzun bir kesintide ~30 s'de bir boşuna Spark açıyor (iş #2); gerçek sistemde denemeler arasına artan bekleme koyardık. Ayrıca her sorgunun `lastProgress` yaşını ve tüketici gecikmesini izleyip 30 s'den eski ilerlemede alarm kurar, üreticide "gönderdim" ile "Kafka aldı" sayılarını `on_delivery` ile ayrı tutardık.

---

## 12. Yapay zekâ kullanım beyanı

**Tablo 12.1 — Yapay zekâ kullanımı**

| Araç | Hangi adımda | Ne için | Ne kadarı |
|---|---|---|---|
| Claude Code (Anthropic; masaüstü uygulaması, model Claude Opus 5.5) | Adım 3–16 | **Kod:** `analiz/` ve `kit/is/` altındaki bütün betikler (toplu ve akış işleri, ölçüm ve deney betikleri, pano, grafikler) | Kodun tamamına yakını YZ tarafından yazıldı; grup her adımı onayladı |
| aynı | Adım 3–15 | **Deneylerin yürütülmesi:** komutları YZ grubun bilgisayarında çalıştırdı. Ölçümler gerçek; sonuçlar `kanit/` dosyalarından okundu, elle yazılmadı | Deneylerin tamamı |
| aynı | Adım 4–16 | **Rapor metni:** bölümlerin taslağı, tablolar, şekil açıklamaları | Metnin büyük kısmı YZ taslağı; grup okuyup onayladı |
| aynı | Adım 17 öncesi | **Denetim:** rapordaki her sayının kanıt dosyasıyla karşılaştırılması; bulunan 20 hata düzeltildi | Tamamı |
| Google Antigravity (model Gemini 4 Carbon) | Adım 17 | **Sıfırdan çalıştırma denemesi:** ikinci makinede kurulum, README adımlarının izole klonda yürütülmesi ve doğrulama notu | Deneme komutlarının yürütülmesi ve Adım 17 özeti |

Mimari kararlar (bileşen seçimi, watermark süresi, uyarı yolunun Kafka'ya alınması, gözetmen) YZ'nin önerisi ve grubun onayıyla alındı; gerekçeleri ilgili bölümlerde ölçümleriyle yazılı. **Grup, sunumda her kararı kendisi savunmakla yükümlü olduğunu biliyor.**

**Grubun kendi yaptığı:** YZ ile çalışmayı grup yönetti: hangi adımın yapılacağına, hangi önerinin kabul edileceğine grup karar verdi; YZ'nin önerdiği bir seçenek ölçümle desteklenmeden rapora girmedi. Her üye Bölüm 13'teki kendi bölümlerinin kodunu, deney çıktısını ve kanıt dosyalarını okudu, rapor metnini onayladı ve sunumda o bölümü anlatıyor. Sıfırdan çalıştırma denemesi (Adım 17, `kanit/adim17-yusuf/`): Yusuf Erkan tarafından ikinci bir bilgisayarda (Windows 11, AMD Ryzen 5 7500F 12 mantıksal çekirdek, 15,7 GB RAM; Docker Desktop 29.10.1 / WSL 2, konteyner içi 8,0 GB bellek; Python 3.15.2, matplotlib 3.11.2, pandas 3.1.2) ayrı bir klonda uygulandı (2026-12-10); çekirdek + Spark doğrulaması (129 s, `ortam.txt`), 3 M toplu üretim (37 s, `uretici-toplu.log`), toplu iş (47 s; temizleme + Delta yazımı 29,1 s, `toplu-is.log`), MongoDB servis yükleme ve dizinli sorgu gecikme ölçümü (p99 0,316–0,425 ms, `servis-olcum.json`), 300 s canlı akış deneyi (`kart`: 59.024 / 59.024 tekil olay sayıldı, 30 dk watermark kayıp 0, 2 dk watermark kayıp %4,35, A1 164 / 164 anomali uyarısı, A2 1 / 1 doğru tespit, `akis-kontrol-kart.json`) ve çizim betikleri README adımlarıyla hatasız çalıştı. Tespit edilen iki nokta README'ye eklendi: Windows'ta yalnızca MinGit varsa bash betikleri için tam Git Bash gerektiği ve `uretici.py --toplu` son 14 günü çalıştırıldığı UTC gününden geriye ürettiği için farklı bir takvim gününde temizleme sayılarının birkaç düzine satır oynadığı (ham 3.000.000 → karantina 1.189, tekrar 5.943, temiz 2.992.868, `toplu-temizleme.json`). Bu beyanın doğruluğu Bölüm 13'te üç üyenin onayıyla teyit edilir.

---

## 13. Katkı beyanı

**Tablo 13.1 — Katkı**

| Üye | Birincil sorumluluk | Yaptığı işler | Onay |
|---|---|---|---|
| Muhammed Osman Mert — B241210350 | Mimari ve dayanıklılık (Bölüm 3, 5, 11; Z0, Z2, Z4, Z7, Z11) | Kit kurulumu; omurga şeması ve garanti tablosu; Parquet/zstd ve Delta (sürümler, zaman yolculuğu, atomik yazma deneyi); Kafka kırılma deneyi ve gözetmen. Sunum: omurga, veri akışı, kırılma | Onaylandı — Muhammed Osman Mert (11.12.2026) |
| Yusuf Erkan — G221210083 | Akış hattı (Bölüm 4, 6, 8; Z1, Z3, Z8) | Veri keşfi ve ölçek hesabı; bölüm anahtarı, sıcak nokta, tekrar ayıklama anahtarı, PACELC; Kafka konu tasarımı, watermark deneyi, uyarı yolunun Kafka'ya alınması, yeniden başlatma, susan sensör; Adım 17 sıfırdan çalıştırma doğrulaması. Sunum: iki karar | Onaylandı — Yusuf Erkan (10.12.2026) |
| Recep Demirel — B231210023 | Toplu hat, servis ve bulgular (Bölüm 7, 9, 10; Z5, Z6, Z9, Z10) | Toplu iş (temizleme, karantina, join kararı, `explain`, Spark UI); MongoDB servis deposu ve ölçümü; pano; KVKK, kirli veri, grafikler ve bulgular. Sunum: canlı pano, bulgu | Onaylandı — Recep Demirel (11.12.2026) |

Ortak: rapor ve README'nin okunması, sunum provası, teslim kontrolü (Adım 17–18). YZ kullanımı Bölüm 12'de.

---

## Kaynakça

1. BSM 461 Büyük Veriye Giriş, Hafta 1 Ders Notu (H1), §7 "Tek makine 2026'da nereye kadar gider?" eşik tablosu. — Bölüm 4.
2. BSM 461 Dönem Projesi Yönergesi, 2026-2027 Güz. — bütün rapor.
3. librdkafka, *Configuration properties* (`message.timeout.ms` varsayılanı 300.000 ms). https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md — Bölüm 3.2, 11.
4. Delta Lake, *Remove files no longer referenced by a Delta table (VACUUM)*; varsayılan saklama 7 gün. https://docs.delta.io/latest/delta-utility.html — Bölüm 5.2, 5.3.
5. Amazon S3 API Reference, *ListObjectsV2* (istek başına en çok 1.000 anahtar). https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html — Bölüm 5.2.
6. Apache Spark 3.5.3, *Structured Streaming Programming Guide* (watermark, `dropDuplicatesWithinWatermark`, çıktı kipleri). https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html — Bölüm 8.

Yazılımların sürümleri: `kanit/surumler.txt` (Bölüm 3.1).

## Ekler

### Ek A — Ortam kanıtı

`kit/` içinde `dogrula.py` ve `dogrula_spark.py` çıktısı (2026-12-02; metin hâli `kanit/ortam.txt`): çekirdek kit ve Spark tarafının bütün denetimleri geçti (Kafka yaz/oku, S3 kovaları, DuckDB s3://, Spark → S3 Parquet, Delta 4 sürüm + zaman yolculuğu, Spark → Kafka). Elasticsearch kullanılmadığı için kapalı; MongoDB doğrulama anında kapalıydı, sonra `--profile servis` ile açıldı (Bölüm 9.1).

**Ölçüm makinesi** (bütün süreler): AMD Ryzen 5 7640HS, 12 mantıksal çekirdek, 16 GB RAM, NVMe SSD; Windows 11, Docker Desktop / WSL 2, Docker'a 12 çekirdek ve ~8 GB bellek (`kanit/surumler.txt`: 7.959.949.312 B). Adım 17'deki ikinci makine Bölüm 12'de.

![Şekil A.1 — Ortam doğrulama çıktısı](../kanit/ortam.png)

**Şekil A.1 — Ortam doğrulama çıktısı** (`kanit/ortam.png`)

### Ek B — Veri sözlüğü

**Tablo B.1 — Veri sözlüğü**

| Alan | Tip | Anlamı | Örnek değer |
|---|---|---|---|
| olay_zamani | string (ISO-8601, UTC, ms) | Ölçümün sensörde alındığı an (olay zamanı). Kafka zaman damgası ise gönderim anıdır; ikisi arasındaki fark geç veriyi verir | `2026-12-04T12:06:57.765Z` |
| sensor_id | string | Sensör kimliği, 200 farklı değer; Kafka mesaj anahtarı | `sensor-079` |
| bolge | string | Sensörün bulunduğu coğrafi bölge, 7 farklı değer | `Akdeniz` |
| sicaklik | double (°C) | Sıcaklık ölçümü | `30.23` |
| nem | double (%) | Bağıl nem | `47.6` |
| titresim | double (birim yok, g benzeri) | Titreşim genliği | `0.237` |
| *(boyut)* sensor_id | string | Birleştirme anahtarı | `sensor-001` |
| *(boyut)* bolge | string | Kataloğa göre bölge; olayda `bolge` boşsa buradan düzeltilir (10.2) | `Ege` |
| *(boyut)* model | string | Sensör modeli, 5 değer: KM-5 40, SN-10 47, SN-12 46, TX-100 42, TX-200 25 sensör | `SN-10` |
| *(boyut)* kurulum_yili | int | Sensörün kurulduğu yıl | `2020` |

Kaynak: olay alanları `kanit/ornek-olaylar.jsonl` (Kafka `sensorler` konusundan ilk 20 olay); mesaj boyutu ortalama 142,6 B, medyan 143 B, en fazla 147 B (`kanit/kesif-akis.json`). Boyut tablosu `s3://ham/boyut/iot/sensorler.csv`, 200 satır (`kanit/ek-kanit.json` → `boyut_sensorler_csv`).

### Ek C — Ek ölçümler ve ayrıntılar

Gövdede sonucu verilen ölçümlerin ayrıntılı tabloları ve ek grafikler. Her biri gövdedeki bölümüne atıfla.

#### Ek C.1 Toplu işin akışı (7.1)

**Şekil C.1 — Toplu işin akışı (`kit/is/toplu_is.py`)**

```
s3a://ham/iot/*.jsonl (14 dosya, 3.000.000 satır)
  │  şemalı okuma (6 alan) — şema çıkarımı yok
  ▼
temizleme ──► sensor_id yok ─────────────────────► s3a://islenmis/iot_karantina (1.201)
  │  tam satır tekilleştirme (6 alan)                tekrar atılan 5.909
  │  bolge boşsa sensorler.csv'den doldur            1.239 satır, bayrak: bolge_duzeltildi
  │  tarih, tr_saat (Europe/Istanbul), anomali = titresim > 1,0
  ▼
Delta s3a://tablolar/iot_olcum  (partitionBy tarih, zstd)   2.992.890 satır
  ├─► T1: groupBy(bolge, tr_saat)                          → iot_t1_bolge_saat
  └─► T2: ⋈ sensorler.csv (model, kurulum_yili)
          → sensör-gün sayımı → günün medyanı ⋈ tarih
          → kayıp = 1 − Σ sayım ÷ Σ medyan, anomali oranı  → iot_t2_sensor_saglik
```

#### Ek C.2 Bileşenler ve sürümleri (3.1)

**Tablo C.1 — Bileşenler ve sürümleri**

| Kutu | Bileşen | Sürüm (`kanit/surumler.txt`) | Bölüm |
|---|---|---|---|
| Olay kaynağı | kit `uretici.py --sablon iot --grup B231210023` (200 sensör); Kafka istemcisi confluent_kafka / librdkafka; S3 istemcisi boto3 | Python 3.12.16 · confluent_kafka 2.6.1 / librdkafka 2.6.1 (`bsm461-araclar:2` imajı) | 4, 8.1 |
| Toplama / kuyruk | Apache Kafka, KRaft (`process.roles=broker,controller`), 1 düğüm | 4.0.0 (`apache/kafka:4.0.0`) | 6.1, 8.1 |
| Ham depolama | SeaweedFS, S3 uyumlu, tek düğüm | 4.48 (`weed version 30GB 4.48 530be3e37`) | 5.2 |
| Tablo biçimi | Delta Lake (`delta-spark_2.12`) | 3.2.1 | 5.3 |
| Toplu işleme | Apache Spark (Scala 2.12.18, OpenJDK 17.0.12), `local[*]`, sürücü 1 GB, `shuffle.partitions=8`; hadoop-aws 3.3.4 | 3.5.3 | 7 |
| Akış işleme | Spark Structured Streaming + `spark-sql-kafka-0-10_2.12`; `analiz/gozetmen.sh` (yeniden başlatıcı) | 3.5.3 | 8, 11.1 |
| Uyarı tüketicisi | `analiz/uyari_tuketici.py` (Kafka → MongoDB, `replace_one(upsert)`) | confluent_kafka 2.6.1 · pymongo 4.10.1 | 8.5, 9.2 |
| Servis deposu | MongoDB, tek düğüm (replika kümesi yok), FCV 7.0 | 7.0.48 (`mongo:7.0` imajı) | 9.1 |
| Servise yükleme | `servis_hazirla.py` (Spark) + `servis_yukle.py` (DuckDB + pymongo) | DuckDB 1.1.3 · pymongo 4.10.1 · pandas 2.2.3 · pyarrow 18.0.0 | 9.1 |
| Sunum | Python pano: `pano_topla.py` (konteynerde) + `pano_ciz.py` (ana makinede) | pymongo 4.10.1 · DuckDB 1.1.3 · matplotlib 3.10.6 (Python 3.13.9) | 9.2 |

#### Ek C.3 Bölge sorgusunun süresi: önce / sonra (6.1)

**Tablo C.2 — Bölge sorgusunun süresi: önce / sonra**

| Deneme | Süre (s): 1 / 2 / 3 / 4 / 5 | Ortalama | Boş görev | Görev başına kayıt (en çok) | Görev süresi medyan → en yavaş (ms) |
|---|---|---|---|---|---|
| Önce: `bolge` | 0,481 / 0,432 / 0,433 / 0,401 / 0,373 | **0,424 s** | 4 / 8 | 1.284.185 (ort. 3,43 katı) | 96 → 349 |
| Sonra: `bolge + tr_saat` | 0,232 / 0,272 / 0,166 / 0,172 / 0,179 | **0,204 s** | 0 / 8 | 458.610 (ort. 1,23 katı) | 127 → 157 |

Önce düzeninde 8 görevden 4'ü boş: temizlikten sonra `bolge`'nin `null` değeri kalmadığı için boş bölüm sayısı 3'ten 4'e çıktı. En dolu görev satırların %43'ünü tek başına işliyor ve aşama onu bekliyor. Bileşik anahtarla en yavaş görev 349 ms'den 157 ms'ye, sorgu süresi **%52** azaldı. Tekrarların aralıkları çakışmıyor (0,373–0,481 ↔ 0,166–0,272). Kayıt dağılımı oranları (3,43 → 1,23) Adım 7'deki satır sayımıyla birebir aynı çıktı.

#### Ek C.4 60.000 belgede dizin karşılaştırması (9.1)

**Tablo C.3 — 60.000 belgede dizin karşılaştırması**

| 60.000 belgede P2 | Sorgu sayısı | p50 (ms) | p99 (ms) | Plan | Taranan belge |
|---|---|---|---|---|---|
| `_id` aralığı | 2.000 | 0,41 | **0,57** | `FETCH` (`_id` dizini) | 2 |
| Alan filtresi, dizin yok | 200 | 18,5 | **28,8** | `COLLSCAN` | 60.000 |
| Alan filtresi + bileşik dizin `(sensor_id, tarih)` | 2.000 | 0,39 | **0,57** | `FETCH` (bileşik dizin) | 2 |

Dizinsiz sorgu belge sayısıyla doğrusal büyüyor: 20 kat belgede 18 kat yavaşladı (1,56 → 28,8 ms) ve 10× ölçekte bile sınırın yarısını aştı. Doğrusal giderse 100× ölçekte (600.000 belge) ~290 ms olur. Bu ölçülmedi, tahmin; sınırı aşar. Anahtarla ya da bileşik dizinle okumada ise süre belge sayısından bağımsız (0,58 → 0,57 ms). **Sonuç:** p99 ≤ 50 ms'yi ölçeğe karşı koruyan şey depo seçimi değil, **her desenin bir anahtar ya da dizinle karşılanması**.

#### Ek C.5 Panonun veri yolu (9.2)

**Şekil C.2 — Panonun veri yolu**

```
Kafka uyarilar-<etiket> ──▶ uyari_tuketici.py --surekli ──▶ MongoDB iot.uyarilar (+ yazildi alanı)  ─┐
Spark akis_is.py (A2) ─────────────────────────────────────▶ Delta tablolar/akis/<etiket>/susan     ─┤
Toplu iş (Bölüm 7) ──▶ servis_yukle.py ────────────────────▶ MongoDB iot.sensorler, bolge_profil    ─┤
                                                                                                      ▼
                       pano_topla.py (araclar, 5 s'de bir) ──▶ kanit/pano/veri.json ──▶ pano_ciz.py ──▶ pano.png
                                                                                       (bilgisayar)   index.html (5 s'de bir yenilenir)
```

#### Ek C.6 Ek grafikler (10.3)

![Şekil C.3](../kanit/grafik-ek-model-saat.png)

**Şekil C.3 — T2 ek: model × saat anomali.** Arızalı TX-200'lerin anomalileri belirli saatlerde (00, 05, 06, 11, 13, 14, 16, 19, 22) yığılıyor; diğer modellerde saatten bağımsız. Sürekli bir donanım hatasından çok, belirli zamanlarda tetiklenen bir olaya işaret ediyor.

![Şekil C.4](../kanit/grafik-akis-dakika.png)

**Şekil C.4 — akış hattından (Adım 11).** Gri çubuklar: Kafka konusundaki tekil olayların olay zamanına göre dakika başına sayısı (gerçek). 30 dk watermark'lı sayım her dakikada bununla birebir aynı. Mavi çubuklar: 2 dk watermark'ın saydığı. Veri `kit/is/akis_dakika.py` → `kanit/sonuc/akis_dakika_{kart,gec03}.csv`.

**Bulgu:** Geç olaylar akış başlamadan önceki 30 dakikaya yayılıyor ve 2 dk watermark onların ~%91'ini kaybediyor:

- kart: 2.731 olayın yalnızca 249'unu saydı,
- gec03: 16.042 olayın yalnızca 1.486'sını saydı.

Saydıkları da büyük olasılıkla, ilk yığında watermark henüz oluşmadığı için sayıldı. Akış başladıktan sonraki dakikalarda iki ayar çok yakın; en büyük fark akışın ilk dakikasında (gec03: 2.706'ya karşı 2.339). Yani kısa watermark'ın kaybı "son dakikalardaki birkaç geç olay" değil, geçmiş dakikaların sayımlarının sistematik olarak eksik kalması: 2 dk ile tutulan bir dakikalık sayım, geç olayların düştüğü her dakikada gerçeğin onda biri kadar çıkıyor.

#### Ek C.7 Susan sensör tespiti, çalıştırma başına (8.6)

**Tablo C.4 — Susan sensör tespiti (A2)**

| Deneme | Gerçek sessizlik (> 15 s) | Tespit | Doğru | Yanlış alarm | Kaçan |
|---|---|---|---|---|---|
| `kart` | 3 | 4 | 3 | 1 | 0 |
| `gec03` | 3 | 3 | 2 | 1 | 1 |
| `yeniden` | 1 | 3 | 1 | 2 | 0 |
| `hafif` (düzeltilmiş kural) | 0 | 0 | 0 | 0 | 0 |
| `durumsuz` (düzeltilmiş kural) | 1 | 1 | 1 | 0 | 0 |

#### Ek C.8 Kırılma deneyi (b): zaman çizelgesi (11.1)

**Tablo C.5 — Kırılma deneyi (b): zaman çizelgesi**

| Zaman çizelgesi (b), Türkiye saati | |
|---|---|
| 20:52:09 | Kafka durdu |
| 20:53:09 | `susan` sorgusu düştü (+60 s), iş 20:53:10'da 3 koduyla çıktı |
| 20:53:21 | gözetmen: iş #2 başladı. Kafka hâlâ kapalı, 20:53:41'de yine düştü, 3 koduyla çıktı |
| 20:53:51 | gözetmen: iş #3 başladı. Kafka 20:53:55'te döndü; iş sonuna kadar çalıştı, 0 koduyla bitti |

#### Ek C.9 Spark UI: görev süresi dağılımı (7.5)

İlk çalıştırmanın (12:39 UTC) değerleri, REST API'den (`kanit/spark-ui-gorev-dagilim.json`):

**Tablo C.6 — Spark UI: aşama ve görev süresi dağılımı**

| Aşama | Ne | Görev | Girdi | Shuffle | Görev süresi min / p25 / medyan / p75 / max (ms) | Görev başına kayıt |
|---|---|---|---|---|---|---|
| 27 | Ham JSON okuma + tekilleştirme için kısmi toplama | 14 (dosya başına 1) | 410,8 MiB | yazma 115,0 MiB | 790 / 2.751 / 2.767 / 2.812 / 2.827 | 213.736 – 213.828 |
| 29 | Tekilleştirmenin son adımı + Delta'ya yazma | 8 (`shuffle.partitions`) | — | okuma 115,0 MiB, çıktı 47,2 MiB | 3.686 / 4.672 / 5.146 / 6.048 / 6.137 | 373.871 – 374.784 |

- **İşin en pahalı adımı T2 sorgusu değil, tam satır tekilleştirme.** Aşama 27→29 arasındaki 115 MiB'lik (120,6 MB) shuffle, iş boyunca tek seferde taşınan en büyük veri. Karşılaştırma için T2'nin bir çalıştırması sort-merge join ile ~24,9 MB, broadcast ile ~0,7 MB shuffle yapıyor (7.4'teki toplamların 6'ya bölümü). Nedeni: tekrarı bulmak için **6 alanın tamamı** anahtar, yani satırın neredeyse tamamı ağdan geçiyor. Bu, (`sensor_id`, `olay_zamani`) yerine tam satır seçmemizin bedeli (Bölüm 6.2).
- **Aşama 27 dengeli:** 14 görevin kayıt sayısı birbirinden en fazla %0,04 farklı (her dosya bir gün). Bir görev 790 ms'de, diğerleri ~2,8 s'de bitiyor. 14 görev 12 çekirdeğe düştüğü için son görevler ikinci turda tek başına çalışıyor olabilir; kayıt sayısı aynı olduğundan bu bir veri çarpıklığı değil. Bunu ayrıca ölçmedik.
- **Aşama 29'da kayıt dengeli ama süre değil:** 8 görevin kayıt sayısı %0,25 içinde, süresi ise 3,7 s ile 6,1 s arasında (en yavaş ÷ en hızlı 1,66). Veri dengeli olduğuna göre fark, görevlerin S3'e yazdığı dosya sayısından ya da yazma gecikmesinden geliyor olabilir: her görev 14 `tarih` bölümüne ayrı dosya açıyor. Bu da ölçülmedi.

Görüntüler toplu işin ayrı bir çalıştırmasından (2026-12-05, `toplu_is.py --bekle`, uygulama `local-1796479724443`). Aşama numaraları, görev ve kayıt sayıları Tablo 7.4 ile aynı; süreler çalıştırmadan çalıştırmaya biraz değişiyor (aşama 29 medyan 5,8 s, Tablo 7.4'te 5,1 s). Bu çalıştırmanın değerleri: `kanit/spark-ui-gorev-dagilim-ekran.json`. Tablo 7.4'te yazmadığımız bir şeyi de gösteriyor: aşama 29'da her görev 106 MiB bellek / 25,6 MiB disk **spill** yapıyor, yani tekilleştirme sıralaması yürütme belleğine sığmayıp diske taşıyor.

![Şekil C.5](../kanit/spark-ui-gorev-dagilim-29.png)

**Şekil C.5 — Spark UI, aşama 29 (tekilleştirmenin son adımı + Delta'ya yazma): 8 görevin süre ve kayıt dağılımı** (`kanit/spark-ui-gorev-dagilim-29.png`)

![Şekil C.6](../kanit/spark-ui-gorev-dagilim-27.png)

**Şekil C.6 — Spark UI, aşama 27 (ham JSON okuma + kısmi toplama): 14 görevin süre ve kayıt dağılımı** (`kanit/spark-ui-gorev-dagilim-27.png`)

#### Ek C.10 Garanti tablosu, tam hâli (3.2)

Kit kopya sayıları `kanit/surumler.txt`'den. "Ölçüldü" hücrelerinin kanıtı parantez içinde; "tasarım" hücreleri kitte denenemez (tek düğüm).

**Tablo C.7 — Garanti tablosu: her ok için kopya, sıra ve bölünme**

| Ok | ① Kaç kopya? (kit → üretim) | ② Sıra garantisi? | ③ Ağ bölünürse ne olur? |
|---|---|---|---|
| ① Kaynak → Kafka `sensorler-<e>` | **Kit: 1** (RF=1, ISR=1). **Üretim: 3**, `min.insync.replicas=2`, `acks=all` (6.3) | **Sensör içinde var.** Anahtar `sensor_id` → aynı sensör hep aynı bölüme gider; idempotent üretici yeniden denemede çift ve sıra bozulması üretmez. Sensörler arası sıra yok (gerekmiyor: her kural sensör başına) | **Kit, ölçüldü (11.1):** Kafka 106 s yanıt vermedi; üretici `Failed to resolve 'kafka:29092'` dedi, mesajları **bellekte tuttu** ve Kafka dönünce gönderdi: 59.045 gönderildi = 59.045 Kafka'da, kayıp 0. Sınır: librdkafka `message.timeout.ms` (varsayılan 300 s) aşılırsa mesajlar sessizce düşer (11, "Üretici tamponu", kodda görüldü). **Üretim (tasarım):** azınlık tarafındaki lider ISR < 2 kalınca yazmayı reddeder → **C** seçilir, bedel gecikme (6.4) |
| ② Kafka → akış işi | Okuma kopya üretmez; kaynak Kafka'nın kopyası (kit 1 / üretim 3). Okunan ofset checkpoint'te: S3'te, kit 1 kopya | **Bölüm içinde sıralı**, bölümler arası yok. Pencere sayımı sıraya bağlı değil (olay zamanına göre, watermark 30 dk); A2 "son görülme" sensör içi sıraya bağlı ve sensör tek bölümde olduğu için sağlanıyor | **Kit, ölçüldü (11.1):** Spark Kafka kaynağı 58–71 s sonra `TimeoutException: Timeout of 60000ms` ile sorguları öldürdü. Gözetmensiz: süreç ayakta ama sorgular ölü, sayımın %71,3'ü eksik. **Düzeltildi:** `akis_is.py` ölü sorguda 3 koduyla çıkar, `gozetmen.sh` aynı checkpoint ile yeniden başlatır → kayıp 0, çift 0 (58.984 / 58.984), en geç uyarı 112,4 s. `failOnDataLoss=true`: ofset silinmişse sessizce atlamaz, durur |
| ③ Akış işi → Delta (susan, sayım) | S3 kadar: **kit 1** (SeaweedFS `000`) → **üretim 3 kopya ya da erasure coding** | Sıra gerekmez: sayım `MERGE (pencere, sensör)` grubun **son toplamını** yazar; susan her yığını `txnAppId/txnVersion` ile bir kez ekler | Yazamazsa yığın commit edilmez; checkpoint yığını yeniden yürütür, idempotent yazma çifti engeller. **Ölçüldü (8.5):** yeniden başlatmada sayım 59.024 / 59.024, 0 kayıp, 0 çift. Delta tek yazar varsayar (S3 LogStore, tek sürücü): iki işin aynı tabloya yazması kitte desteklenmez |
| ④ Akış işi → Kafka `uyarilar-<e>` | **Kit: 1** (RF=1, 3 bölüm) → **üretim: 3**, `min.insync.replicas=2` | Bölüm içinde sıralı, anahtar `sensor_id` → bir sensörün uyarıları sıralı | Spark'ın Kafka'ya yazması işlemsel değil → **en az bir kez**. **Ölçüldü (8.5):** yeniden işlenen yığın 4 mesajı ikinci kez yazdı (1.573 mesaj, 1.569 tekil). Kafka kapalıyken sorgu düşer, gözetmen yeniden başlatır (②) |
| ⑤ Uyarı tüketicisi → MongoDB `iot.uyarilar` | **Kit: 1** (tek düğüm, varsayılan yazma onayı `w:1`) → **üretim: 3 üyeli replika kümesi, `w:"majority"`** | Gerekmez: belge `_id = uyari_id` (olayın 6 ham alanının özeti), `replace_one(upsert)` → hangi sırayla gelirse gelsin aynı sonuç | Tüketici ofset kaydetmez, her çalıştırmada konuyu baştan okur; yazma idempotent olduğu için tekrar zararsız. **Ölçüldü (8.5):** 1.573 mesaj → 1.569 belge; konu ikinci kez okununca yine 1.569 → uçtan uca **tam bir kez**. Mongo'ya ulaşamazsa tüketici hata ile durur, Kafka'da bekleyen uyarılar kaybolmaz (konu 168 saat = 7 gün saklanır) — *kodda görüldü, denenmedi* |
| ⑥ Kaynak → S3 ham (toplu) | **Kit: 1** (SeaweedFS `000`) → **üretim: 3 kopya / erasure coding** (gerçek S3'te bölge içinde çoklu kopya) | Gerekmez: her gün bir `parca-<uuid>.jsonl` dosyası, tek `put_object` → nesne ya tam yazılır ya hiç. Satır sırası toplu işte kullanılmıyor | `put_object` hata verirse üretici durur (hata yakalanmıyor); o ana kadar yazılan günler kalır. Yeniden çalıştırma `s3://ham/iot/` altını önce siler (`--ekle` verilmedikçe), yani tekrar çalıştırmak çift üretmez — *kodda görüldü, denenmedi* |
| ⑦ S3 ham → toplu iş | Okuma kopya üretmez (kaynak S3'ün kopyası) | Gerekmez: tekrar ayıklama ve sayımlar sıradan bağımsız; tekrar anahtarı 6 ham alanın tamamı (6.2) | Okuma hata verirse iş düşer, hiçbir tabloya commit olmaz (⑧). İş yeniden çalıştırılır: **ölçüldü (5.3):** iki çalıştırma arasında fark 0 → idempotent |
| ⑧ Toplu iş → Delta (`iot_olcum`, T1, T2) | S3 kadar: **kit 1 → üretim 3 / EC**. Delta'nın kendisi kopya eklemez | Delta günlüğü sürümleri **tam sıralı** (v0, v1, …); okuyucu hep son commit'i görür | **Ölçüldü (5.3):** yazma ortasında kesilen iş tabloyu eski sürümde bıraktı (3.000.000 satır, 11 yetim dosya). Commit tek atomik nesne yazımıdır. Karşılaştırma: aynı kesme çıplak Parquet'i **sıfırladı** (3.000.000 → 0). Tek yazar varsayımı burada da geçerli |
| ⑨ Delta → servis deposu (`servis_hazirla` + `servis_yukle`) | Ara Parquet S3'te (kit 1); MongoDB **kit 1 → üretim 3 üyeli replika kümesi, `w:"majority"`** | Gerekmez: belge `_id`'leri deterministik (sensör + gün kovası) | **Atomik değil — kodda görüldü, ölçülmedi:** `servis_hazirla.py` ara çıktıyı çıplak Parquet `overwrite` ile yazar (5.3'teki kırılma sınıfı), `servis_yukle.py` koleksiyonları önce `drop()` eder, sonra `insert_many`. Yükleme ortasında kesilirse pano **boş ya da yarım** koleksiyon görür. Üretimde: yeni koleksiyona yazıp `renameCollection(dropTarget)` ile değiştirmek ya da Delta'dan doğrudan okumak (11) |
| ⑩ Servis deposu + Delta susan → pano | Okuma kopya üretmez. Üretim: okumalar ikincilden (`secondaryPreferred`), uyarı ekranı birincilden (6.4) | Pano son 15 dakikayı dakika/bölge kovasında gösterir; sıra gerekmez. Her tur `veri.json`'u `os.replace` ile atomik değiştirir, çizici hiçbir zaman yarım dosya okumaz | **PA/EL (6.4):** depo erişilemezse `pano_topla.py` hata ile durur (yakalanmıyor — *kodda görüldü, denenmedi*); `pano_ciz.py` son başarılı `veri.json`'u çizmeye devam eder ve ekrandaki "Yenilendi" zamanı eskir: pano eski veriyi gösterir ama ne kadar eski olduğunu söyler. Üretimde toplayıcı hatayı yakalayıp bir sonraki turda yeniden denemeli. **Ölçüldü (9.2):** 79 tur, tur süresi p50 23,8 ms; uyarının Mongo'ya varışı ilk 30 s sonrasında p99 3,889 s. Delta susan yalnızca commit'li dosyalardan okunur (yetim dosyalar görünmez) |

#### Ek C.11 Kitin tek-bilgisayar sadeleştirmeleri (3.3)

Kit dizüstü bilgisayarda çalışsın diye her şey tek kopya, tek düğüm. Aşağıdaki her satırın kit değeri `kanit/surumler.txt`'de görülür. "Üretimde" sütunu ölçülmedi, tasarım kararıdır. Yalnızca tek Kafka düğümünün sonucu denendi (11.1).

**Tablo C.8 — Kitin sadeleştirmeleri ve üretimde olması gereken**

| Sadeleştirme | Kitte | Üretimde olması gereken | Neden |
|---|---|---|---|
| Kafka düğüm sayısı | 1 (broker + controller aynı süreçte, KRaft) | En az 3 broker + 3 ayrı controller (KRaft çoğunluğu) | Tek düğüm durunca bütün hat durur: 11.1'de 106 s'lik duruş sorguları öldürdü. Controller çoğunluğu 1 düğüm kaybında da lider seçimini sürdürür |
| Replikasyon faktörü | 1 (`default.replication.factor=1`, `offsets.topic.replication.factor=1`) | 3 (veri konuları ve `__consumer_offsets`) | Kart: kayıp ≤ %0,1. RF=1'de bir diskin kaybı o bölümün bütün olaylarını götürür (6.3) |
| `min.insync.replicas` | 1 | 2 (RF=3 ile) + üreticide `acks=all` (zaten açık) | RF=1'de `acks=all` yalnızca liderin onayıdır. `min.insync=2` ile bir düğüm kaybında yazma sürer, iki kayıpta reddedilir (C, 6.4) |
| `unclean.leader.election.enable` | false (varsayılan) | false | Senkron olmayan kopyanın lider olması sessiz veri kaybıdır; kayıp sınırı bunu yasaklar |
| Konu bölüm sayısı | `sensorler`: 3 (`num.partitions=3`); deney konuları 6 | Tüketici paralelliği ve 100× ölçeğe göre (Bölüm 4, 6.1) | Bölüm sayısı sonradan artırılırsa `sensor_id → bölüm` eşlemesi değişir, sensör içi sıra o an bozulur; baştan geniş açılmalı |
| Güvenlik | Kapalı: dinleyiciler `PLAINTEXT`; S3 anahtarı `bsm461 / bsm461-gizli` `spark-defaults.conf` ve kodda düz metin; MongoDB'de kimlik doğrulama yok; S3 SSL kapalı | Kafka: TLS + SASL (SCRAM ya da mTLS) + ACL; S3: TLS, kısa ömürlü kimlik (IAM rolü), gizli yöneticisi; MongoDB: kimlik doğrulama + TLS + rol | Konum + zaman damgası kişisel veri sayılabilir (10.1, KVKK); ağdaki herkes konuyu okuyup yazabilir |
| Nesne deposu (SeaweedFS) | Tek düğüm, çoğaltma `000`, birim sınırı 1.024 MB | 3 kopya ya da erasure coding, ayrı disk/raf; ya da yönetilen S3 | Ham veri yeniden üretilemez; Delta tabloları ve checkpoint'ler de buradadır, yani bu disk giderse akış durumu da gider (6.3) |
| Servis deposu (MongoDB) | Tek düğüm, replika kümesi yok (`not running with --replSet`), yazma `w:1` | 3 üyeli replika kümesi, `w:"majority"`, okumalar `secondaryPreferred` | Burada kopya daha çok **erişilebilirlik** için: veri Delta'dan yeniden üretilebilir ama tek düğüm çökünce pano kapanır (6.3, 6.4) |
| Spark | `local[*]`, tek JVM, sürücü belleği 1 GB, `shuffle.partitions=8` | Küme (YARN / Kubernetes), ayrı yürütücüler, veri boyuna göre bellek ve bölüm sayısı | 1 GB sürücü 3 M satırlık `.cache()`'te OOM verdi (11, `bicim-olcum-oom.log`). Tek JVM çökünce akış işi tamamen durur |
| Akış işinin yeniden başlatılması | `analiz/gozetmen.sh` (Bash döngüsü, en çok 30 deneme, 10 s bekleme) | systemd `Restart=on-failure` ya da Kubernetes; `lastProgress` yaşı için izleme ve uyarı | 11.1'de gözetmen işi görüyor ama kendisi tek nokta: dizüstü kapanınca o da gider |
| Checkpoint ve Delta günlüğü | Aynı tek düğümlü S3'te; Delta S3 LogStore tek yazar varsayar | Çoklu kopyalı depo; birden fazla yazar olacaksa DynamoDB LogStore gibi çok-yazar desteği | Checkpoint kaybı ofsetlerin kaybıdır: iş ya baştan okur (çift) ya en sondan (kayıp) |
| Saklama | Kafka 168 saat (`log.retention.hours=168`); S3 / Delta'da silme kuralı **yok** (10.1); `VACUUM` çalıştırılmıyor | Kafka saklaması kesinti bütçesine göre; S3 yaşam döngüsü kuralı 30 gün; düzenli `VACUUM` (saklama ≤ 30 gün) | Kart 30 gün saklama diyor; Delta'nın eski sürümleri silinen veriyi zaman yolculuğunda tutmaya devam eder (5.3) |
| Servise yükleme | `drop()` + `insert_many`, ara çıktı çıplak Parquet `overwrite` (kodda görüldü) | Yeni koleksiyona yaz + `renameCollection` ile atomik değiştir; ara çıktı Delta | Yükleme ortasında kesinti panoyu boşaltır (3.2 ⑨) |
| Üretici teslim bildirimi | Yok; "✓ toplam" `produce()` çağrısı sayısı | `on_delivery` ile hata sayacı, `message.timeout.ms` kesinti bütçesine göre, kapanışta tam `flush` | 300 s'den uzun bir Kafka kesintisi sessiz kayıp olur (11) |

#### Ek C.12 H1 eşik tablosuna göre ölçek kararı, tam hâli (4)

**Tek makine mi, dağıtık mı? — H1'in eşik tablosuna göre** (H1 ders notu §7, "Tek makine 2026'da nereye kadar gider?" [1]):

**Tablo C.9 — H1 eşik tablosuna göre ölçek kararı**

| Ölçek | 30 gün ham JSON / Parquet | H1 bandı (Parquet ile) | Karar | İlk tıkanan |
|---|---|---|---|---|
| 1× | 73,9 GB / 6,28 GB | 1–10 GB: "dizüstünün belleğine sığar" | **Tek makine.** Kit zaten 8 GB'lık Docker'da tamamını işliyor | Ham JSON'u saklamak (73,9 GB, H1'de 10–100 GB bandı). Ham veriyi Parquet'e çevirince 11,8 kat küçülüyor (5.1) |
| 10× | 739 GB / 62,8 GB | 10–100 GB: "sunucu sınıfı RAM ile sığar ya da belleğe hiç alınmaz" | **Hâlâ tek (güçlü) makine**, ama ham veri JSON değil Parquet saklanmalı: JSON 739 GB ile "tek sunucu zorlanır" bandına giriyor | Akış işinin tek JVM'i: tepe 4.000 olay/s, ölçülen eritme hızımızın (6.465 olay/s) %62'si. Kesintiden sonra biriken veriyi eritme payı daralıyor |
| 100× | 7,39 TB / 628 GB | 500 GB – birkaç TB: "tek sunucuda mümkün ama zorlanır"; JSON ile "> birkaç TB, sürekli büyüyor" → dağıtık | **Dağıtık.** | Önce akış işi: tepe 40.000 olay/s, tek makinede ölçtüğümüz hızın ~6 katı. Sonra toplu iş: 3 M satırı 53 s'de işledik (~57 bin satır/s, `toplu-is.log`); günlük 1,73 milyar olay bu hızla ~8,5 saat sürer (doğrusal tahmin, ölçülmedi) |

**10× ve 100×'te mimari nasıl değişir?**

- **10×:** Bileşenler aynı kalır. Ham katman doğrudan Parquet/Delta yazılır (JSON yalnızca kısa süre tutulur). Kafka bölüm sayısı tüketici paralelliğine göre artırılır (6 → 12; sensör içi sıra bozulmasın diye baştan, 6.1). Spark tek makinede ama sürücü belleği 1 GB'tan büyütülür (1 GB'ta OOM yaşadık, 11). MongoDB `saatlik`'te 10× ölçeğe karşılık gelen 60.000 belgede dizinli sorgu p99 0,57 ms (9.1); dizinsiz sorgu 28,8 ms ile sınırın yarısını aştı, yani 10×'te her erişim deseni dizinli olmalı.
- **100×:** Kafka en az 3 broker ve tepe hız için daha çok bölüm. Spark bir kümede (YARN/Kubernetes); akış ve toplu iş ayrı kaynaklarda. Nesne deposu çok düğümlü (S3 ya da SeaweedFS kümesi). Toplu iş her gün yalnız o günün bölümünü işler (tam yeniden hesap değil; `tarih` bölümü buna uygun). MongoDB replika kümesi ve `sensor_id` ile shard (monoton anahtar riski 9.1'de).
- Bu tahminlerden ölçülen tek şey 1× davranış ve tek makinedeki işleme hızları. 10× ve 100× satırları bu ölçümlerden doğrusal büyütmedir, denenmedi.

#### Ek C.13 S3 anahtar düzeni ve dosya sayıları (5.2)

**Anahtar düzeni.** Kova = katman, ilk anahtar düzeyi = veri kümesi, sonra Hive biçiminde `tarih=YYYY-MM-DD`:

**Tablo C.10 — S3 anahtar düzeni**

| Yer | Anahtar | Biçim |
|---|---|---|
| Ham | `s3://ham/iot/tarih=YYYY-MM-DD/parca-<uuid8>.jsonl` · `s3://ham/boyut/iot/sensorler.csv` | JSON satırları, boyut tablosu CSV |
| İşlenmiş (ara) | `s3://islenmis/iot_karantina/`, `islenmis/servis/*`, `islenmis/_checkpoint/akis/<etiket>/<sorgu>` | Parquet, akış checkpoint'leri |
| Tablolar | `s3://tablolar/iot_olcum/tarih=…/`, `tablolar/iot_t1_bolge_saat`, `iot_t2_sensor_saglik`, `tablolar/akis/<etiket>/<sorgu>` | Delta |

Neden `tarih`: (1) bütün sorgular gün aralığıyla filtreliyor, Spark ve DuckDB `tarih=` klasörünü bölüm sütunu olarak tanıyıp ilgisiz günleri hiç okumuyor (`PartitionFilters`, 7.3). (2) Kartın 30 günlük saklama kuralı bir gün klasörünü silmek demek; tek tek dosya aramak gerekmiyor. (3) Ölçülen denge iyi: 14 günün payı eşit (%7,14; 6.1). **`bolge` ile ikinci düzey bölümleme yapmadık:** 7 bölge × 14 gün = 98 klasör olur, dosyalar daha da küçülür (aşağıda); bölge sorguları zaten bütün günleri okuyor, budama kazancı yok.

**Dosya sayısı ve boyutu** (`kanit/bicim-olcum.json`, `kanit/ek-kanit.json`):

**Tablo C.11 — Dosya sayısı ve ortalama boyut**

| Veri | Dosya | Ortalama boyut | Not |
|---|---|---|---|
| Ham JSON | 14 (günde 1) | 30,8 MB | Üretici her gün için tek nesne yazıyor |
| Parquet zstd (biçim deneyi) | 14 | 2,6 MB | Günde 1 dosya |
| Delta `iot_olcum` | **112** (her günde 8) | **0,44 MB** (toplam 49,4 MB) | 8 = `spark.sql.shuffle.partitions`: tekilleştirme shuffle'ından çıkan 8 görevin her biri her güne bir dosya yazıyor |
| Delta akış sayımı (`kart/sayim_30dk`) | 1 commit'li dosya (7,3 KB); **klasörde 42 Parquet**, 31 sürüm | 7,3 KB | MERGE her 10 s'lik yığında tabloyu yeniden yazıyor; eski dosyalar `VACUUM` çalışmadığı için duruyor |
| Delta akış susan (`kart/susan`) | 7 | 1,6 KB | Her boş olmayan yığın bir dosya ekliyor |

**Küçük dosya problemi var ve yeri belli.**

- **Toplu tabloda:** 0,44 MB'lık dosyalar, nesne depolarında önerilen 128 MB–1 GB'ın çok altında. Her dosya ayrı bir GET isteği ve ayrı bir Parquet alt bilgisi (footer) okuması demek. Bu ölçekte zararsız (112 dosya), ama dosya sayısı veriyle değil `gün × shuffle bölümü` ile büyüyor: 30 günde 240, `shuffle.partitions=200` (Spark varsayılanı) olsaydı 30 günde 6.000. Çözüm: yazmadan önce `repartition("tarih")` ile günde 1 dosya (kart ölçeğinde günde ~210 MB Parquet, yani önerilen aralıkta), ya da Delta `OPTIMIZE`.
- **Akış tablolarında daha ağır:** sayım tablosu 10 s'de bir commit ediyor, yani sürekli çalışınca tablo başına günde 8.640 sürüm ve en az o kadar dosya (tetikleyici aralığından hesap). 5 dakikalık deneyde bile klasörde 42 Parquet birikti, okuyucunun kullandığı ise 1. Çözüm: düzenli `VACUUM` (eski sürüm dosyaları) ve `OPTIMIZE` (susan gibi ekleme tabloları); tetikleyici aralığını kartın izin verdiği kadar uzatmak (sayım için 5 s sınırı yok).

**HDFS yerine nesne deposunun bedeli.**

- **Atomik `rename` yok:** HDFS'te iş geçici klasöre yazıp tek bir `rename` ile yayınlar. S3'te `rename` kopyala + sil demek, atomik değil. Sonucu ölçtük: çıplak Parquet'e `overwrite` yazarken kesilen iş tabloyu **sıfırladı** (3.000.000 → 0); Delta aynı kesmede eski sürümde kaldı, çünkü yayınlama tek bir commit nesnesi yazmak (5.3).
- **Listeleme maliyeti:** S3'te klasör yok, "klasördeki dosyalar" bir `LIST` isteğidir (istek başına en çok 1.000 anahtar). Çıplak Parquet okuyucusu tabloyu her açışta listeler ve yetim dosyaları da görür. Delta dosya adlarını günlüğünden okur, veri klasörünü listelemez. Pano toplayıcısı bu yüzden susan tablosunu günlükten okuyor (9.2). *Listeleme süresini ayrıca ölçmedik.*

#### Ek C.14 Delta: sürümler, zaman yolculuğu ve atomik yazma deneyinin yöntemi (5.3)

**Sürümler — ikinci yazma bir düzeltme.** Tablonun üç sürümü toplu işin gerçek çalıştırmalarından geliyor (`kit/is/delta_gecmis.py`, `kanit/delta-gecmis.json` / `.log`). `DESCRIBE HISTORY` çıktısı (`kanit/delta-gecmis.log`, ilk 4 satır; uzun sütunları Spark'ın kendisi kırpıyor):

```
|version|          timestamp|operation|                          operationParameters|                                            operationMetrics|
|      2|2026-12-04 12:39:34|    WRITE|{mode -> Overwrite, partitionBy -> ["tarih"]}|{numFiles -> 112, numOutputRows -> 2992890, numOutputByte...|
|      1|2026-12-04 12:31:41|    WRITE|{mode -> Overwrite, partitionBy -> ["tarih"]}|{numFiles -> 112, numOutputRows -> 2992890, numOutputByte...|
|      0|2026-12-04 12:30:26|    WRITE|{mode -> Overwrite, partitionBy -> ["tarih"]}|{numFiles -> 112, numOutputRows -> 2992873, numOutputByte...|
```

**Tablo C.12 — `iot_olcum` Delta sürümleri**

| Sürüm | Zaman (UTC) | İşlem | Satır (`numOutputRows`) | Dosya | Ne |
|---|---|---|---|---|---|
| 0 | 12:30:26 | WRITE, Overwrite | 2.992.873 | 112 | İlk çalıştırma, tekilleştirme anahtarı (`sensor_id`, `olay_zamani`), **hatalı** |
| 1 | 12:31:41 | WRITE, Overwrite | 2.992.890 | 112 | **Düzeltme:** tam satır tekilleştirme |
| 2 | 12:39:34 | WRITE, Overwrite | 2.992.890 | 112 | Aynı işin yeniden çalıştırılması (Spark UI görüntüsü için) |

**Zaman yolculuğu.** `versionAsOf` ile her sürüm ayrı okundu: v0 2.992.873, v1 ve v2 2.992.890 satır. `timestampAsOf = "2026-12-04 12:30:26"` de v0'ı (2.992.873) verdi. Eski sürümü okuyabilmek, hatanın **ne olduğunu** bulmamızı sağladı:

- `v1 EXCEPT ALL v0` = **17 satır**, ters yönde 0. v0 fazladan bir şey içermiyor, yalnızca 17 ölçüm eksik.
- Bu 17 satırın 17'sinin de v1'de aynı sensörden, aynı milisaniyede ama **farklı değerle** gelmiş bir ikizi var. Örnek: `sensor-005`, `2026-11-20T14:45:07.813Z`, 16,48 °C. Bu satırlar tekrar değil, gerçek ölçüm; hatalı anahtar onları tekrar sanıp silmişti (Bölüm 6.2).
- v1 ile v2 arasında iki yönde de fark 0 → **toplu işi yeniden çalıştırmak aynı tabloyu üretiyor (idempotent)**. `mode("overwrite")` + deterministik temizleme sayesinde.

Tablo biçimi olmasaydı v0 hiç kalmazdı. Hatayı ancak ham veriden yeniden hesaplayarak bulabilirdik; "dün pano neyi gösteriyordu?" sorusunun ise cevabı olmazdı.

**Atomik yazma deneyi** (`kit/is/atomik_deney.py`, kesme `analiz/kes.sh`). Ham JSON'un tamamı (3.000.000 satır, 430,8 MB = 410,8 MiB) okunup `tarih`'e göre 14 dosya olarak yazılıyor. Kesintisiz yazma ~12 s sürüyor (Delta 12,3 s, Parquet 11,6 s). Ana tablolara dokunmamak için ayrı hedefler kullanıldı. Her iki hedefte de sıra aynı: (1) tam yazma, (2) aynı yazmayı `overwrite` ile yeniden başlat ve ortasında süreçlere **SIGINT** gönder (terminalde Ctrl+C'nin gönderdiği sinyal: `pkill -INT`), (3) tabloyu kontrol et.

Kesme anı Spark UI REST API'sinden seçildi: okuma + `repartition` aşaması (≥ 10 MB shuffle yazan) "COMPLETE" görününce, yani **dosyalar yazılmaya başladıktan** 1,5 s sonra. (Parquet denemesinde 1,5 s betik çıktısında; Delta denemelerinin kesme zamanları günlüklerin başına elle eklenen `# Not:` satırlarında.) İlk Delta denemesinde sabit 7 s beklemiştik; o kesme dosya yazımından önceye denk geldi (klasörde yeni dosya yok). Bu yüzden deneyi bu yöntemle tekrarladık.

**Tablo C.13 — Atomik yazma deneyi: Delta ve çıplak Parquet**

| | Kesmeden önce | Kesmeden sonra: okuma | Satır | Klasördeki veri dosyası | Kanıt |
|---|---|---|---|---|---|
| **Delta**, kesme okuma aşamasında | v0, 3.000.000 satır, 14 dosya | başarılı | **3.000.000** (hepsi ilk yazımın damgasıyla) | 14 — yeni dosya yok | `atomik-delta-2-kesik.*` |
| **Delta**, kesme dosya yazarken | aynı | başarılı, geçmişte hâlâ yalnızca **v0** | **3.000.000** (hepsi ilk yazımın damgasıyla) | **25** = günlükteki 14 + **11 yetim dosya** | `atomik-delta-3-yazarken-kesik.*` |
| **Çıplak Parquet**, kesme dosya yazarken | 3.000.000 satır, 14 dosya + `_SUCCESS` | **HATA:** `UNABLE_TO_INFER_SCHEMA` | **0** | **0**: eski veri de gitmiş | `atomik-parquet-2-yazarken-kesik.*` |

- **Delta neden bozulmadı:** Delta'da bir sürüm, `_delta_log/` klasörüne yeni bir JSON commit dosyası yazılınca oluşur. Bu yazma tek bir atomik nesne yazımıdır. Kesilen iş 11 Parquet dosyasını S3'e yazmıştı ama commit dosyasını yazamadı. Okuyucular yalnızca günlükte adı geçen 14 dosyayı okuduğu için yarım yazma görünmez. Yetim dosyalar yalnızca yer kaplar; `VACUUM`, saklama süresinden (varsayılan 7 gün) eski ve günlükte adı geçmeyen dosyaları siler. Aynı süre zaman yolculuğunun ne kadar geriye gidebileceğini de belirler. Bu süre kartın 30 günlük saklama sınırıyla birlikte düşünülmeli: silinmesi gereken ham veri eski sürümlerde yaşamaya devam etmemeli.
- **Parquet neden kaybetti:** `overwrite` modunda Spark önce hedef klasörü **siler**, sonra yeni dosyaları yazar. Kesme bu ikisinin arasına düşünce eski veri gitmişti, yenisi tamamlanmamıştı; geçici dosyalar da iş iptal edilirken temizlendi. Sonuç boş bir klasör ve okuma hatası. Gerçek sistemde bu, gece işi yarıda kalınca panonun sabaha **boş** açılması demek.

**Tablo biçimi olmasaydı yaşanacak hatalar** (deneylerimize göre):

1. **Yarıda kalan yeniden çalıştırma veriyi siler.** Parquet'te ölçüldü: 3.000.000 → 0.
2. **Hatalı yazma geri alınamaz, incelenemez.** v0'daki 17 kayıp ölçümü zaman yolculuğu olmadan bulamazdık; geri dönmek için ham veriden yeniden hesaplamak gerekirdi.
3. Yazma sürerken okuyan bir sorgu yarım klasörü görebilir: bazı günler yeni, bazıları eski ya da hiç yok. Bunu ayrıca ölçmedik; Delta'da okuyucu her zaman tek bir commit'in anlık görüntüsünü okur.

#### Ek C.15 Bölümleme ve tekrar ayıklama ayrıntıları (6.1, 6.2)

**Çözüm — önce / sonra (`bolge` ile gruplama yapan bir iş için):**

**Tablo C.14 — Sıcak nokta çözümü: önce / sonra**

| Deneme | Farklı değer | En dolu ÷ ortalama | Boş bölüm |
|---|---|---|---|
| Önce: `bolge` | 8 | 3,43 | 3 |
| Bileşik: `bolge + saat` | 192 | **1,23** | 0 |
| Tuzlama: `bolge + tuz(4)` | 32 | 2,01 | 0 |
| Tuzlama: `bolge + tuz(8)` | 64 | 1,44 | 0 |
| Tuzlama: `bolge + tuz(16)` | 128 | **1,21** | 0 |
| Tuzlama: `bolge + tuz(32)` | 256 | 1,28 | 0 |

Tuz sayısı arttıkça denge iyileşiyor ama 16'dan sonra iyileşme durdu (32 tuzda 1,28): hash'in rastgele dalgalanması baskın hâle geliyor. Bileşik anahtar (`bolge + saat`) tuzlamayla aynı dengeyi (1,23 ↔ 1,21) ikinci bir toplulaştırma adımı gerektirmeden veriyor; tuzlamada önce `(bolge, tuz)` sonra `bolge` üzerinden iki aşamalı toplama gerekir.

**Kararlar:**

**Tablo C.15 — Bölüm anahtarı kararları**

| Nerede | Anahtar | Gerekçe |
|---|---|---|
| Kafka konusu | `sensor_id` | Aynı sensörün ölçümleri aynı bölümde → sensör içinde sıra korunur (A2 "susan sensör" ve pencere hesapları buna dayanır). Seçilen 6 bölümde en dolu ÷ ort = 1,19–1,23 (8.1; keşifteki 3 bölümde 1,10). |
| S3 / Delta fiziksel bölüm | `tarih` | Amaç denge değil **budama**: sorgular gün aralığına göre filtreliyor, `PartitionFilters` ile ilgisiz günler okunmuyor (Adım 6 explain). Günler eşit boyutta. |
| Spark shuffle (`groupBy` / join) | `sensor_id` (+ gerekirse `tarih`); bölge sorgularında `bolge + saat` | Ölçülen denge en iyi olanlar. |
| Servis deposu (MongoDB) | `_id = sensor_id` / `"sensor_id\|tarih"`; shard olsaydı `{sensor_id, tarih}` | Bütün desenler sensörle soruluyor; `bolge` 3,43 dengesizlik, `tarih` monoton → ikisi de shard anahtarı olamaz (Bölüm 9.1). |

**Süreye etkisi — önce / sonra** (`kit/is/bolge_sure_olcum.py`, `kanit/bolge-sure.json`, `explain-bolge-{once,sonra}.txt`). Sorgu: temiz tabloda (2.992.890 satır) her (bölge, saat) için sıcaklığın **tam medyanı**. Tam medyan için satırların tamamı shuffle'dan geçer, yani bölüm dengesizliği doğrudan görev süresine yansır. İki planda da tek `Exchange` var (`hashpartitioning(bolge, 8)` ↔ `hashpartitioning(bolge, tr_saat, 8)`); `groupBy` mevcut bölümlemeyi kullanıyor, sorgu ve sonuç (168 satır) aynı. 1 ısınma + 5 tekrar:

Olayların kimlik alanı yok. İlk tercihimiz **(`sensor_id`, `olay_zamani`)** anahtarıydı ("bir sensör aynı milisaniyede iki ölçüm göndermez"). Adım 8'de ilk çalıştırma bu anahtarla **5.926** satır attı; doğru sayı 5.909 (aşağıda), yani **17 fazla**. Delta'nın zaman yolculuğuyla iki sürümü karşılaştırınca (Bölüm 5.3) bu 17 satırın her birinin, aynı sensörden aynı milisaniyede gelen **farklı** değerli bir ikizi olduğu görüldü (`kanit/delta-gecmis.json`). Varsayımımız veride tutmadı. *(İlk taslakta bu farkı 5.926 − 5.912 = 14 diye yazmıştık; ancak 5.912'nin 3'ü karantinaya giden satırlardı, doğru karşılaştırma 5.926 − 5.909 = 17.)* Anahtarı **satırın 6 alanının tamamı** yaptık; ikinci çalıştırma 5.909 tekrar attı, kalan 3'ü `sensor_id`'si boş olduğu için zaten karantinada (5.909 + 3 = 5.912). İlk çalıştırmanın satırları `olcumler.csv`'de 12:30:29 zamanlı olarak duruyor; geçerli olanlar 12:31:42'dekiler. Toplu hatta `dropDuplicates`, akışta watermark ile sınırlı `dropDuplicatesWithinWatermark` (Adım 11). Sayım ve oran sorularında (A2, T2) %0,2'lik şişme küçük ama bir sensörün sayımı 46'ya kadar sapıyor; "susan sensör" eşiği bu sayıma dayandığı için tekilleştirme zorunlu.

#### Ek C.16 Toplu işin planı: aşamalar ve Exchange düğümleri (7.2, 7.3)

**Tablo C.16 — Toplu işin aşamaları ve shuffle**

| Aşama | Ne yapıyor | Shuffle? |
|---|---|---|
| Map | Parquet okuma, `sensor_id` boş olanı ele, `sensorler.csv` ile broadcast join, sütun seç | Yok — her görev kendi dosya parçasıyla çalışır; küçük tablo her görevin belleğinde |
| Kısmi reduce | `HashAggregate` (8): sensör-gün sayımı **göndermeden önce** her görevde | Yok — ağdan satır değil ara toplam geçer |
| Shuffle | Aynı (sensör, gün) anahtarının bütün ara toplamları aynı göreve | **Kaçınılmaz:** bir sensörün bir günü 14 dosyanın hangisinde, hangi parçada olursa olsun tek yerde toplanmalı |
| Reduce | Son toplama, medyan, oranlar | Medyan (`percentile_approx`) için bir günün bütün sensör sayımları tek yerde olmalı → ikinci shuffle |

`explain(mode="formatted")`, broadcast join ile (Spark'ın kendi seçimi de bu: `explain-t2-otomatik.txt` aynı planı veriyor). Planda **6 shuffle `Exchange`** ve **2 `BroadcastExchange`** var:

**Tablo C.17 — `explain` çıktısındaki Exchange düğümleri**

| Düğüm | Bölümleme | Neden var |
|---|---|---|
| `BroadcastExchange` (5), (17) | — | `sensorler.csv` (200 satır) sürücüde toplanıp her göreve kopyalanıyor. Join böylece shuffle'sız (`BroadcastHashJoin` 6, 18) |
| `Exchange` (9) | `hashpartitioning(sensor_id, model, kurulum_yili, tarih, 8)` | Sensör-gün sayımı: aynı anahtar tek göreve. (8)'deki kısmi toplama sayesinde 3 milyon satır değil, görev başına en çok 2.800 ara toplam gidiyor |
| `Exchange` (11) | `hashpartitioning(tarih, 8)` | `SortMergeJoin` (27) — sensör-gün tablosu ile günün medyanı **`tarih` üzerinden** birleşiyor. Yalnızca 14 farklı değer → 8 bölüme dengesiz düşer (Bölüm 6.1'de `tarih` en dolu ÷ ort 2,29) |
| `Exchange` (21) | `hashpartitioning(sensor_id, model, kurulum_yili, tarih, 8)` | (9)'un **aynısı, ikinci kez**: medyan kolu sensör-gün tablosunu baştan hesaplıyor — Parquet ikinci kez taranıyor (13), csv ikinci kez okunuyor (15) |
| `Exchange` (24) | `hashpartitioning(tarih, 8)` | `percentile_approx` (`ObjectHashAggregate` 23→25): bir günün bütün sensör sayımları aynı göreve |
| `Exchange` (30) | `hashpartitioning(sensor_id, model, kurulum_yili, 8)` | 14 günü sensör başına toplama |
| `Exchange` (33) | `rangepartitioning(kayip_orani DESC, 8)` | `orderBy`: sıralama için aralık bölümlemesi (örnekleme yapar) |

**Aşağı itilen filtreler (1):** `PartitionFilters: [isnotnull(tarih)]` (bölüm düzeyinde), `PushedFilters: [IsNotNull(sensor_id)]` (Parquet satır grubu istatistiğiyle), `ReadSchema: struct<sensor_id, anomali>` — tablonun 11 sütunundan (`kanit/ek-kanit.json`) yalnızca 2'si okunuyor (sütun budama). Bu sorguda tarih filtresi olmadığı için bütün günler okunuyor; tarih aralığı verilse `PartitionFilters`'ta görünür ve diğer günlerin dosyaları hiç açılmaz.

**Plandan çıkan zayıflık:** (21) ile (9) aynı işi iki kez yapıyor. Sensör-gün tablosu küçük (≤ 2.800 satır); önbelleğe alınırsa ikinci tarama ve iki shuffle düşer. Bunu ölçmedik — öneri olarak bırakıyoruz.

#### Ek C.17 Akış hattı ayrıntıları (8.1, 8.2, 8.4, 8.5, 8.6)

**Tablo C.18 — Konu tasarımı kararları**

| Karar | Değer | Gerekçe (ölçüm) |
|---|---|---|
| Anahtar | `sensor_id` | Aynı sensörün bütün ölçümleri aynı bölüme gider → **sıra yalnızca bir sensörün kendi içinde garantili**. A2 (susan sensör) yalnızca sensör içi sıraya dayanır. Sensörler arası sıra yok ve gerekmiyor: pencere sayımı olay zamanına göre yapılıyor, varış sırasına göre değil. |
| Bölüm sayısı | **6** | Bayt hesabı bölüm gerektirmiyor: kart tepe 400 olay/s × 142,6 B (Adım 3) = **57 KB/s**; tek bölüm bunu rahat taşır. Belirleyici olan **tüketici paralelliği ve büyüme**. Bir Kafka bölümü = bir Spark görevi. Yeniden başlatma deneyinde birikmiş kuyruğu eritirken uyarı sorgusu **6.465 olay/s** işledi (`akis-ilerleme-yeniden.json`, 6 bölüm), yani bölüm başına ~1.080 olay/s. Bu, kartın tepesinin (400/s) ~16 katı; 10× büyümeyi (4.000/s) karşılar. 100× (40.000/s) için ~40 bölüm gerekir. Bölüm sayısı sonradan artırılabilir, ama anahtar→bölüm eşlemesi değişir ve geçiş anında sensör içi sıra bozulur. Bu yüzden büyüme beklenen yere göre baştan seçilmeli. |
| Denge | en dolu ÷ ort. **1,21 / 1,22 / 1,19** (kart / gec03 / yeniden; pano çalıştırmasında 1,23) | 200 anahtar 6 bölüme: 3 bölümde 1,10'du (Adım 3). Bölüm arttıkça anahtar başına düşen pay azalır ve dengesizlik artar (Bölüm 6.1'deki bulgunun aynısı). Kabul edilebilir: en dolu bölüm 11.938 mesaj ↔ en boş 7.434 (`akis-kontrol-kart.json`). |
| Kopya | kitte RF = 1 | Üretimde RF = 3, `min.insync.replicas = 2` (Bölüm 6.3) |

**Üretici ayarları (`acks=all` + idempotent).**

- *Ne sağlar:* `acks=all`, bir mesajın lider ve bütün eşzamanlı kopyalara yazılmadan "tamam" sayılmamasını sağlar. Lider düğüm çökse de onaylanmış mesaj kaybolmaz; kartın kayıp ≤ %0,1 sınırı için gerekli. İdempotent üretici, ağ hatasında yeniden denenen mesajın Kafka'ya iki kez yazılmasını ve bölüm içi sıranın bozulmasını önler.
- *Bedeli:* her yazma kopyaların onayını bekler; gecikme artar, verim düşer. Kitte RF = 1 olduğu için bu bedel burada görünmez: tek kopya varken `acks=all` ile `acks=1` ikisi de yalnızca lideri bekler (`acks=0` ise onay hiç beklemediği için tek broker'da da farklıdır). Farkı ölçmedik.
- *Neyi sağlamaz (ölçüldü):* idempotent üretici açıkken bile her çalıştırmada Kafka'da 105–132 tekrar mesaj vardı (`kart` 117, `gec03` 113, `yeniden` 105, `hafif` 118, `durumsuz` 114, `pano` 132, `kirilma` 124, `kirilma2` 118). Üreticinin kendi sayacı her çalıştırmada Kafka'daki **tekil** olay sayısına eşit (ör. `kart`: `uretici-kart.log` 58.983 = `akis-kontrol-kart.json` `tekil_olay` 58.983); yani tekrarlar aynı olayın ayrı ayrı iki kez gönderilmesi. Idempotentlik ise yalnızca *aynı gönderimin yeniden denenmesini* yakalar. Bu yüzden tüketici tarafında tekrar ayıklama ayrıca gerekiyor (8.3).
- *Bu senaryo için:* doğru. Kayıp sınırı sıkı (%0,1) ve 57 KB/s'lik yükte onay beklemenin bedeli önemsiz.

**Ofset nerede tutuluyor (tüketici grubu).** Spark'ın Kafka kaynağı tüketici grubuna ofset commit etmez; okuduğu ofsetler checkpoint'te durur ve yeniden başlatmada oradan devam eder (8.5). Okuma paralelliği bölüm sayısıyla sınırlı: 6 bölüm → en çok 6 okuma görevi. `uyari_tuketici.py` her çalıştırmada yeni bir `group.id` ile konuyu baştan okur (`auto.offset.reset=earliest`, otomatik commit kapalı); tekrar okuma `_id = uyari_id` upsert'i sayesinde zararsız. Üretimde sabit bir `group.id` ile "işle → sonra commit" sırası kullanılmalı (en az bir kez + upsert); baştan okumak ancak 168 saatlik saklama içinde mümkün.

- **Pencere türü:** Sayımda 1 dakikalık sabit pencere: pano dakikalık sağlığı gösterir, sensör başına beklenen ~60 ölçüm. Kayan pencere aynı olayı birden çok pencerede saydığı için durum hacmini büyütür; oturum penceresi "sessizlik" sorusuna uyar, ama boşluk eşiği anlamına gelir ve geç olayla oturum yeniden açılır. Bunun yerine A2'yi doğrudan "son görülme" ile çözdük.
- **Neden `update` kipi:** Watermark 30 dk iken `append`, pencereyi ancak 30 dk sonra yazar. `update` ise her 10 s'de değişen pencerelerin **güncel** toplamını yazar. Geç gelen olay da 30 dk içinde gelirse kendi penceresini günceller. Hedef tabloda `MERGE (pencere, sensör)` → aynı yığın iki kez işlense de aynı sonuç (idempotent). Pano saniyeler içinde bir sayı görür, sayı 30 dk boyunca düzeltilebilir.
- **Ödün:** Kayıp sınırından ödün vermedik (30 dk watermark, ölçülen kayıp 0). Bedeli iki şey. (1) Sayımlar 30 dk boyunca "kesinleşmemiş" sayılır. (2) Bellekte 30 dk'lık durum tutulur: tekrar ayıklama durumu çalıştırma sonunda 58.983 satır, yani 300 s'lik verinin tamamı (`akis-ilerleme-kart.json`, `durum_satiri_son`). Gerçek hızda 30 dk ≈ 360.000 satır; bu yüzden durum deposu RocksDB (sürücü belleği 1 GB). Kartın 5 s'si yalnızca **uyarıya** uygulandı.

- **Hiçbir anomali kaçmadı, hiçbir uyarı iki kez çıkmadı** (kesintisiz çalıştırmalarda uyarı = kaynaktaki tekil anomali).
- İlk sürüm uyarıyı Delta'ya yazıyordu. Her 2 s'lik yığında bir Delta commit'i ~2 s sürdü ve p99 15,6 s oldu (`akis-ilerleme-deneme-delta-uyari.json`). Uyarıyı **hızlı bir kanala, Kafka'ya** aldık; MongoDB bu konudan beslenir (8.5).
- **Medyan 2 s'nin altında, ama p99 5 s'yi aşıyor.** 5 s'yi aşan uyarıların çoğu işin ilk dakikasında (kart: 60'ın 40'ı, `dakika_bazinda`), yani Spark'ın ısınması sırasında. Isınma çıkarılınca p99 5,1–5,8 s; sınırın biraz üstünde.
- **Sebep işlemci paylaşımı değil.** `hafif` denemesinde sayım sorgularını kaldırdık, p99 değişmedi (5,83 s). Uyarı sorgusunun bir yığını tek başına ortalama 2,1 s sürüyor (`akis-ilerleme-hafif.json`). Gecikme ≈ tetikleyiciyi bekleme (≤ 1 s) + yığın süresi (~2 s) + ara sıra yavaşlayan yığın.
- **Sebep durum deposu.** Uyarı sorgusundaki tekrar ayıklama (`dropDuplicatesWithinWatermark`) her yığında durumunu checkpoint'e, yani S3'e yazıyor. `durumsuz` denemesinde tekrar ayıklamayı akıştan çıkardık. Tekrarları zaten idempotent olan MongoDB tüketicisi (`_id = uyari_id`) ayıklıyor. Yığın süresi 2,1 s'den **0,62 s**'ye düştü (`akis-ilerleme-durumsuz.json`). Isınmadan sonra 5 s'yi aşan tek uyarı kalmadı: **p99 2,72 s, en kötü 2,94 s**. Bedeli: Kafka'ya 4 tekrar uyarı mesajı gitti (1.639 ↔ 1.635); tüketici bunları tek belgeye indirir (8.5'te ölçüldü).
- **Karar:** uyarı yolu durumsuz (`--uyari-durumsuz`), tekrar ayıklama tüketicide. Kartın 5 s sınırı **ısınmadan sonra tutuluyor**. Kalan risk işin ilk dakikası: başlangıçta 37 uyarı 5 s'yi aştı, en kötüsü 10,1 s. Gerçek sistemde iş sürekli çalıştığı için bu yalnızca yeniden başlatmalarda görülür; yeniden başlatma sonrası kapalı kalınan süre kadar gecikme de kaçınılmazdır (8.5).

- **Kayıp yok, çünkü:** Spark her yığında Kafka'da nereye kadar okuduğunu (ofset) **önce** checkpoint'e yazıyor, sonucu sonra. Yeniden başlayınca son tamamlanmamış yığını aynı ofset aralığıyla **yeniden** işliyor. Kapalıyken gelen 45 s'lik olaylar Kafka'da bekledi; ilk yığın onları 6.465 olay/s ile eritti.
- **Sayımda çift yok, çünkü:** yeniden işlenen yığın, Delta'ya `MERGE (pencere, sensör)` ile **grubun güncel toplamını** yazıyor. Aynı toplam ikinci kez yazılınca sonuç değişmez. Toplama durumu da checkpoint'ten geri yüklendiği için olaylar ikinci kez toplanmıyor. Checkpoint + idempotent yazma = **tam bir kez**.
- **Uyarı konusunda çift var, çünkü:** Spark'ın Kafka'ya yazması işlemsel değil. Kesilen yığının bir kısmı Kafka'ya gitmişti, yeniden işlenince tekrar gitti (4 mesaj). Bu **en az bir kez**. Uyarılar için kabul edilebilir: tekrarı tüketici ayıklıyor. MongoDB'ye `uyari_id` (olayın özeti) ile `replace_one(upsert)` yazılıyor, 1.573 mesaj 1.569 belge oldu (`kanit/uyari-tuketici-yeniden.log`). Uçtan uca sonuç tam bir kez.
- **Teslim garantimiz:** sayım hattı **tam bir kez** (deneyde 0 kayıp, 0 çift). Uyarı hattı **en az bir kez + idempotent tüketici** → servis deposunda tam bir kez. Kartta "kayıp ≤ %0,1" yazdığı için en fazla bir kez yetmezdi; en az bir kezin tekrarını da ayıklayabildiğimiz için bunu seçtik.
- **A2'nin yeniden başlatmadaki zayıflığı:** "son görülme" sürücü belleğinde tutuluyor, checkpoint'e girmiyor. Yeniden başlatmada sıfırlanıyor ve sensörler ilk zamanında ölçümleriyle yeniden öğreniliyor; o an zaten susmuş bir sensör kaçar. Deneyde kesintiden önce 1 sessizlik doğru yakalandı, 1 yanlış alarm çıktı. Kesintiden sonra aynı sensör (`sensor-019`) bir geç olayla yeniden öğrenildi ve bir yanlış alarm daha üretti (8.6).

Kural: bir sensörden **olay saatiyle 15 s** boyunca zamanında ölçüm gelmezse "sustu". Kartın hızında her sensör saniyede ~1 ölçüm gönderiyor (200 olay/s ÷ 200 sensör). Beş çalıştırmada (295.244 ölçüm) zamanında gelen ölçümler arasında 15 s'yi aşan boşluk yalnızca 8 kez görüldü (aşağıdaki tablo); eşik, olağan seyrekliği sessizlik saymayacak kadar uzun. Eşik ↔ uyarı süresi: daha kısa eşik daha hızlı tespit ama daha çok yanlış alarm demek. 5 s'lik uyarı sınırı bu soruda **tutulamıyor**, çünkü "gelmeyen veri"yi görmek için beklemek gerekiyor. Ölçülen tespit süresi son ölçümden **16,6–17,6 s** (eşik + tetikleyici).

**Sonuç** (çalıştırma başına tablo: Ek C, Tablo C.4): ilk kuralla üç çalıştırmada 7 gerçek sessizliğin 6'sı yakalandı, 1'i kaçtı, **4 yanlış alarm** çıktı. Düzeltilmiş kuralla iki çalıştırmada 1 gerçek sessizlik, 1 doğru tespit, yanlış alarm 0.

Yanlış alarmları inceledik (`akis-ilerleme-*.json` → `A2_olaylar`). Hepsi aynı hatadan: bir sensörün iş başladıktan sonra **ilk görülen ölçümü geç gelmiş bir olaydı** (ör. `sensor-152`, olay zamanı 28 dk önce). Dedektör onu "28 dakikadır susuyor" sandı. Geç gelen eski bir ölçüm, sensörün **şu an** yaşadığını göstermez. Kuralı düzelttik: son görülme yalnızca zamanında gelen (Kafka'ya varış − olay zamanı ≤ 1 s) ölçümlerle güncelleniyor. Düzeltilmiş kuralla yapılan iki çalıştırmada yanlış alarm çıkmadı ve tek gerçek sessizlik yakalandı. Örneklem küçük (1 sessizlik); kuralın doğruluğu sınırlı ölçüde sınandı. `gec03`'teki kaçan sessizliğin (`sensor-093`) nedenini ayrıca incelemedik.

#### Ek C.18 Servis deposu ve pano ayrıntıları (9.1, 9.2)

**Erişim desenleri** (sıklıklar tasarım varsayımıdır; sınır kartta: **p99 ≤ 50 ms**):

**Tablo C.19 — Servis deposu erişim desenleri**

| # | Sorgu | Sıklık (varsayım) | Sınır | Anahtar / dizin |
|---|---|---|---|---|
| P1 | Sensör kartı: bir sensörün modeli, bölgesi, kayıp ve anomali oranı, son günlerin günlük sayımı | Pano açıldıkça, bir uyarıya tıklandıkça — dakikada onlarca | p99 ≤ 50 ms | `_id = sensor_id` |
| P2 | Bir sensörün son 48 saatlik saatlik seyri (sıcaklık, nem, en yüksek titreşim, anomali) | P1 ile birlikte | p99 ≤ 50 ms | `_id = "sensor_id\|tarih"` aralığı |
| P3 | En riskli 20 sensör (kayba ya da anomaliye göre sıralı) | Pano yenilemesi — dakikada bir | p99 ≤ 50 ms | dizin `saglik.kayip_orani`, `saglik.anomali_orani` |
| P4 | Bir bölgenin 24 saatlik sıcaklık profili (T1) | Pano yenilemesi | p99 ≤ 50 ms | `_id = bolge` |
| P5 | Son 15 dakikanın anomali uyarıları (A1, akış) | Saniyede bir (uyarı ekranı) | p99 ≤ 50 ms; uyarı ≤ 5 s | dizin `olay_zamani`, `(sensor_id, olay_zamani)` — Kafka `uyarilar` konusundan idempotent tüketiciyle dolduruluyor (Bölüm 8.5) |

Hiçbiri birleştirme (join), serbest metin araması ya da çok satırlı işlem gerektirmiyor. Hepsi **anahtarla tek belge ya da kısa aralık** okuyor ve hep aynı şekilde soruluyor. Yazma tarafı toplu iş (günde bir) ve akış işi (uyarılar).

- **Gömme ↔ referans.** Günlük özet sensör belgesine gömülü: hep sensörle birlikte okunuyor ve **sınırlı** (saklama 30 gün → dizi en çok 30 eleman). Saatlik veri ise gömülmedi, ayrı koleksiyonda: sensör belgesine gömülseydi 30 gün × 24 saat = 720 elemanlı bir dizi olurdu ve her saat güncellenen belge sürekli büyürdü. Gün kovası bunun ortası: belge sayısı ölçüm sayısıyla değil gün sayısıyla artar (3 milyon ölçüm → 3.000 belge). Uyarılar ise referansla bağlı: `uyarilar` belgesi yalnızca `sensor_id` (ve olaydan gelen `bolge`) taşır; sensör kartı gerekirse ayrı bir `_id` okumasıyla gelir. Sensör belgesine gömülmedi çünkü uyarı sayısı sınırsız: dizi her uyarıda büyüyüp belge yeniden yazılır ve sonunda MongoDB'nin 16 MiB belge sınırına dayanır.
- **Anahtar tasarımı.** `_id = "sensor_id|tarih"` sözlük sırasında önce sensöre, sonra tarihe göre dizilir. "Bir sensörün şu tarih aralığı" sorusu ek dizin gerektirmeden `_id` üzerinde **aralık taraması** oluyor (`FETCH ← IXSCAN`, taranan belge 2). Tarih biçimi `yyyy-mm-dd` olduğu için sözlük sırası takvim sırasıyla aynı.
- **Çoğaltma:** Sensör kataloğunun alanları (model, bölge) iki yerde duruyor: `sensorler.csv` ve belge. Katalog değişirse toplu iş belgeyi yeniden yazar (günde bir tam yenileme).

**Ölçüm** (`analiz/servis_olcum.py`, `kanit/servis-olcum.json`): istemci `araclar` kapsayıcısı, Docker ağı üzerinden; her desen 200 ısınma + 3 tur × 2.000 rastgele parametreli sorgu.

**Tablo C.20 — Servis sorgu gecikmeleri**

| Desen | p50 (ms) | p99 (ms), 3 tur | p99 ort. | Plan (explain) | Taranan belge → dönen |
|---|---|---|---|---|---|
| P1 sensör kartı | 0,34 | 0,513 / 0,517 / 0,492 | **0,51** | `IDHACK` | 1 → 1 |
| P2 48 saat, `_id` aralığı | 0,40 | 0,579 / 0,546 / 0,605 | **0,58** | `FETCH ← IXSCAN` | 2 → 2 |
| P2 aynı soru, alan filtresi (dizin yok) | 1,07 | 1,575 / 1,579 / 1,529 | 1,56 | `COLLSCAN` | 3.000 → 2 |
| P3 riskli 20 sensör | 0,43 | 0,595 / 0,730 / 0,756 | **0,69** | `LIMIT ← FETCH ← IXSCAN` | 20 → 20 |
| P4 bölge profili | 0,35 | 0,488 / 0,500 / 0,507 | **0,50** | `IDHACK` | 1 → 1 |
| P5 son 15 dk uyarılar (Adım 11, 1.606 uyarı belgesi; ölçüm sırasında akış deneyi de çalışıyordu) | 0,46–0,77 | 7,354 / 5,908 / 4,671 | **5,98** | `FETCH ← IXSCAN` (`olay_zamani`) | 1.600 → 1.600 |

Bu ölçekte P1–P4 sınırın ~70–100 katı, P5 ~8 katı altında; dizinsiz sorgu bile 1,6 ms (sınırın ~30 katı altında). Yani **küçük veride anahtar tasarımının farkı görünmüyor**. Bunu sınamak için `saatlik`'i 20 katına çıkardık (`analiz/servis_olcek.py`, `kanit/servis-olcek.json`). Gerçek belgeler sensör kimliğine ek konarak kopyalandı, ölçüm değeri uydurulmadı: 60.000 belge, 144 MB. Bu, **10 kat sensörün (2.000) 30 günlük saklama süresi** kadar belge demek. Sonuç: Ek C.4, Tablo C.3.

**Shard anahtarı — seçseydik:**

- `saatlik` için **`{sensor_id: 1, tarih: 1}` aralıklı** (ya da `_id` önekiyle aynı sıra). P2 her zaman tek sensör sorduğu için sorgu tek shard'a gider (hedefli sorgu). 200 sensör (100×'te 20.000) shard'lara yayılmak için yeterince çok değer. Bölüm 6.1'de `sensor_id`'nin en dolu ÷ ort oranı 1,32 çıkmıştı; MongoDB parçaları (chunk) dengeleyici ile taşındığı için bu kabul edilebilir.
- **`bolge` olmaz.** Bölüm 6.1'deki ölçümde 7 değer 8 bölüme dağıtılınca en dolu bölüm ortalamanın 3,43 katı yük almıştı. Shard sayısı arttıkça bazı shard'lar hiç veri almaz.
- **Monoton artan anahtar riski (`tarih`, `olay_zamani`, `ObjectId`).** `uyarilar` koleksiyonu zamana göre soruluyor (P5), ama shard anahtarı `olay_zamani` yapılırsa her yeni uyarı en büyük değere, yani **son parçaya** yazılır. Bütün yazma yükü tek shard'a biner (sıcak shard), diğerleri boşta kalır; dengeleyici parçaları sürekli arkadan taşımak zorunda kalır. Çözüm: `{sensor_id: "hashed"}` ya da bileşik `{sensor_id: 1, olay_zamani: 1}`. Yazmalar sensörlere dağılır; "son 15 dakika" sorusu bütün shard'lara gider (dağıt-topla), ama `olay_zamani` dizini sayesinde her shard yalnızca son birkaç belgeyi okur. Aynı risk toplu yüklemede de var: günlük yazma hep "bugünün" tarihini taşıdığı için `tarih` öncelikli bir anahtar yükü tek shard'a yığardı.

**Araç: Python (MongoDB + Delta okuyan toplayıcı, matplotlib çizici).** Kibana'yı seçmedik. Kibana yalnızca Elasticsearch'teki veriyi gösterir; bu yüzden uyarıları, susan sensörleri ve sağlık tablosunu bir **üçüncü depoya** daha yazmamız gerekirdi. Bu, ikinci bir tüketici ve ikinci bir idempotentlik sorunu demek, ayrıca 16 GB'lık makinede (Docker'a 8 GB ayrılmış; `kanit/surumler.txt`) Spark akışının yanında ES + Kibana'nın birkaç GB belleği olurdu. Panonun sorduğu sorular zaten 9.1'deki erişim desenleri (P3, P4, P5): servis deposu bunlar için kuruldu ve dizinleri var. Pano o depoyu okursa veri tek yerde kalır. Grafana kitte yok. Python ise kitte hazır (araclar kapsayıcısında pymongo + DuckDB, bilgisayarda matplotlib).

**Nasıl çalışıyor** (`analiz/pano_deney.sh <etiket> <s>` hepsini birlikte başlatır; veri yolu şeması Ek C, Şekil C.2). Toplayıcı (`pano_topla.py`, araclar kapsayıcısı) 5 s'de bir MongoDB'yi ve Delta susan tablosunu okuyup `kanit/pano/veri.json`'a yazar; çizici (`pano_ciz.py`, bilgisayarda) bu dosyadan `pano.png` ve 5 s'de bir yenilenen `index.html` üretir.

- **Toplayıcı ayrı, çizici ayrı:** veri kaynağına yakın olan kapsayıcı yalnızca sorgu atar ve sonucu JSON'a yazar. Çizici hiçbir sayı hesaplamaz, JSON'daki değerleri çizer. JSON önce geçici dosyaya yazılıp `os.replace` ile değiştirilir, böylece çizici yarım dosya görmez.
- **Delta'yı doğru okumak:** susan tablosu DuckDB ile okunuyor (kitteki DuckDB'de Delta eklentisi yok). Klasördeki bütün Parquet dosyalarını okumak yanlış olurdu: 5.3'teki atomiklik deneyinde yarıda kalan bir yazma **11 yetim dosya** bırakmıştı. Toplayıcı bu yüzden önce `_delta_log/*.json`'daki `add` yollarından `remove` yollarını çıkarır ve yalnızca commit'li dosyaları okur.

**Ne gösteriyor** (Şekil 9.1):

**Tablo C.21 — Pano panelleri**

| Panel | Soru | Kaynak | Tazelik |
|---|---|---|---|
| Göstergeler | Toplam uyarı · son 60 s'de yazılan uyarı · uyarı gecikmesi (son 2 dk, p50/p95) · şu an susan sensör sayısı | `iot.uyarilar`, Delta `susan` | canlı, 5 s |
| Dakika başına uyarı | Son 15 dakikada anomali sayısı, olay zamanına göre (geç gelen olay kendi dakikasına düşer) | `iot.uyarilar` (P5: `olay_zamani` dizini) | canlı |
| Bölge başına uyarı | Son 15 dakikada anomalinin hangi bölgede yoğunlaştığı | `iot.uyarilar` | canlı |
| Son uyarılar | Son 8 anomali: sensör, bölge, titreşim, sıcaklık | `iot.uyarilar` | canlı |
| Susan sensörler | A2: zamanında ölçümü 15 s'den uzun süredir gelmeyen sensörler, ne zamandır sessiz | Delta `akis/<etiket>/susan` | canlı |
| Sensör sağlığı | Kayıp oranı en yüksek 10 sensör (14 gün) | `iot.sensorler` (P3) | toplu, günde bir |
| Bölge × saat sıcaklık | T1: bölgenin TR saatine göre ortalama sıcaklığı | `iot.bolge_profil` (P4) | toplu, günde bir |

**Ne sıklıkla güncelleniyor — ölçüldü (canlı deney `pano`, 2026-12-04, 200 olay/s × 300 s):**

**Tablo C.22 — Pano ölçümleri**

| Ölçüm | Sonuç | Kaynak |
|---|---|---|
| Yenileme aralığı | 79 tur, ardışık iki tur arası her seferinde 5,0 s | `kanit/pano/izlem.jsonl` |
| Bir turda bütün panelin verisini toplama | p50 23,8 ms · p95 43,6 ms · en çok 101,8 ms (Delta `susan` okuma p50 15,7 ms) | aynı |
| Uyarının panoya gelişi: kaynak mesajın Kafka'ya girişi → MongoDB'ye yazılması | 161 uyarı: p50 1,03 s · p95 3,89 s · p99 10,34 s. 5 s'yi aşan 7 uyarının hepsi ilk 30 s'de (Spark ısınması). İlk 30 s'den sonra 134 uyarı: p99 3,89 s, en çok 4,01 s, 5 s üstü 0 | MongoDB `yazildi − kaynak_kafka_zamani`, ham döküm `kanit/pano/uyari-varis.csv` (yüzdelikler sıra yöntemiyle) |
| Doğruluk | Kaynaktaki 161 tekil anomalinin 161'i uyarıldı, MongoDB'de 1.569 + 161 = 1.730 belge (panonun gösterdiği toplam). A2: 1 gerçek sessizlik, 1 doğru tespit, yanlış alarm 0. 30 dk watermark'lı sayım: 59.025 tekil olayın hepsi sayıldı | `kanit/akis-kontrol-pano.json` |

Panoda bir uyarıyı görmenin üst sınırı, uyarının MongoDB'ye gelişi (ısınmadan sonra ≤ 4,01 s) artı bir yenileme aralığıdır (≤ 5 s). Kartın "uyarı ≤ 5 s" hedefi **uyarı kanalı** için karşılanıyor (Kafka `uyarilar` + MongoDB, 8.4). Pano ise o kanalı 5 s'de bir okuyan bir ekran: uyarı ekranda en geç ~9 s içinde görünür. Ekranda da 5 s isteniyorsa yenilemeyi 1 s'ye indirmek ucuzdur (bir tur ~24 ms sürüyor), ya da pano Kafka `uyarilar` konusunu doğrudan dinler. Bunu yapmadık: panonun işi bakım ekibinin durumu görmesi; uyarı süresi ise uyarı kanalında ölçülüyor.

#### Ek C.19 Kirli veri tablosu, tam hâli (10.2)

Kusurlar iki kez sayıldı:

- **Akış örneği** (Adım 3): `kesif_akis.py`, Kafka `sensorler`, 300 s, 59.138 mesaj, `kanit/kesif-akis.json`.
- **Toplu veri** (Adım 6): `bicim_olcum.py`, `s3://ham/iot/`, 3.000.000 satır, `kanit/bicim-olcum.json`. Aynı eksik alan sayıları yukarıdaki DuckDB taramasıyla da çıktı.

Toplu üretimin kendi günlüğündeki "5.912 tekrar" sayısı da bizim tekrar sayımımızla birebir tutuyor (`kanit/uretici-toplu.log`). Bu, sayım yöntemimizin bağımsız bir kontrolü.

**Tablo C.23 — Kirli veri: kusur, sayı, yapılan**

| Kusur | Akış örneği (59.138 mesaj) | Toplu ham veri (3.000.000 satır) | Toplu hatta ne yaptık | Akış hattında ne yaptık (Adım 11) | Neden |
|---|---|---|---|---|---|
| `sensor_id` eksik / boş | 21 (7 + 14), %0,04 | 1.201 (571 + 630), %0,04 | **Karantina:** 1.201 satır → `s3a://islenmis/iot_karantina` | Sayımda kendi grubu olarak sayılıyor (boş sensör grubu); susan sensör dedektörü bu satırları atlıyor | Satır hiçbir sensöre bağlanamaz. Atmak yerine ayrı yerde tutuyoruz ki kaynağı (hangi gün, hangi bölge) incelenebilsin |
| `bolge` eksik / boş | 23 (13 + 10), %0,04 | 1.241 (633 + 608) | **Düzeltme:** 1.239 satır `sensorler.csv`'deki bölgeyle dolduruldu, `bolge_duzeltildi = true` (2 satır tekrar olduğu için önce atıldı) | Düzeltilmiyor; uyarı `bolge` boş olarak gidiyor, pano "(boş)" gösterir. Akışta katalog join'i yok | Bölge sensörün sabit özelliği; katalogdan kesin olarak bilinir. Bayrak, düzeltilmiş satırları ayırt etmeye yarar |
| `sicaklik`, `nem`, `titresim` eksik / boş | 74, %0,13 | 3.564 | **Tutma:** 3.560 satır, değer `null` kalıyor (4 satır tekrardı) | Sayımda sayılıyor. `titresim` boşsa uyarı üretilmiyor (`null > 1,0` doğru değil) | Satırın varlığı T2'deki veri kaybı sayımına girer; atmak sensörü olduğundan "kayıpçı" gösterirdi. Ortalamalar `null`u kendiliğinden atlar. Uydurma değer (ortalama ile doldurma) yazmıyoruz |
| Tekrar eden olay (bayt bayt aynı) | 134 fazladan mesaj, %0,227 | 5.912 fazladan satır, %0,197 | **Tam satır tekilleştirme:** 5.909 atıldı (3'ü zaten karantinadaydı) | Sayımda `dropDuplicatesWithinWatermark` (6 alanın özeti). Uyarıda MongoDB'ye `_id` = özet ile upsert. Ölçüldü: yeniden başlatmada 1.573 mesaj → 1.569 belge; pano deneyinde 161 → 161 | (`sensor_id`, `olay_zamani`) anahtarı 17 gerçek ölçümü de siliyordu (6.2); 6 alanın tamamı aynıysa tekrar sayıyoruz |
| Geç olay (Kafka'ya varış − `olay_zamani` > 1 s) | 2.893, %4,89 | — (toplu dosya olay tarihine göre bölümlü) | Sorun değil: geç olay kendi tarihinin dosyasına yazılıyor | **Watermark 30 dk:** kart deneyinde 58.983 tekil olayın, %30 geç deneyinde 59.016'nın hepsi sayıldı. 2 dk watermark %4,44 ve %25,97 kaybetti (8.3, Şekil C.4) | Kart "geç veri en fazla 30 dk" diyor; ölçülen en geç olay üç deneyde de 1.800 s'nin altında (en büyük 1.799,4–1.799,97 s; `akis-kontrol-{kart,gec03,pano}.json`) |
| Çarpık anahtar | `sensor_id` dengeli (en büyük pay %0,59); `bolge` 7 değer → 8 bölümde 2 boş, biri çift | — | Bölge sorgusunda bileşik anahtar `bolge + saat` (6.1) | Kafka anahtarı `sensor_id`, 6 bölüm: en dolu bölüm ortalamanın 1,19–1,23 katı | Ölçülen en dengeli seçenek, ikinci toplama adımı gerektirmiyor |

**Toplu temizlemenin sonucu** (`kanit/toplu-temizleme.json`): 3.000.000 → karantina 1.201 → tekrar 5.909 → **2.992.890 temiz satır** (3.000.000 − 1.201 − 5.909 = 2.992.890 ✓). Kirli satırlar ham veride 1.201 + 1.241 + 3.564 = 6.006; temizleme sonrasında 6 tanesi tekrar olarak düştüğü için düzeltilen + tutulan 1.239 + 3.560.

#### Ek C.20 Kırılma noktaları ve deney ayrıntıları (11)

**Tablo C.24 — Kırılma noktaları**

| Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? |
|---|---|---|---|
| Spark sürücü belleği (1 GB, `local[*]`) — *yaşandı, 2026-12-04* | 3 milyon satırın ham metnini `.cache()` edip `distinct()` yapmak | İş `java.lang.OutOfMemoryError: Java heap space` ile düştü (`kanit/bicim-olcum-oom.log`) | Önbelleği kaldırıp tekrarı 8 baytlık hash üzerinden saydık → iş geçti. Gerçek kümede yürütücü belleği / bölüm sayısı veriye göre ayarlanır; tüm veriyi tek süreçte tutan işlemlerden kaçınılır |
| S3 sağlık denetimi — *yaşandı, 2026-12-02* | Kapsayıcıda `localhost` → `::1`, SeaweedFS yalnızca `127.0.0.1` dinliyor | `docker compose ps`: s3 "unhealthy", Spark ve araçlar hiç başlamıyor | Denetimi `127.0.0.1`'e çevirdik (README "Kitten farklar") |
| Çıplak Parquet'e `overwrite` — *ölçüldü, 2026-12-04* | Gece işi yazarken kesilir (Ctrl+C, düğüm kaybı, bellek hatası) | Klasör boş, okuma `UNABLE_TO_INFER_SCHEMA` ile düşer; 3.000.000 satır → 0 (`kanit/atomik-parquet-2-yazarken-kesik.json`) | Tablo biçimi (Delta): aynı kesmede tablo eski sürümde kaldı, 11 yetim dosya dışında iz yok (Bölüm 5.3) |
| Kısa watermark — *ölçüldü, 2026-12-04* | Geç veri oranı artar ya da watermark "sonuç erken çıksın" diye kısaltılır | Sayım sessizce eksik kalır, hata yok; `numRowsDroppedByWatermark` artar. 2 dk watermark'ta kart oranında %4,4, 0,3 oranında %26 kayıp (`kanit/akis-kontrol-{kart,gec03}.json`) | Watermark'ı en geç gelişe göre (30 dk) koy, `numRowsDroppedByWatermark`'ı izle ve sıfırdan büyükse uyar |
| Akış işinin yeniden başlaması — *ölçüldü, 2026-12-04* | Düğüm çökmesi, sürüm yükseltme, Ctrl+C | Kapalı kalınan süre kadar uyarı gecikmesi (p99 60,5 s); Kafka uyarı konusunda 4 tekrar mesaj; A2'nin bellekteki durumu sıfırlanır, yanlış alarm (`akis-kontrol-yeniden.json`) | Checkpoint + idempotent yazma (sayım: 0 kayıp, 0 çift); idempotent tüketici; A2 durumunu checkpoint'li duruma taşımak |
| Servis deposunda dizinsiz sorgu — *ölçüldü, 2026-12-04* | Pano için yeni bir soru eklenir (ör. "şu modeldeki sensörler"), dizini unutulur | Küçük veride görünmez (3.000 belgede p99 1,6 ms). Belge sayısıyla doğrusal büyür: 60.000 belgede p99 28,8 ms; explain'de `COLLSCAN`, taranan belge = koleksiyon boyu (`kanit/servis-olcek.json`) | Her yeni erişim deseni için dizin; `explain()` ile `IXSCAN` doğrulaması; MongoDB profiler ile yavaş sorgu (> 50 ms) uyarısı |
| **Tek Kafka düğümü — *denendi, 2026-12-04 (11.1)*** | Broker durur (`docker compose stop kafka`), 106 s yanıt vermez | Üretici: `Failed to resolve 'kafka:29092'`, ama veri kaybı yok. Spark: 58–71 s sonra üç sorgu da `terminated with error` (`TimeoutException: Timeout of 60000ms`). **Süreç ayakta kalıyor**, Kafka dönse de sorgular dönmüyor: sayımın %71,3'ü ve 149 anomalinin 99'u eksik (`kanit/kirilma-deneyi-*`) | 3 düğüm, RF=3, `min.insync.replicas=2`. **Uygulandı ve yeniden ölçüldü:** `akis_is.py` artık ölü sorguda 3 koduyla çıkıyor, `analiz/gozetmen.sh` yeniden başlatıyor → en geç uyarı 350 s → 112 s (≈ kesinti süresi), kayıp ve çift yine 0 (11.1). Ayrıca `lastProgress` yaşı > 30 s ise uyarı |
| Üretici tamponu — *kodda görüldü, ölçülmedi* | Kafka, librdkafka'nın `message.timeout.ms` süresinden (varsayılan 300 s [3]) uzun kapalı kalır; ya da üretici Kafka kapalıyken kapanır (`flush(10)` yalnızca 10 s bekler) | Mesajlar **sessizce** düşer. `uretici.py` teslim bildirimi (`on_delivery`) kullanmıyor; "✓ toplam N olay" `produce()` çağrısı sayısı, Kafka'nın onayladığı sayı değil. 106 s'lik kesinti bu sınırın içinde kaldığı için kayıp olmadı | Teslim bildirimiyle hatalı mesaj sayısını tutmak ve uyarmak; `message.timeout.ms`'yi kesinti bütçesine göre ayarlamak; kapanışta kuyruk boşalana kadar `flush`; uzun kesintide yerel diske tamponlama |
| Servise yükleme atomik değil — *kodda görüldü, ölçülmedi* | Gece yüklemesi (`servis_hazirla.py` → `servis_yukle.py`) ortasında kesinti, bellek hatası ya da Mongo bağlantı kopması | `servis_yukle.py` `sensorler`, `saatlik`, `bolge_profil` koleksiyonlarını önce `drop()` eder, sonra `insert_many`: arada pano P1–P4 için **boş ya da yarım** sonuç döner, hata vermez. Ara çıktı çıplak Parquet `overwrite` ile yazıldığı için 5.3'teki kırılma burada da olabilir | Yeni koleksiyona (`saatlik_yeni`) yazıp `renameCollection(dropTarget=true)` ile tek adımda değiştirmek; ara çıktıyı Delta'ya yazmak ya da servisi doğrudan Delta'dan beslemek; yükleme sonrası belge sayısını beklenenle karşılaştırmak |

**Ne yaptık** (`analiz/kirilma.sh kirilma 300 90 90`, 2026-12-04, saatler Türkiye saati):

1. Yeni konu `sensorler-kirilma` (6 bölüm) açtık. Üretici 200 olay/s ile 300 s çalıştı. `akis_is.py` (uyarı, susan sensör, 30 dk sayım; `--uyari-durumsuz`, 8.4'teki son ayar) aynı anda çalışıyordu.
2. 90. saniyede `docker compose stop kafka` (20:16:56); 90 s sonra `docker compose start kafka`. Kafka 20:18:42'de yeniden yanıt verdi: **106 s kesinti**.
3. Akış işi bitince `akis_kontrol.py` ile Kafka'daki gerçekle karşılaştırdık (kontrol 1).
4. Ardından bir operatörün yapacağını yaptık: işi **aynı checkpoint ile** elle yeniden başlattık (20:22:39) ve yeniden karşılaştırdık (kontrol 2). `kirilma.sh`'nin otomatik yeniden başlatma dalı çalışmadı, çünkü iş ölü sorgularla "AKIS BITTI" yazmıştı; `kirilma-deneyi-zaman.txt`'deki "OPERATÖR" satırı bu yüzden betik çıktısı değil, elle eklenmiş nottur.

**Neye bakınca gördük — ve neye bakınca göremezdik:**

- **Üretici günlüğü:** her birkaç saniyede `%3|FAIL| … Failed to resolve 'kafka:29092': Name or service not known`, ama üretici durmadı ve sonunda "✓ toplam 59.045 olay" yazdı (`kirilma-deneyi-uretici.log`). Olayları kaybetmediğini ancak Kafka'daki tekil olay sayısıyla karşılaştırınca bildik; üreticinin kendi sayısı bunu kanıtlamıyor (Tablo 11.1'deki "Üretici tamponu" satırı).
- **Spark günlüğü** (`kirilma-deneyi-akis-1.log`): Kafka durduktan 58 s sonra `susan`, 62 s sonra `uyari`, 71 s sonra `sayim_30` için `ERROR MicroBatchExecution: Query … terminated with error`. İlki `TimeoutException: Timeout of 60000ms expired before the position for partition … could be determined`; Kafka istemcisinin 60 s'lik süresi doldu.
- **Asıl tehlike: hiçbir şey dışarıdan "hata" demedi.** `spark-submit` süreci çalışmaya devam etti. İlerleme satırı 10 s'de bir yazılmaya devam etti, ama sayılar 17.761'de dondu (sorgular ölü). Kafka geri geldikten 3 dk 10 s sonra iş "AKIS BITTI" yazıp düzgün bitmiş gibi kapandı. Bunu ancak günlükte `terminated with error` aratarak ya da sayılarla Kafka'yı karşılaştırarak gördük. Kafka 106 s kapalı kaldı, ama uyarılar 285 s daha (sorguların ölümünden elle yeniden başlatmaya kadar) gelmedi. Gecikmenin büyük kısmı kesintiden değil, **fark edilmemekten** geldi.
- **Checkpoint işini yaptı:** yeniden başlatılan iş, son commit'li offset'ten devam etti. Birikmiş 41.408 satırı birkaç yığında işledi (uyarı sorgusunda en yüksek 14.895 satır/s; `kirilma-deneyi-ilerleme-2.json`). Sayım `MERGE` ile idempotent olduğu için hiçbir grup iki kez sayılmadı. Uyarı konusunda tekrar da yok: ilk çalıştırmanın commit'lediği yığınlar yeniden yazılmadı.
- **Olay zamanı seçiminin getirisi:** A2 dedektörü "şimdiki zaman" yerine görülen en büyük olay zamanını saat olarak kullanıyor (8.6). Hat sustuğunda saat de durdu; 200 sensörün hepsi aynı anda "sustu" denmedi.

**Gerçek bir sistemde ne yapardık:**

1. **Kafka'yı tek düğüm bırakmazdık:** 3 broker, RF=3, `min.insync.replicas=2`, üreticide `acks=all`. Bir broker kaybında bölüm lideri başka düğüme geçer, akış işi zaman aşımına bile düşmez.
2. **Ölü sorgu sessiz kalmasın:** akış işi "bir sorgu düşerse süreç de hata koduyla çıksın" diye yazılmalı, süreç de onu yeniden başlatan bir gözetmen altında çalışmalı (systemd `Restart=on-failure`, Kubernetes). Checkpoint ve idempotent yazmalar sayesinde otomatik yeniden başlatma güvenli: bu deneyde elle yaptığımız yeniden başlatma 0 kayıp, 0 çift verdi. **Bunu uyguladık ve deneyi tekrarladık** (aşağıda).
3. **"Veri akıyor mu" diye izlerdik:** hata iletisine güvenmek yetmiyor. Her sorgunun `lastProgress` zamanını ve Kafka tüketici gecikmesini (son offset − işlenen offset) izler, 30 s'den eski ilerleme ya da büyüyen gecikme için alarm kurardık. Uyarı kanalında 5 s hedefi varken 285 s fark edilmeyen bir kesinti kabul edilemez.
4. **Üreticide teslim bildirimi:** `on_delivery` ile Kafka'nın onaylamadığı mesajları sayar ve uyarırdık. "Gönderdim" sayısı ile "Kafka aldı" sayısı ayrı tutulmalı.

**Düzeltme ve ikinci deney** (`GOZETMEN=1 bash ../analiz/kirilma.sh kirilma2 300 90 90`, aynı gün, aynı senaryo):

- **`kit/is/akis_is.py`:** 2 s'de bir sorguların durumuna bakıyor. Hata ile biten bir sorgu varsa `SORGU DUSTU <ad>` yazıp diğerlerini durduruyor ve **3 çıkış koduyla** çıkıyor. Bekleme döngüsünde ("toplamlar değişmiyor mu") ölü sorgu da görülüyor; önceki sürüm burada "durdu" sanıp "AKIS BITTI" yazıyordu.
- **`analiz/gozetmen.sh`:** işi çalıştırır; çıkış kodu 0 değilse 10 s bekler ve aynı argümanlarla, aynı checkpoint ile yeniden başlatır. `--sure` her seferinde kalan süreye göre verilir.

Zaman çizelgesi Ek C, Tablo C.5'te: Kafka 20:52:09'da durdu; iş #1 susan sorgusu düşünce 3 koduyla çıktı, iş #2 Kafka hâlâ kapalıyken yine düştü, iş #3 Kafka dönünce (20:53:55) sonuna kadar çalıştı ve 0 koduyla bitti (`kirilma-deneyi-gozetmen-zaman.txt`). Elle hiçbir müdahale olmadı. Sonuç (`kanit/kirilma-deneyi-gozetmen-kontrol.json`, `-uyarilar.csv`):

Gözetmenle en geç uyarı (112 s), Kafka'nın kapalı kaldığı süreye (106 s) yaklaştı. Tek broker'lı bir sistemde bundan iyisi olamaz, çünkü veri Kafka'ya ulaşmadan işlenemez. Aradaki ~6 s, Kafka'nın açılıp üreticinin biriktirdiği mesajları alması ve birikmiş verinin işlenmesi. İş #3, Kafka dönmeden 4 s önce zaten çalışıyordu; yeniden başlatma bu sefer gecikmeye eklenmedi. Kesintiden sonraki uyarılar da hemen kartın 5 s sınırına döndü. 5 s sınırını **kesinti sırasında** da tutmanın tek yolu, kesintinin hiç olmaması: 3 broker ve RF=3 (madde 1). Bunu kitte (tek düğüm) ölçemeyiz.

Not: (b)'deki iş #2, Kafka yanıt vermeden 34 s önce başladı (17:53:21 ↔ 17:53:55 UTC, `kirilma-deneyi-gozetmen-zaman.txt`) ve 20 s sonra yine düştü. Gözetmenin "hemen yeniden dene" davranışı, uzun bir kesintide her ~30 s'de bir boşuna Spark açar. Gerçek sistemde yeniden denemeler arasına artan bekleme (10 s, 20 s, 40 s…) koyardık.

### Ek D — Kanıt dizini

Her ölçümün kaynak dosyası ve onu üreten komut `kanit/README.md`'de listeli; bütün ölçümler tek tabloda `kanit/olcumler.csv` (ne, kaç kez, sonuç, yöntem). Sistemi sıfırdan kurup aynı deneyleri yeniden çalıştırma adımları kök `README.md`'de.
