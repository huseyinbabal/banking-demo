# Uygulama Planı: FAST Havale Sistemi — V1

Kaynak spec: `SPEC.md` ve onu değiştiren `SPEC-temporal.md` (metinde "T"; çelişirlerse o geçerlidir). Aşama 6: `SPEC-hisse.md`. Aşama 7: `SPEC.md` 18. bölüm. Aşama 8: `SPEC.md` 19. bölüm. Aşama 9: `SPEC.md` 20. bölüm. Aşama 10: `SPEC.md` 21. bölüm. Aşama 11 ve 12: `SPEC.md` 22. bölüm

Görevler GitHub Issues'da izlenir: [huseyinbabal/banking-demo](https://github.com/huseyinbabal/banking-demo/issues). Durum, kabul kriterleri ve doğrulama adımları oradadır; bu dosya yalnızca sırayı, teknik kararları ve riskleri tutar. `tasks/todo.md` yoktur.

## Yaklaşım

Önce sözleşmeler ve örnek bir servis (fraud), sonra diğer katılımcılar, sonra gerçek beş servisle mutlu yol. Hata senaryoları çalışan mutlu yolun üstüne, spec'teki gruplarla eklenir. Çökme testleri en sondadır; dayandıkları Temporal altyapısı #11 ile gelir.

## Bağımlılıklar

```mermaid
flowchart LR
    1 --> 3
    2 --> 3
    3 --> 4 --> 5 --> 12
    3 --> 6 --> 7 --> 12
    3 --> 8 --> 12
    3 --> 9 --> 10 --> 11 --> 12
    11 --> 32
    12 --> 13 --> 14 --> 15 --> 16
    16 --> 17 --> 19
    16 --> 18 --> 19
    32 --> 18
    16 --> 33 --> 20
    19 --> 20
    44 --> 45
    45 --> 46
    44 --> 47
    44 --> 48
    48 --> 49
    33 --> 49
    49 --> 50
    46 --> 51
    47 --> 51
    50 --> 51
    18 --> 51
    51 --> 52
    43 --> 52
    19 --> 52
    52 --> 53
    20 --> 53
    58 --> 59 --> 60 --> 61 --> 62 --> 63 --> 64
    64 --> 20
    61 --> 47
    62 --> 49
    69 --> 70 --> 72
    69 --> 71 --> 72
    71 --> 73 --> 74
    72 --> 74 --> 76
    71 --> 75 --> 76
    76 --> 77
    77 --> 61
    77 --> 44
    77 --> 19
    77 --> 20
    73 --> 43
    87 --> 88 --> 91
    87 --> 89 --> 90 --> 91
    125 --> 126 --> 127
    131 --> 132
    132 --> 133
    132 --> 134
    133 --> 136
    135 --> 136
    134 --> 137
    136 --> 137
    137 --> 138
    138 --> 141
    183 --> 185
    184 --> 185
    185 --> 186 --> 187
```

#1-#20, #32, #33, #43-#53, #58-#64, #69-#77, #131-#134, #136-#138, #155-#162, #164, #183, #184 ve #185 tamamlandı.

**Sıradaki görev: #186.** #185'in sürümü kümede çalışmadan birleştirilmez. Aşama 13 (Schema Registry) #163'ün önüne alındı. Aşama 12 öne alındı (2026-12-25); #141 ondan sonradır. `v1.0.0-rc.2` `testing`'dedir; Flux sürümü kendisi seçip `main`'e yazdı. #135 servisler kümeye önce çıksın diye sonraya bırakıldı ve #140'ın `testing` kısmı öne alındı (2026-12-24). Vault `testing`'de kuruludur, servisler henüz kullanmaz. Aşama 11 (Kubernetes) öne alındı (2026-12-24); #126 ve #127 bekletiliyor, #125'in PR'ı açık. Aşama 1-8 bitti; #91 depo ayarıdır, onay ister ve bu sırayı bekletmez.

**Paralel yapılabilir:** #11 bitince #12 ile #32; #16 bitince #17, #18 ve #33. #13-#16 aynı workflow kodunu değiştirdiği için sıralıdır. Aşama 8'de #69 bitince #70 ile #71, #71 bitince #73 ile #75 paraleldir; `transfer` geçişleri (#72, #74, #76) sıralıdır. Aşama 7 sıralıdır; her görev bir öncekinin kanıtına dayanır. #44 bitince #45 ve #48, #61 de bitince #47 paraleldir.

**Aşama 9 (CI) öne alındı (2026-12-23):** #87-#90 tamamlandı; yukarıdaki sıra devam eder. #91 depo ayarıdır ve en az üç gerçek PR bekler, başka görevi durdurmaz.

**Aşama 11 (Kubernetes) Aşama 10'a bağlı değildir.** #135 hiçbir şeyi beklemez; #132 bitince #133 ile #134 paraleldir.

## Görevler

Liste yapılış sırasındadır: önce Aşama 12, sonra Aşama 11, sonra Aşama 10, sonra Aşama 9, sonra Aşama 8, sonra Aşama 7'nin kalanı, sonra diğer açık görevler.

### [Aşama 13: Schema Registry ve Protobuf olaylar](https://github.com/huseyinbabal/banking-demo/milestone/13) — öncelikli

Kaynak: `SPEC-schema-registry.md`. #163'ten öncedir (2026-12-25). Mesaj kaybolmasın diye iki sürüm etiketi gerekir.

1. [#183](https://github.com/huseyinbabal/banking-demo/issues/183) `.proto` sözleşmeleri ve Apicurio + Debezium kanıtı; başarısızsa spec yeniden konuşulur
2. [#184](https://github.com/huseyinbabal/banking-demo/issues/184) registry `testing`'de (1 ile paralel yapılabilir)
3. [#185](https://github.com/huseyinbabal/banking-demo/issues/185) `notification` iki biçimi de okur, Debezium baytları taşır (önce: #183, #184)
4. **Kontrol noktası:** birinci etiket kümede, bildirimler oluşuyor
5. [#186](https://github.com/huseyinbabal/banking-demo/issues/186) `transfer` Protobuf yazar (önce: #185 kümede)
6. **Kontrol noktası:** ikinci etiket kümede
7. [#187](https://github.com/huseyinbabal/banking-demo/issues/187) kümede sınama ve belgeler (önce: #186)

### [Aşama 12: Gözlem, sırlar ve ağ dayanıklılığı](https://github.com/huseyinbabal/banking-demo/milestone/12)

Kaynak: `SPEC.md` 22. bölüm; her görev kendi kısmını ekler. #156-#158'in kümede görünmesi yeni bir sürüm etiketi ister.

1. [#155](https://github.com/huseyinbabal/banking-demo/issues/155) Tempo kurulumu
2. [#156](https://github.com/huseyinbabal/banking-demo/issues/156) servislerin HTTP, gRPC ve veritabanı izleri (önce: #155)
3. [#157](https://github.com/huseyinbabal/banking-demo/issues/157) Temporal workflow izleri (önce: #156)
4. [#158](https://github.com/huseyinbabal/banking-demo/issues/158) outbox ve Kafka üzerinden kopmayan iz, service graph (önce: #157)
5. [#159](https://github.com/huseyinbabal/banking-demo/issues/159) PostgreSQL, JVM ve servis panoları
6. [#160](https://github.com/huseyinbabal/banking-demo/issues/160) Loki ve Alloy (önce: #155)
7. [#161](https://github.com/huseyinbabal/banking-demo/issues/161) External Secrets ve Vault
8. [#162](https://github.com/huseyinbabal/banking-demo/issues/162) Alertmanager ve Slack (önce: #159, #161)
9. [#163](https://github.com/huseyinbabal/banking-demo/issues/163) waypoint, retry ve circuit breaker: retry kısmı bitti (#166), circuit breaker kaldı
10. [#164](https://github.com/huseyinbabal/banking-demo/issues/164) Kafka'da SCRAM ve ACL

### [Aşama 10: Müşteri uygulamasıyla contract test](https://github.com/huseyinbabal/banking-demo/milestone/10)

Kaynak: `SPEC.md` 21. bölüm. İlk görev tek senaryoyu iki taraftan ve CI'da çalıştırır; sonrakiler senaryo ekler. Üçü de `ConsumerContractBase`'i değiştirdiği için sıralıdır.

1. [#125](https://github.com/huseyinbabal/banking-demo/issues/125) Havale başlatma iki taraftan doğrulanır
2. [#126](https://github.com/huseyinbabal/banking-demo/issues/126) Havalenin hataları ve sorgusu (önce: #125)
3. [#127](https://github.com/huseyinbabal/banking-demo/issues/127) Hisse emri (önce: #126)

Kontrol noktası 1 (#125 sonrası): contract testi `clean` olmadan da çalışır (AC-84) ve CI kaydında görünür. Sözleşmenin biçimi gözden geçirilir; kalan senaryolar onu izler.

Kontrol noktası 2 (#127 sonrası): AC-80..AC-84 yeşil; 21.2'deki her satırın sözleşmesi vardır.

### [Aşama 11: Kubernetes ve GitOps](https://github.com/huseyinbabal/banking-demo/milestone/11)

Kaynak: `SPEC.md` 22. bölüm. Birlikte denenmemiş parçalar (senkron PostgreSQL, slot failover'ı, Temporal'ın şeması) servislerden önce kanıtlanır. `testing` tamamlanmadan `prod` açılmaz.

1. [#131](https://github.com/huseyinbabal/banking-demo/issues/131) Flux kümeyi depodan kurar
2. [#132](https://github.com/huseyinbabal/banking-demo/issues/132) PostgreSQL kümesi ve ayrı veritabanları (önce: #131)
3. [#133](https://github.com/huseyinbabal/banking-demo/issues/133) Kafka ve failover'dan sağ çıkan Debezium (önce: #132)
4. [#134](https://github.com/huseyinbabal/banking-demo/issues/134) Temporal PostgreSQL üzerinde (önce: #132)
5. [#135](https://github.com/huseyinbabal/banking-demo/issues/135) Sorgu ortasında kopan veritabanı bağlantısı 503 dönsün
6. [#136](https://github.com/huseyinbabal/banking-demo/issues/136) CI: ilk sürüm adayı ve herkese açık imajlar (önce: #133, #135)
7. [#137](https://github.com/huseyinbabal/banking-demo/issues/137) altı servis testing'de (önce: #134, #136)
8. [#138](https://github.com/huseyinbabal/banking-demo/issues/138) bildirimler ve dayanıklılık betiği (önce: #137)
9. [#139](https://github.com/huseyinbabal/banking-demo/issues/139) prod ortamı: şimdilik yapılmıyor, kapatıldı (2026-12-24)
10. [#140](https://github.com/huseyinbabal/banking-demo/issues/140) rc testing'e, kararlı sürüm prod'a kendiliğinden çıkar: `testing` kısmı çalışıyor, `prod` kısmı yapılmıyor, kapatıldı (2026-12-24)
11. [#141](https://github.com/huseyinbabal/banking-demo/issues/141) sıfırdan kurulum, README ve spec (önce: #138)

Kontrol noktası 1 (#133 ve #134 sonrası): failover'da commit edilmiş satır ve olay kaybolmaz. İlk denemede arka arkaya failover'lar slot'u sildi, connector durdu; `when_needed` eksik olayları geri getirdi. Düzeltmeden sonraki tekrar denemesi depo sahibinin kararıyla #138'e bırakıldı (2026-12-24); servislere geçiş onu beklemez.

Kontrol noktası 2 (#136): `v1.0.0-rc.1` etiketini göndermek ve paketleri herkese açmak depo sahibinin onayıyladır; açma geri alınamaz.

Kontrol noktası 3 (#138 sonrası): AC-87..AC-92 `testing`'de yeşildir; sonuçlar gözden geçirilir.

Kontrol noktası 4 (#141 sonrası): `prod` ile ilgili olanlar dışında AC-85..AC-98 doğrulanmıştır.

### [Aşama 9: CI (GitHub Actions)](https://github.com/huseyinbabal/banking-demo/milestone/9) — öncelikli

Kaynak: `SPEC.md` 20. bölüm. Her görevin sonunda çalışan bir iş akışı vardır; sonraki görev ona bir iş ekler.

1. [#87](https://github.com/huseyinbabal/banking-demo/issues/87) Lint ve değişen servisin testi
2. [#88](https://github.com/huseyinbabal/banking-demo/issues/88) Coverage tablosu ve PR yorumu (önce: #87)
3. [#89](https://github.com/huseyinbabal/banking-demo/issues/89) Uçtan uca testler `main`'de (önce: #87)
4. [#90](https://github.com/huseyinbabal/banking-demo/issues/90) Docker imajları ve GHCR (önce: #87, #89)
5. [#91](https://github.com/huseyinbabal/banking-demo/issues/91) `ci` kontrolünü birleştirme için zorunlu yap (önce: #88, #90; en az üç gerçek PR sonra)

Kontrol noktası 1 (#87 sonrası): beş servisin testi GitHub makinesinde yeşildir. Süreye bağlı düşen test varsa önce o düzeltilir, tekrar denemeyle geçilmez.

Kontrol noktası 2 (#90 sonrası): GHCR'dan çekilen imajlar Mac'te açılır; paketlerin herkese açılıp açılmayacağına depo sahibi karar verir.

Kontrol noktası 3 (#91 öncesi): üç gerçek PR'da `ci` kod hatası dışında kırmızı olmamıştır; kural depo sahibinin onayıyla açılır.

### [Aşama 8: Servisler arası gRPC](https://github.com/huseyinbabal/banking-demo/milestone/8) — öncelikli

Kaynak: `SPEC.md` 19. bölüm. Servis servis ilerler: katılımcı gRPC'yi REST'in yanında açar, `transfer` ona geçer, REST uçları en sonda silinir. Her görevin sonunda sistem çalışır.

1. [#69](https://github.com/huseyinbabal/banking-demo/issues/69) Sözleşmeler: `.proto` dosyaları ve kod üretimi
2. [#70](https://github.com/huseyinbabal/banking-demo/issues/70) Transfer: gRPC kanalı ve cevap sınıflandırma (önce: #69)
3. [#71](https://github.com/huseyinbabal/banking-demo/issues/71) Fraud: gRPC sunucusu (önce: #69)
4. [#72](https://github.com/huseyinbabal/banking-demo/issues/72) Transfer: fraud kontrolü gRPC ile (önce: #70, #71)
5. [#73](https://github.com/huseyinbabal/banking-demo/issues/73) Account: gRPC sunucusu (önce: #71)
6. [#74](https://github.com/huseyinbabal/banking-demo/issues/74) Transfer: bloke, capture ve release gRPC ile (önce: #72, #73)
7. [#75](https://github.com/huseyinbabal/banking-demo/issues/75) Fast-gateway: gRPC sunucusu (önce: #71)
8. [#76](https://github.com/huseyinbabal/banking-demo/issues/76) Transfer: FAST gönderimi ve sorgusu gRPC ile (önce: #74, #75)
9. [#77](https://github.com/huseyinbabal/banking-demo/issues/77) Servisler arası REST uçlarını kaldır (önce: #76)

Kontrol noktası 1 (#70 sonrası): AC-62 yeşildir; "bağlanılamadı" ile "istek işlendi, bağlantı koptu" ayrılamıyorsa geçişe başlanmaz.

Kontrol noktası 2 (#72 sonrası): ilk gerçek geçiş gözden geçirilir; sunucu ve test kalıbı diğer servislere örnek olarak onaylanır.

Kontrol noktası 3 (#76 sonrası, REST silinmeden): AC-62..AC-67 yeşildir; belirsiz FAST sonucunda release çağıran yol yoktur.

### [Aşama 7: Bildirim Kafka üzerinden](https://github.com/huseyinbabal/banking-demo/milestone/7)

Kalan görevler Aşama 8'den sonra, Aşama 6'dan önce yapılır. Kaynak: `SPEC.md` 18. bölüm.

1. [#58](https://github.com/huseyinbabal/banking-demo/issues/58) Transfer: havale sonucunu olay olarak outbox'a yaz
2. [#59](https://github.com/huseyinbabal/banking-demo/issues/59) Kafka ve Debezium: olay outbox'tan topic'e ulaşır (önce: #58)
3. [#60](https://github.com/huseyinbabal/banking-demo/issues/60) Notification: bildirimi Kafka'dan oluştur (önce: #59)
4. [#61](https://github.com/huseyinbabal/banking-demo/issues/61) Notification: bozuk mesaj ve veritabanı kesintisi (önce: #60, #77)
5. [#62](https://github.com/huseyinbabal/banking-demo/issues/62) Transfer: bildirim çağrısını workflow'dan çıkar (#61'den önce yapıldı)
6. [#63](https://github.com/huseyinbabal/banking-demo/issues/63) Uçtan uca: bildirim yolundaki servisler kapalıyken havale (önce: #61, #62)
7. [#64](https://github.com/huseyinbabal/banking-demo/issues/64) Eski bildirim ucunu ve `notificationStatus`'u kaldır (önce: #63)

Kontrol noktası 1 (#59 sonrası): bir havalenin olayı gerçek Debezium ile `transfer.events`'te görülür. Çalışmazsa sürüm kararı burada verilir, #60'a geçilmez.

Kontrol noktası 2 (#61 sonrası): bildirim iki yoldan da gelir ve teke iner; hata tablosu (18.3.4) yeşildir. REST çağrısı istek üzerine bundan önce, #60 ile birlikte kapandı (#62); #61 bitene kadar `notification-db` kesintisi ya da bozuk mesaj bir bildirimi atlatabilir.

Kontrol noktası 3 (#64 sonrası): AC-52..AC-60 yeşil, `v1-*` geçmişleri değişmeden oynatılır.

### [Aşama 1: Temel](https://github.com/huseyinbabal/banking-demo/milestone/1)

- [#1](https://github.com/huseyinbabal/banking-demo/issues/1) Maven iskeleti ve ayağa kalkan fraud servisi
- [#2](https://github.com/huseyinbabal/banking-demo/issues/2) OpenAPI 3.1 sözleşmeleri
- [#3](https://github.com/huseyinbabal/banking-demo/issues/3) Fraud kontrolü (önce: #1, #2)

Kontrol noktası: `./mvnw clean verify` temiz geçer; beş sözleşme gözden geçirilip onaylanır; fraud servisi kalıbı (test düzeni, hata biçimi, sözleşme testi) diğer servislere örnek olarak onaylanır.

### [Aşama 2: Katılımcılar](https://github.com/huseyinbabal/banking-demo/milestone/2)

- [#4](https://github.com/huseyinbabal/banking-demo/issues/4) Account: bakiye blokesi (önce: #3)
- [#5](https://github.com/huseyinbabal/banking-demo/issues/5) Account: capture ve release (önce: #4)
- [#6](https://github.com/huseyinbabal/banking-demo/issues/6) Fast-gateway: ödeme ve sorgulama (önce: #3)
- [#7](https://github.com/huseyinbabal/banking-demo/issues/7) Fast-gateway: cevap vermeyen modlar (önce: #6)
- [#8](https://github.com/huseyinbabal/banking-demo/issues/8) Notification servisi (önce: #3)

Kontrol noktası: dört katılımcının testleri geçer; AC-28..AC-32 yeşil; SPEC 5.3 bloke durum tablosunun her hücresi test edilmiştir.

### [Aşama 3: Mutlu yol](https://github.com/huseyinbabal/banking-demo/milestone/3)

- [#9](https://github.com/huseyinbabal/banking-demo/issues/9) Transfer: havale başlatma ve sorgulama (önce: #3)
- [#10](https://github.com/huseyinbabal/banking-demo/issues/10) Transfer: katılımcı istemcileri ve cevap sınıflandırma (önce: #9)
- [#11](https://github.com/huseyinbabal/banking-demo/issues/11) Transfer: Temporal ile mutlu yol (önce: #10)
- [#12](https://github.com/huseyinbabal/banking-demo/issues/12) Compose ortamı ve uçtan uca mutlu yol (önce: #5, #7, #8, #11)
- [#32](https://github.com/huseyinbabal/banking-demo/issues/32) Transfer: workflow başlatma güvencesi (önce: #11)

Kontrol noktası: `docker compose up --build -d --wait` sonrası elle yapılan havale COMPLETED olur ve Temporal arayüzünde görünür; AC-01 gerçek beş servisle yeşil. Hata senaryolarına geçmeden insan onayı.

### [Aşama 4: Hata senaryoları](https://github.com/huseyinbabal/banking-demo/milestone/4)

- [#13](https://github.com/huseyinbabal/banking-demo/issues/13) İş retleri ve release telafisi (önce: #12)
- [#14](https://github.com/huseyinbabal/banking-demo/issues/14) Geçici hatalarda tekrar ve vazgeçme (önce: #13)
- [#15](https://github.com/huseyinbabal/banking-demo/issues/15) Timeout: sonucu belirsiz çağrılar (önce: #14)
- [#16](https://github.com/huseyinbabal/banking-demo/issues/16) Pivottan sonrası, telafi hataları ve inceleme durumu (önce: #15)

Kontrol noktası: AC-03..AC-24 ve AC-42 yeşil; SPEC 4.2 karar tablosu ile workflow kodu birlikte gözden geçirilir. Belirsiz FAST denemesi varken release çağıran yol yoktur.

### [Aşama 5: Çökme ve tutarlılık](https://github.com/huseyinbabal/banking-demo/milestone/5)

- [#17](https://github.com/huseyinbabal/banking-demo/issues/17) Çökmeden sonra devam etme (önce: #16)
- [#18](https://github.com/huseyinbabal/banking-demo/issues/18) Birden fazla orchestrator örneği (önce: #16, #32)
- [#33](https://github.com/huseyinbabal/banking-demo/issues/33) Kayıtlı workflow geçmişleriyle uyumluluk testi (önce: #16)
- [#19](https://github.com/huseyinbabal/banking-demo/issues/19) Uçtan uca kritik hatalar (önce: #17, #18, #77)
- [#20](https://github.com/huseyinbabal/banking-demo/issues/20) Genel tutarlılık testi, README ve spec birleştirme (önce: #19, #33, #64, #77)

Kontrol noktası: AC-01..AC-43 (AC-24 hariç) ve AC-52..AC-68'in her biri en az bir testle eşleşir; `./mvnw clean verify` temiz geçer; son inceleme.

### [Aşama 6: Hisse alımı](https://github.com/huseyinbabal/banking-demo/milestone/6)

- [#43](https://github.com/huseyinbabal/banking-demo/issues/43) Account: üç örnekle eş zamanlı bloke (önce: #73)
- [#44](https://github.com/huseyinbabal/banking-demo/issues/44) Hisse alımı sözleşmeleri (önce: #77)
- [#45](https://github.com/huseyinbabal/banking-demo/issues/45) Stock servisi: emir ve sorgulama (önce: #44)
- [#46](https://github.com/huseyinbabal/banking-demo/issues/46) Stock servisi: cevap vermeyen modlar (önce: #45)
- [#47](https://github.com/huseyinbabal/banking-demo/issues/47) Notification: hisse emri sonucu (önce: #44, #61)
- [#48](https://github.com/huseyinbabal/banking-demo/issues/48) Transfer: hisse emri başlatma ve sorgulama (önce: #44)
- [#49](https://github.com/huseyinbabal/banking-demo/issues/49) Transfer: hisse alımı mutlu yol (önce: #48, #33, #62)
- [#50](https://github.com/huseyinbabal/banking-demo/issues/50) Transfer: hisse alımında hatalar (önce: #49)
- [#51](https://github.com/huseyinbabal/banking-demo/issues/51) Compose: üçer örnek ve uçtan uca hisse alımı (önce: #46, #47, #50, #18)
- [#52](https://github.com/huseyinbabal/banking-demo/issues/52) Uçtan uca: FAST ve hisse aynı bakiyeyi paylaşır (önce: #51, #43, #19)
- [#53](https://github.com/huseyinbabal/banking-demo/issues/53) Hisse spec'ini ana spec'e işleme (önce: #52, #20)

Kontrol noktası: AC-44..AC-51 yeşil; üç orchestrator ve üç account ile aynı anda gelen 200 istekte bakiye aşılmaz.

## Teknik kararlar

Geçici bir projede Java 25 ve Spring Boot 4.1.2 ile denendi (2026-12-22):

| Karar | Gerekçe |
|---|---|
| Sözleşme testi: `com.networknt:json-schema-validator` 3.0.9 | OpenAPI 3.1 şemaları JSON Schema 2020-12'dir. Araç `contracts/*.yaml` içindeki şemayı doğrudan kullanır; `$ref`, `null` olabilen alan, desen ve fazla alan kontrolü çalıştı. Yalnızca gövdeyi doğrular; durum kodunu test ayrıca kontrol eder. |
| HTTP istemcisi: `RestClient` + JDK `HttpClient` | Bağlantı reddi (`ConnectException`), bağlantı timeout'u (`HttpConnectTimeoutException`) ve cevap timeout'u (`HttpTimeoutException`) ayrı tiplerle gelir. `HttpURLConnection` tabanlı istemci iki timeout'u aynı tiple bildirdiği için elendi. |
| `jdk.httpclient.redirects.retrylimit=1` | Bağlantı koptuğunda JDK istemcisi `GET`'i kendiliğinden ikinci kez gönderdi. Bu ayarla tek istek gitti. `PUT` ve `POST` zaten tekrarlanmadı. İlk istemciden önce ayarlanmalıdır. |
| WireMock standalone 3.13.3 | Gecikme ve bağlantı koparma Spring Boot 4.1.2 ile sorunsuz çalıştı. 4.x henüz beta. |
| Temporal: `temporal-spring-boot-starter` 1.42.0, sunucu `temporalio/temporal:1.11.0` | Java 25 ve Spring Boot 4.1.2 ile gerçek sunucuda çalıştı. Zaman aşımı workflow'a ayrı bir hata olarak ulaşıyor, aynı kimlik ikinci kez başlatılamıyor, testte beklemeler atlanabiliyor (T 4). |
| gRPC kod üretimi: `protobuf-maven-plugin`, ayarı üst `pom.xml`'de | `protoc` ve gRPC eklentisinin sürümlerini Spring Boot yönetir. Kaynak `contracts/`'tır; katılımcı kendi dosyasını `includes` ile seçer. Mac'te ve Linux Docker imajında denendi (#69). |
| Coverage: JaCoCo 0.8.16 | Java 25 ile beş serviste çalıştı. Üretilen gRPC kodu sayılmazsa satır %96,7-98,3 (SPEC 20.4). |
| İmaj: `docker buildx bake` + `compose.yaml` | İki servis ve iki mimari tek Maven derlemesiyle çıktı; derleme katmanı `--platform=$BUILDPLATFORM` ister. |
| Contract test: Spring Cloud Contract 5.0.3, REST Assured 7.0.1 | İki taraf da çalıştı (2026-12-24). Contract'ın getirdiği REST Assured 5.5.7, Groovy 5 ile gövdesiz istekte düşer. `incrementalContractTests=false` olmadan üretilen testler bazen sessizce atlanır (SPEC 21.4). |
| Testcontainers 2 + `postgres:18-alpine` + Flyway | Birlikte açıldı ve migration çalıştı. |

Denenmemiş tasarım kararları:

- GitOps görevleri birleşmeden denenir: `FluxInstance`'ın izlediği dal geçici olarak PR dalına çevrilir, birleştikten sonra `main`'e döner. Denemeler depo sahibinin yerel `banking-gitops` kümesinde yapılır.
- Kararlar workflow kodundadır ve `TestWorkflowEnvironment` ile sınanır. Ayrı bir `SagaDecider` ve `saga` tablosu yoktur.
- FAST gönderimi her zaman tek denemelik activity'dir. Belirsiz sonuç ayrı bir activity'ye geçer ve geri dönmez (T 3.4).
- Hata yolları gelene kadar (#13-#16) başarılı olmayan her adım havaleyi incelemeye alır; release yapılmaz.
- `e2e-tests`, `compose.yaml`'ı değil Testcontainers'ı kullanır; geliştiricinin açık ortamıyla port çakışmaz.
- Aynı bakiyeyi paylaşan işlemler `account`'taki satır kilidiyle sıraya girer; Redis yoktur (`SPEC.md` 5.4).
- `account` örneklerine yük, istemcideki `round_robin` ile dağılır (19.3.4, #74); örneklere elle yönlendirme gerekmez.
- gRPC'de "bağlanılamadı", hatanın neden zincirindeki `ConnectException` ya da `UnknownHostException` ile anlaşılır. grpc-java 1.84.1 ile gerçek bağlantılarda ölçüldü (19.3.3); belgelenmiş bir söz olmadığından `ParticipantGrpcIT` her derlemede sınar.
- gRPC sunucu kalıbı `fraud`'dadır: `@GrpcService`, `@GrpcAdvice`, testlerde rastgele port. `@GrpcAdvice` sınıfı ve metotları `public` olmalıdır; değilse Spring gRPC her hatayı `INTERNAL` yapar (#71).
- `transfer`'in gRPC istemcisi `spring-boot-starter-grpc-client`'tır, `grpc-netty-shaded` ile (19.4). Yeni katılımcı için adres `spring.grpc.client.channel.<ad>.target`'a yazılır (#72).
- Havale kimliği `x-transfer-id` ile gider. Sunucudaki interceptor en dışta (`HIGHEST_PRECEDENCE`) durmalıdır; yoksa hata satırları kimliksiz kalır (#72).
- Bildirim yolu taşınırken REST ve Kafka bir süre birlikte çalışacaktı (#60-#61); istek üzerine REST çağrısı #60 ile aynı PR'da kalktı. Sürmekte olan eski havalelerin bildirimi kaybolmaz: olayları eski bildirim adımında `outbox`'a yazılır.
- Debezium yalnızca `e2e-tests`'te açılır; `transfer` testleri `outbox` satırına, `notification` testleri gerçek Kafka'ya bakar (18.5).

## Riskler

| Risk | Etki | Önlem |
|---|---|---|
| Failover'dan sonra Debezium'un slot'u bulamaması ya da olay atlaması | Yüksek | Slot replikalara kopyalanır, kaybolursa `outbox` baştan okunur. #138 tekrarlanan failover'larla kanıtlar. |
| Docker Desktop'ın belleğinin iki ortama yetmemesi | Orta | #139 ölçer; en az 32 GB verilir, yetmezse `testing` küçültülür (22.6). |
| Kopan bağlantıyı "işlenmedi" saymanın commit edilmiş bir blokeyi gizlemesi | Yüksek | #135 commit anındaki kopmayı belirsiz bırakır ve ayrıca sınar. |
| Üretilen contract testlerinin hiç çalışmadığı hâlde derlemenin yeşil kalması | Yüksek | AC-84, #125'te art arda koşularak denenir. |
| Belirsiz bir hatanın `NOT_PROCESSED` sayılması: giden paranın blokesi kalkar | Yüksek | Sınıflandırma #10'da tek başına kanıtlanır. Tanınmayan her hata `UNKNOWN` sayılır. #15'te gönderim sonuçlarının bütün sıralamaları denenir (AC-42). |
| İstisna zincirinin sarmalanması: yukarıdaki ayar bağlantı reddini `IOException` içine koyuyor | Yüksek | Sınıflandırıcı en dıştaki nedene değil tüm zincire bakar. `HttpConnectTimeoutException`, üst tipi `HttpTimeoutException`'dan önce kontrol edilir. |
| FAST gönderiminde Temporal'ın otomatik tekrarının açık kalması: çökmeden sonra ödeme sorgulanmadan yinelenir | Yüksek | Bütün activity'lerin tekrar ayarı açıkça yazılır, varsayılana bırakılmaz (varsayılan sınırsız tekrardır). #17 çökmeden sonra ilk çağrının `GET` olduğunu kanıtlar. |
| Workflow kodunun aynı geçmişle farklı karar vermesi: süren havaleler durur | Orta | Workflow'da saat, rastgelelik, HTTP ve veritabanı yoktur. #33 kayıtlı geçmişleri yeniden oynatır. |
| Havale yazılıp workflow'un başlamaması | Yüksek | #32'nin tamamlama görevi; #32 bitene kadar bu açık bilinir. |
| Tekrar beklemeleri nedeniyle testlerin yavaşlaması | Orta | `TestWorkflowEnvironment` beklemeleri atlar; gerçek süreler sınanır. |
| Eş zamanlılık ve çökme testlerinin kararsız olması | Orta | Sabit bekleme yok; uygulama belirli çağrılarda durdurulur, sonuç Awaitility ile beklenir. |
| Uçtan uca ortamın ağırlığı (11 konteyner) | Orta | Senaryoların çoğu WireMock ile sınanır; gerçek ortamda yalnızca kritik olanlar çalışır. |
| Aynı hesaba yüklenen isteklerin `account`'un bağlantı havuzunu doldurması: işlemler reddedilmek yerine `FAILED` olur | Orta | #43 erken ölçer, #52 gerçek yükle doğrular. Düşerse havuz ya da deneme sayısı ayrıca kararlaştırılır. |
| Ortak kuralları iki workflow'a paylaştırırken süren havalelerin bozulması | Yüksek | #33, #49'den önce biter; kayıtlı geçmişler yeniden oynatılır. |
| Debezium'un PostgreSQL 18 ile çalışmaması; belge 18'i açıkça anmıyor | Giderildi | 3.8.0 ile #59'da gerçek ortamda kanıtlandı. |
| Güncelleme sırasında süren havalenin bildirimsiz kalması | Yüksek | #62 sürümü sonucun yazılmasından önce ayırır; eski yol `outbox`'a yazar (18.3.6, AC-60). |
| Debezium kapalıyken biriken WAL'ın `transfer-db` diskini doldurması | Yüksek | `max_slot_wal_keep_size=1GB` (#59). |
| Aynı dosyalarda çakışma: #59 `compose.yaml`'ı, #59 ve #63 #19'un dalındaki e2e ortamını değiştirir | Düşük | Commit edilmemiş yerel `compose.yaml` değişikliği korunur; #19'a dönülünce dal güncellenir. |
| gRPC'nin `UNAVAILABLE` kodunun hem bağlanılamayan hem işlenip kopan istekte gelmesi | Yüksek | #70'te gerçek ağda kanıtlandı; şüphede `UNKNOWN`. FAST en son geçer (#76). |
| #61'in ertelenmesi: `notification-db` kapalıyken ya da bozuk mesajda bildirim atlanabilir | Orta | Para etkilenmez, olay `outbox`'ta kalır. Aşama 8 biter bitmez #61 yapılır. |
| Süreye bağlı testlerin GitHub makinesinde düşmesi | Orta | #87'de görülür ve orada düzeltilir; otomatik tekrar yoktur. `ci` ancak üç gerçek PR'dan sonra zorunlu olur (#91). |
| Uçtan uca hatanın ancak sürüm etiketinde görülmesi | Orta | Karar (SPEC 20.10). PR'da derlenir; hatalı commit'in imajı GHCR'a gitmez. |
| `protoc` ve gRPC eklentisinin Mac ile Docker derlemesinde farklı davranması | Giderildi | #69'da ikisinde de derlendi. |

## Açık sorular

Yok.
