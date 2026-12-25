# Spec: FAST Havale Sistemi — V1

Durum: **uygulandı** (2026-12-24). Bu dosya çalışan sistemi anlatır.

Dört konunun ayrıntısı kendi yerindedir: saga'nın yürütülmesi `SPEC-temporal.md`'de, bildirimin yolu 18. bölümde, servisler arası çağrılar 19. bölümde, hisse alımının gerekçeleri ve kriterleri `SPEC-hisse.md`'de.

## 1. Amaç

Banka müşterisi gönderen IBAN, alıcı IBAN ve tutar vererek başka bir bankaya FAST havalesi yapar. Havale dört uzak adımdan geçer, sonucu müşteriye bildirilir; adımların arasında ortak bir veritabanı transaction'ı yoktur. Sistem bu yüzden orchestration tabanlı bir saga ile çalışır. Müşteri aynı hesaptan hisse de alabilir (3.4); iki işlem aynı bakiyeyi paylaşır.

Başarının ölçüsü, hangi servis ne zaman çökerse çöksün şu beş kuralın bozulmamasıdır:

- **K1.** Karşı banka ödemeyi kabul ettiyse para gönderenin hesabından tam bir kez düşer.
- **K2.** Karşı banka ödemeyi kabul etmediyse para düşmez ve bloke kalkar.
- **K3.** Karşı bankanın ne yaptığı bilinmiyorsa bloke yerinde kalır. Tahminle ne düşülür ne serbest bırakılır.
- **K4.** Bir havale için karşı bankada en fazla bir ödeme oluşur.
- **K5.** Bir hesapta kabul edilen blokelerin ve düşülen paranın toplamı hiçbir anda bakiyeyi aşmaz; işlemin türü ve isteğin hangi `transfer` örneğine geldiği fark etmez.

K1-K4 hisse alımı için de geçerlidir: "karşı banka" yerine "hisse servisi", "ödeme" yerine "emir" okunur.

### Servisler

| Modül | HTTP | gRPC | Sorumluluk | Çağırdığı servisler |
|---|---|---|---|---|
| `account` | 8182 | 9182 | Hesap bakiyesi, bloke, capture, release | yok |
| `fraud` | 8282 | 9282 | Tutar limiti ve kara liste kontrolü | yok |
| `fast-gateway` | 8382 | 9382 | Karşı banka simülatörü | yok |
| `stock` | 8582 | 9582 | Hisse alımı simülatörü | yok |
| `notification` | 8482 | yok | Müşteri bildirimi (veritabanına kaydeder ve loglar); olayları Kafka'dan okur | yok |
| `transfer` | 8082 | yok | Müşteri API'si, saga orchestrator | ilk dördü |

Yerel ortamda `transfer` ve `account` üçer örnekle çalışır (portlar 8082-8084; 8182-8184 ve 9182-9184). Bir servisin örnekleri aynı veritabanını paylaşır, `transfer` örnekleri aynı Temporal'ı da; aralarında başka haberleşme yoktur.

Katılımcılar birbirini tanımaz; yalnızca `transfer` onları çağırır. `transfer`, `notification`'ı tanımaz; sonucu olay olarak yazar.

### Terimler

- **Bloke (hold):** Tutar hesapta durur ama kullanılamaz.
- **Capture:** Bloke kesinleşir, para hesaptan düşer.
- **Release:** Bloke kalkar, para yeniden kullanılabilir olur.
- **Pivot:** Geri dönülmez nokta. Öncesinde hata olursa geri sarılır, sonrasında işlem mutlaka ileri tamamlanır.
- **Sonucu belirsiz deneme:** İsteğin karşı tarafta işlenip işlenmediğini bilmediğimiz çağrı.

## 2. Varsayımlar

İstekte yazmayan, spec yazılırken seçilen ve onaylanan kararlar.

1. `POST /transfers` sonucu beklemez: havaleyi kaydeder ve `202` döner. Müşteri sonucu `GET /transfers/{id}` ile öğrenir. Karşı banka hiç cevap vermeyebileceği için HTTP isteği açık tutulmaz.
2. Bildirim hem başarılı hem başarısız sonuçta gönderilir (bkz. 17).
3. Para birimi yalnızca TRY'dir. Tutar sıfırdan büyüktür, en fazla iki ondalık taşır. Ücret ve komisyon yoktur.
4. Tam 50.000,00 TL geçer, 50.000,01 TL reddedilir.
5. IBAN `TR` ile başlayan 26 karakterdir ve mod-97 kontrolünden geçer. Gönderen ve alıcı farklı olmalıdır. Alıcının gerçekten başka bankada olduğu V1'de kontrol edilmez.
6. Fraud servisine ulaşılamazsa havale yapılmaz.
7. Blokenin süresi kendiliğinden dolmaz. Dolsaydı karşı bankanın kabul ettiği bir ödemenin parası serbest kalabilirdi.
8. Hesaplar ve kara liste Flyway ile yüklenen örnek veriden gelir; bunları yöneten API yoktur.
9. Veri erişimi JPA yerine `JdbcClient` ile yapılır. Saga'nın dayandığı kilit ve koşullu `UPDATE` sorguları kodda açıkça görünür.

## 3. Saga

### 3.1 Adımlar ve telafiler

| # | Adım | Tür | Telafisi | Neden |
|---|---|---|---|---|
| 1 | Fraud kontrolü | Telafi gerektirmez | **Yok** | Yalnızca karar üretir; para ya da bakiye değişmez, geri alınacak bir etki yoktur. |
| 2 | Bakiye blokesi | Telafi edilebilir | **Release** | Müşterinin parasını kullanılamaz hale getirir; havale olmayacaksa kaldırılmalıdır. |
| 3 | FAST gönderimi | **Pivot** | **Yok** | Karşı bankanın kabul ettiği ödeme geri alınamaz. Reddettiği ödemede ise geri alınacak bir şey yoktur. |
| 4 | Capture | Tekrar denenebilir | **Yok** | Pivottan sonradır. Para karşı bankaya gitmiştir, tek doğru yön tamamlamaktır. |
| 5 | Sonucun ve olayının yazılması | Tekrar denenebilir | **Yok** | Yerel veritabanıdır. Bildirim bu olaydan doğar (18. bölüm) ve para hareketini etkilemez. |

**Telafi sırası:** Telafiler adımların ters sırasıyla çalışır. V1'de telafisi olan tek adım bloke olduğundan zincir tek halkadır: `release`. Sonra başarısızlık yazılır ve müşteriye bildirimi gider. Pivottan önce yeni bir telafi edilebilir adım eklenirse onun telafisi `release`'ten önce çalışır.

**Release ne zaman çağrılır?**

- Bloke başarılı olduysa ve FAST kesin olarak olmadıysa.
- Bloke çağrısının denemeleri tükendiyse ya da beklenmeyen bir ret geldiyse. Bu durumda blokenin konup konmadığı bilinmeyebilir; release her iki durumda da güvenlidir (bkz. 5.3).

Fraud reddinde ve bloke reddinde (ör. yetersiz bakiye) release çağrılmaz, çünkü bloke yoktur.

### 3.2 Pivot

Pivot, **karşı bankanın ödemeyi kabul ettiği andır**. Orchestrator bu anı göremeyebilir: kabul gerçekleşmiş ama cevap kaybolmuş olabilir. Bu yüzden kural şudur:

> Sonucu belirsiz tek bir FAST denemesi bile varsa, karşı bankadan kesin `ACCEPTED` ya da `REJECTED` cevabı gelene kadar pivot geçilmiş gibi davranılır ve release yapılmaz.

Pivottan sonra geri dönülmez: **capture başarısızsa** başarılı olana kadar tekrar denenir. Bloke durduğu için müşteri bu arada parayı harcayamaz.

### 3.3 Durum makinesi

```mermaid
stateDiagram-v2
    [*] --> FRAUD_CHECK
    FRAUD_CHECK --> HOLD: onay
    FRAUD_CHECK --> RECORD: ret / denemeler tükendi
    HOLD --> FAST_SEND: bloke kondu
    HOLD --> RECORD: ret (yetersiz bakiye vb.)
    HOLD --> RELEASE: denemeler tükendi / beklenmeyen ret
    FAST_SEND --> CAPTURE: ACCEPTED (pivot)
    FAST_SEND --> RELEASE: REJECTED / hiçbir deneme işlenmedi
    FAST_SEND --> FAST_RESOLVE: sonuç belirsiz
    FAST_RESOLVE --> CAPTURE: ACCEPTED
    FAST_RESOLVE --> RELEASE: REJECTED
    CAPTURE --> RECORD: para düştü
    RELEASE --> RECORD: bloke kalktı
    RECORD --> [*]: durum ve olay yazıldı
    HOLD --> MANUAL_REVIEW: içerik çakışması
    FAST_SEND --> MANUAL_REVIEW: beklenmeyen ret
    CAPTURE --> MANUAL_REVIEW: ret
    RELEASE --> MANUAL_REVIEW: ret
```

Bu adımlar Temporal workflow'unun akışıdır, veritabanında tutulmaz. `MANUAL_REVIEW`, workflow'un başarısız kapanmasıdır (`SPEC-temporal.md` 3.6).

Müşterinin gördüğü `status`, iç adımdan ayrıdır:

| `status` | Anlamı | Ne zaman |
|---|---|---|
| `PENDING` | Sürüyor | Sonuç kesinleşene kadar (`RELEASE` ve `MANUAL_REVIEW` dahil) |
| `COMPLETED` | Para gitti | Capture biter bitmez; bildirim beklenmez |
| `REJECTED` | İş kuralı reddi, para düşmedi | Fraud, bakiye ya da karşı banka reddi; bloke varsa kalktıktan sonra |
| `FAILED` | Teknik nedenle yapılamadı, para düşmedi | Denemeler tükendi; bloke varsa kalktıktan sonra |

`REJECTED` ve `FAILED` bir `failureCode` taşır: `FRAUD_LIMIT_EXCEEDED`, `FRAUD_BLACKLISTED`, `FRAUD_UNAVAILABLE`, `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND`, `ACCOUNT_UNAVAILABLE`, `RECEIVER_ACCOUNT_CLOSED`, `FAST_REJECTED` (karşı bankanın diğer retleri), `FAST_UNAVAILABLE`, `INTERNAL_ERROR`.

### 3.4 Hisse emri

`POST /stock-orders` ayrı bir workflow (`StockOrderWorkflow`) başlatır:

| # | Adım | Tür | Telafisi |
|---|---|---|---|
| 1 | Bakiye blokesi | Telafi edilebilir | **Release** |
| 2 | Hisse emri | **Pivot** | **Yok** |
| 3 | Capture | Tekrar denenebilir | **Yok** |
| 4 | Sonucun ve olayının yazılması | Tekrar denenebilir | **Yok** |

- Tutar `quantity × price`'tır; emir tam bu fiyattan gerçekleşir ya da reddedilir.
- Tekrarlar, belirsizlikte "önce sor" (4.3), 10. denemede uyarı ve inceleme kuralları havaleyle aynıdır; iki workflow bu kuralları aynı koddan (`HoldSaga`) alır.
- Fraud kontrolü yoktur; kuralları alıcı IBAN'a bağlıdır.
- Durumlar havaledeki gibidir. `failureCode`: `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND`, `ACCOUNT_UNAVAILABLE`, `STOCK_REJECTED`, `STOCK_UNAVAILABLE`, `INTERNAL_ERROR`.

## 4. Hata yönetimi

### 4.1 Cevapların sınıflandırılması

Her çağrının sonucu dört sınıftan birine girer:

| Sınıf | Ne geldi | Karşı tarafta iş yapıldı mı? |
|---|---|---|
| `SUCCESS` | Başarı cevabı | Evet |
| `REJECTED` | Cevaptaki iş reddi ya da servisin kendi yazdığı kesin hata (`INVALID_REQUEST`, `IDEMPOTENCY_CONFLICT` vb.) | Hayır, kesin |
| `NOT_PROCESSED` | Bağlantı kurulamadı ya da servis `TEMPORARILY_UNAVAILABLE` ayrıntısını yazdı | Hayır, kesin |
| `UNKNOWN` | Diğer her şey: süre doldu, bağlantı istek giderken koptu, ayrıntısız hata, okunamayan cevap | **Bilinmiyor** |

gRPC hatalarının bu sınıflara nasıl ayrıldığı 19.3.3'tedir. Bir servis `TEMPORARILY_UNAVAILABLE`'ı ancak isteği hiç işlemediyse döner; kütüphanenin kendi ürettiği `UNAVAILABLE` bu ayrıntıyı taşımaz.

İki istisna vardır: FAST sorgusundaki "kayıtlı değil" cevabı ret değildir (bkz. 4.3); `IDEMPOTENCY_CONFLICT` ise iş reddi değil, tutarsızlık işaretidir (bkz. 4.2).

### 4.2 Adım başına davranış

| Adım | `REJECTED` (iş reddi) | `NOT_PROCESSED` (geçici hata) | `UNKNOWN` (timeout) | Denemeler tükenince |
|---|---|---|---|---|
| Fraud | Tekrar yok → `REJECTED` | Tekrar dene | Tekrar dene; aynı karar döner | `FAILED`, telafi yok |
| Bloke | Tekrar yok → `REJECTED` | Tekrar dene | Tekrar dene; ikinci bloke oluşmaz | Release → `FAILED` |
| FAST | Tekrar yok → release → `REJECTED` | Tekrar dene | Önce sorgula (4.3) | Hiç `UNKNOWN` yoksa release → `FAILED`; varsa vazgeçilmez |
| Capture | `MANUAL_REVIEW` | Tekrar dene | Tekrar dene; para ikinci kez düşmez | Vazgeçilmez |
| Release | `MANUAL_REVIEW` | Tekrar dene | Tekrar dene; ikinci çağrı etkisizdir | Vazgeçilmez |

Beklenmeyen retler (sözleşmede olmayan kod, `INVALID_REQUEST` vb.) bizim hatamızı gösterir ve tekrar denenmez:

- Fraud adımında havale `INTERNAL_ERROR` ile `FAILED` olur.
- Bloke adımında önce release yapılır, sonra `INTERNAL_ERROR` ile `FAILED` olur; önceki belirsiz bir deneme bloke koymuş olabilir. Yalnızca çakışma (`IDEMPOTENCY_CONFLICT`, `HOLD_ALREADY_RELEASED`) `MANUAL_REVIEW`'a gider.
- FAST adımında `MANUAL_REVIEW`'a gider. Yalnızca sözleşmede tanımlı ret kodu gerçek ret sayılır ve release'e izin verir.

### 4.3 FAST'te timeout: önce sor, sonra gerekirse yeniden gönder

Son denemenin sonucu belirsizse sıradaki deneme şöyle işler:

1. `GetPayment` ile karşı bankaya sorulur.
2. `ACCEPTED` → capture'a geçilir.
3. `REJECTED` → release'e geçilir.
4. Kayıtlı değil → ödeme karşı tarafta **şu an** görünmüyor. İlk istek hâlâ yolda olabileceği için bu, release için yeterli kanıt **değildir**. Ödeme aynı `transferId` ile yeniden gönderilir. İlk istek sonradan ulaşsa bile aynı kimlik ikinci ödeme yaratmaz.
5. Sorgu da cevapsızsa durum belirsiz kalır ve bekleme süresi sonunda 1. maddeye dönülür.

Bir kez `UNKNOWN` olan havale, sonraki denemeler `NOT_PROCESSED` olsa bile belirsiz kalır. Yalnızca `ACCEPTED` ya da `REJECTED` bu durumu bitirir.

Bunun bilinen bir bedeli var: karşı banka bir timeout'tan sonra saatlerce kapalı kalırsa müşterinin parası da o kadar bloke kalır ve ödeme geç gidebilir. Alternatifi, gitmiş olabilecek bir paranın blokesini kaldırmaktır; bu K1'i bozar.

### 4.4 Tekrar deneme sayıları ve aralıkları

Bekleme ve deneme sayıları `SPEC-temporal.md` 3.3'tedir; onları Temporal yürütür. Tek bir çağrının süresi (gRPC deadline, bağlantı kurma dahil): fraud, bloke, capture ve release'te 2 sn, FAST'te ve hisse emrinde 5 sn.

- gRPC'nin kendi otomatik tekrarı kapalıdır. Her deneme Temporal geçmişinde görünür.
- Beklemelere rastgelelik eklenmez.

### 4.5 Telafi ya da capture da başarısız olursa

- **Geçici hata ya da timeout:** Sınırsız denenir. 10. başarısız denemede (yaklaşık 14 dakika) `attentionRequired=true` olur ve bir kez `ERROR` loglanır. Denemeler sürer; servis dönünce havale kendiliğinden tamamlanır. Sonucu belirsiz FAST denemeleri için de aynısı geçerlidir.
- **Ret:** Tekrar denemek sonucu değiştirmez (ör. capture'a "bu bloke serbest bırakılmış" cevabı). Workflow başarısız kapanır, `attentionRequired=true` olur, `ERROR` loglanır. Müşteri `PENDING` görür. Bir insan durumu Temporal arayüzünde inceler (`SPEC-temporal.md` 3.6).

## 5. Idempotency

Tüm iç çağrılarda kimlik `transferId`'dir (UUID, `transfer` üretir) ve isteğin içindedir. Hisse emrinde onun yerini `orderId` alır; `account` ikisini ayırt etmez, kimliği `transfer_id` alanında görür.

### 5.1 Aynı havale ya da emir iki kez gelirse

`POST /transfers` ve `POST /stock-orders` için `Idempotency-Key` başlığı zorunludur.

| Durum | Cevap |
|---|---|
| Yeni anahtar | `202`, yeni `transferId` |
| Aynı anahtar, aynı içerik | `202`, **ilk** `transferId` ve güncel durum; yeni saga başlamaz |
| Aynı anahtar, farklı içerik | `409 IDEMPOTENCY_KEY_REUSED` |
| Anahtar yok | `400` |

Eş zamanlı iki istekte de tek saga oluşur; bunu veritabanındaki unique kısıt garanti eder. Farklı anahtarla gelen aynı içerik **yeni** bir havaledir: müşteri aynı kişiye aynı tutarı bilerek iki kez gönderebilir. Havalenin ve hisse emrinin anahtarları birbirinden bağımsızdır.

### 5.2 Katılımcı aynı çağrıyı iki kez alırsa

- İlk çağrıda verilen karar saklanır, sonraki çağrılara **aynı cevap** döner. İş ikinci kez yapılmaz. Tek istisna blokedir: capture ya da release araya girdiyse bloke isteği güncel duruma göre cevaplanır (5.3).
- **Ret kararı da saklanır.** Saklanmasaydı şu olabilirdi: ilk FAST isteği yolda gecikir, ikincisi reddedilir, bloke kalkar, sonra ilk istek ulaşıp kabul edilir. Para gider ama hesaptan düşmez. Aynı risk yetersiz bakiye reddi için de geçerlidir: gecikmiş istek sahipsiz bir bloke bırakır.
- Aynı `transferId` farklı içerikle gelirse `IDEMPOTENCY_CONFLICT` döner ve mevcut kayıt değişmez.
- `TEMPORARILY_UNAVAILABLE` karar değildir, saklanmaz.

### 5.3 Telafi asıl işlemden önce ulaşırsa

Bloke isteği timeout olup yolda gecikebilir ve release ondan önce varabilir. `account` şöyle davranır:

1. Tanımadığı bir `transferId` için release gelirse `RELEASED` durumunda boş bir bloke kaydı (mezar taşı) yazar ve başarı döner.
2. Bloke isteği sonradan ulaşınca bu kaydı görür, para bloke etmez ve `HOLD_ALREADY_RELEASED` döner.

| Mevcut bloke durumu | Bloke isteği | Capture | Release |
|---|---|---|---|
| Kayıt yok | `HELD` ya da `REJECTED` yazar | `HOLD_NOT_FOUND` | `RELEASED` yazar, başarı |
| `HELD` | Başarı, etkisiz | `CAPTURED` olur, başarı | `RELEASED` olur, başarı |
| `REJECTED` | Aynı ret | `HOLD_REJECTED` | Başarı, etkisiz |
| `CAPTURED` | Başarı, etkisiz | Başarı, etkisiz | `HOLD_ALREADY_CAPTURED` |
| `RELEASED` | `HOLD_ALREADY_RELEASED` | `HOLD_ALREADY_RELEASED` | Başarı, etkisiz |

`RELEASED` kaydına gelen bloke isteğinde içerik karşılaştırılmaz; cevap her zaman `HOLD_ALREADY_RELEASED` olur, çünkü mezar taşında karşılaştırılacak içerik yoktur.

Bakiye değişikliği ile bloke durumu aynı veritabanı transaction'ında, satır kilidiyle yazılır.

### 5.4 Aynı bakiyeyi paylaşan işlemler (K5)

İstekler aynı hesaba aynı anda, farklı `transfer` ve `account` örneklerinden gelebilir. Bakiyeyi `account` veritabanındaki **satır kilidi** korur; Redis kilidi ya da ayrı bir kilit tablosu yoktur. Bloke tek bir koşullu `UPDATE`'tir:

```sql
UPDATE account
SET held = held + :amount
WHERE iban = :iban AND balance - held >= :amount
```

İkinci `UPDATE`, ilkinin transaction'ı bitene kadar bekler ve koşulu güncel bakiyeyle yeniden değerlendirir. Kilidi tutan çökerse bağlantısı kopar ve kilit hemen kalkar. Diğer seçeneklerle karşılaştırma `SPEC-hisse.md` 3'tedir.

- **Satır kilidi** yalnızca `account`'un kendi transaction'ı boyunca (milisaniyeler), **bloke** ise işlem sonuçlanana kadar durur. Hesap saga boyunca kilitlenmez; sonucu belirsiz bir havale, kalan bakiyeyle yapılan işlemi bekletmez.
- Para başka bir işlemin blokesindeyse ikinci işlem beklemez, `INSUFFICIENT_FUNDS` ile reddedilir. Kilidi önce alan önce kullanır; bu, isteklerin müşteriden çıkış sırası olmayabilir.
- Kilit sırası her zaman önce bloke, sonra hesaptır; tersi deadlock'a yol açabilir.

## 6. Çökme ve devam etme

### 6.1 Çalışma modeli

Saga'yı Temporal yürütür (`SPEC-temporal.md`). Çöken uygulamanın yarım kalan adımı, süresi dolunca açık olan başka bir `transfer` örneğinde ya da yeniden başlayanda sürer. `transfer` veritabanında yalnızca havalenin içeriği, müşterinin gördüğü durum ve gönderilecek olay bulunur. Uzak çağrı sırasında açık veritabanı transaction'ı yoktur.

### 6.2 Karşı bankaya istek gönderirken çökme

Çökmenin tam yeri bilinemez, bilinmesi de gerekmez:

| Çökme anı | Karşı bankada | Yeniden başlayınca |
|---|---|---|
| İstek çıkmadı | Ödeme yok | Sorgu → kayıtlı değil → aynı kimlikle gönder |
| İstek çıktı, cevap gelmedi | Belirsiz | Sorgu → sonuca göre ilerle |
| `ACCEPTED` geldi, Temporal'a yazılamadı | Ödeme var | Sorgu → `ACCEPTED` → capture |

Yani yarım kalan deneme `UNKNOWN` sayılır ve 4.3 uygulanır. Kör yeniden gönderim de release de yapılmaz.

Diğer adımlarda yarım kalan deneme aynı kimlikle tekrarlanır; 5.2 bunu güvenli kılar.

## 7. API sözleşmeleri

Sözleşmeler `contracts/` altındadır ve koddan önce değişir: REST için OpenAPI 3.1 (`*.yaml`), gRPC için `*.proto`, olaylar için `transfer-events.schema.json` ve `stock-order-events.schema.json`. REST hataları RFC 9457 `application/problem+json` biçimindedir ve makinenin okuyacağı bir `code` alanı taşır. Tutarlar metindir (`"1250.00"`).

| Servis | REST | Başarı | Hatalar |
|---|---|---|---|
| transfer | `POST /transfers` | `202` | `400`, `409 IDEMPOTENCY_KEY_REUSED` |
| transfer | `GET /transfers/{transferId}` | `200` | `404` |
| transfer | `POST /stock-orders` | `202` | `400`, `409 IDEMPOTENCY_KEY_REUSED` |
| transfer | `GET /stock-orders/{orderId}` | `200` | `400`, `404` |
| account | `GET /accounts/{iban}` | `200` | `400`, `404`, `503` |
| fast-gateway | `PUT /simulator/behaviors/{receiverIban}` | `204` | `400`, `503` |
| stock | `PUT /simulator/behaviors/{symbol}` | `204` | `400`, `503` |
| hepsi | `GET /actuator/health` | `200` | `503` |

| Servis | gRPC | İş retleri |
|---|---|---|
| fraud | `FraudService/CheckTransfer` | `FRAUD_LIMIT_EXCEEDED`, `FRAUD_BLACKLISTED` |
| account | `HoldService/PlaceHold`, `CaptureHold`, `ReleaseHold` | `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND` (yalnızca bloke) |
| fast-gateway | `PaymentService/SendPayment`, `GetPayment` | `RECEIVER_ACCOUNT_CLOSED`, `FAST_REJECTED` |
| stock | `OrderService/PlaceOrder`, `GetOrder` | `STOCK_REJECTED` |

gRPC hataları 19.3.2'dedir.

**Simülatör davranışı:** `fast-gateway`'de alıcı IBAN'a, `stock`'ta hisse koduna göre ayarlanır. `PUT /simulator/behaviors/...` gövdesi `mode` ve isteğe bağlı `times` alır (`times` dolunca `ACCEPT`'e döner). Yalnızca testler ve demo kullanır, `transfer` bu adresi çağırmaz.

| `mode` | Davranış |
|---|---|
| `ACCEPT` (varsayılan) | Kabul eder |
| `REJECT` | `RECEIVER_ACCOUNT_CLOSED`, hissede `STOCK_REJECTED` ile reddeder |
| `UNAVAILABLE` | `TEMPORARILY_UNAVAILABLE` hatası döner, işlemez |
| `ACCEPT_NO_RESPONSE` | Kabul eder, kaydeder, cevap vermez |
| `DROP_NO_RESPONSE` | Kaydetmez, cevap vermez |

## 8. Veri modeli

| Veritabanı | Tablo | Önemli alanlar ve kısıtlar |
|---|---|---|
| transfer | `transfer` | `id`, `idempotency_key` (unique), IBAN'lar, `amount`, `status`, `failure_code`, `attention_required`, `workflow_started` |
| transfer | `stock_order` | `id`, `idempotency_key` (unique), `sender_iban`, `symbol`, `quantity`, `price`, `amount`; durum alanları `transfer` ile aynı |
| transfer | `outbox` | `id`, `aggregateid` (unique), `type`, `payload`; satırlar değişmez ve silinmez (18.3.1) |
| account | `account` | `iban`, `balance`, `held`; `CHECK (held >= 0 AND balance >= held)` |
| account | `hold` | `transfer_id` (PK; havalenin ya da emrin kimliği), `iban`, `amount`, `state`; mezar taşında `iban` ve `amount` boştur |
| fraud | `fraud_check`, `blacklist` | `transfer_id` (PK), karar; kara listedeki IBAN |
| fast-gateway | `payment`, `behavior` | `transfer_id` (PK), karar; simülatör ayarı |
| stock | `stock_order`, `behavior` | `order_id` (PK), karar; simülatör ayarı |
| notification | `notification` | `transfer_id` (PK), sonuç, içerik |
| notification | `stock_order_notification` | `order_id` (PK), sonuç, içerik |

Tutarlar `NUMERIC(19,2)`, zamanlar `TIMESTAMPTZ`. Kullanılabilir bakiye = `balance - held`. Capture ikisini de düşürür, release yalnızca `held`'i düşürür.

## 9. Teknoloji

- Java 25, Spring Boot 4.1.2 (Web MVC, JDBC, Flyway, Validation, Actuator), PostgreSQL 18
- İzler: Spring Boot'un OpenTelemetry starter'ı; SQL için Datasource Micrometer 2.3.1 (22.3.9)
- Servisler arası gRPC: Spring gRPC (19.4)
- Saga: Temporal (`SPEC-temporal.md` 4)
- Bildirim: outbox, Debezium, Kafka (18.4)
- Maven 3.9 wrapper, çok modüllü. Üst `pom.xml` yalnızca sürüm ve plugin yönetir.
- Test: JUnit, AssertJ, Awaitility, Testcontainers 2 (sürümleri Spring Boot yönetir)
- Biçimlendirme: Spotless + google-java-format
- Yerel ortam: Docker Compose; servis başına bir PostgreSQL konteyneri

## 10. Komutlar

```bash
./mvnw clean verify                          # derleme, biçim kontrolü, tüm testler (Docker gerekir)
./mvnw test                                  # yalnızca birim testleri
./mvnw -pl transfer verify                   # tek servisin testleri
./mvnw -pl transfer verify -Dit.test=UncertainPaymentIT
./mvnw -pl e2e-tests -am verify              # uçtan uca testler
./mvnw spotless:apply                        # biçimlendir
docker compose up --build -d --wait          # altı servis (transfer ve account üçer örnek), Temporal, Kafka ve Debezium
docker compose down -v                       # durdur, veriyi sil
```

## 11. Proje yapısı

```
pom.xml                  üst POM
compose.yaml             yerel ortam
contracts/               REST (*.yaml), gRPC (*.proto) ve olay (*.schema.json) sözleşmeleri
debezium/                outbox connector'ının ayarı
transfer/                orchestrator
  src/main/java/com/bank/transfer/
    api/                 controller, istek/cevap kayıtları, hata çevirisi
    workflow/            Temporal workflow'u, activity'ler, tekrar deneme ayarları
    client/              dört katılımcının gRPC istemcisi, cevap sınıflandırma
    persistence/         JdbcClient repository'leri, outbox
  src/main/resources/db/migration/
  src/test/java/         *Test (birim), *IT (entegrasyon)
account/  fraud/  fast-gateway/  stock/    grpc/ paketinde sunucu, service/ ve persistence/
notification/            messaging/ paketinde Kafka tüketicisi
e2e-tests/               gerçek altı servisle senaryolar; üretim kodu içermez
```

Ortak Java modülü yoktur. Her modül ihtiyacı olan `.proto` dosyasından kendi kodunu üretir.

## 12. Kod stili

```java
/** Uzak çağrının sonucu; saga'nın sonraki adımını yalnızca bu tip belirler. */
public sealed interface CallOutcome {
  record Success() implements CallOutcome {}
  record Rejected(int status, String code) implements CallOutcome {}
  record NotProcessed(String reason) implements CallOutcome {}
  record Unknown(String reason) implements CallOutcome {}
}
```

- Kararlar workflow'dadır: ağ, veritabanı ve saat içermez; Spring olmadan test edilir.
- Değişmez veriler `record`, kapalı kümeler `sealed` ya da `enum`. `switch`'te `default` yazılmaz; yeni durum eklenince derleyici uyarır.
- Kurucu üzerinden bağımlılık verilir. Lombok yoktur. Zaman `Clock` ile alınır.
- Para `BigDecimal`'dır, `compareTo` ile karşılaştırılır.
- Kod ve API adları İngilizce, dokümanlar Türkçedir.

## 13. Test stratejisi

| Seviye | Neyi kanıtlar | Nasıl |
|---|---|---|
| Birim | Karar tablosu (4.2), beklemeler, IBAN ve tutar kuralları | JUnit, `TestWorkflowEnvironment` |
| Katılımcı entegrasyonu | Idempotency, bloke durum tablosu (5.3), eş zamanlılık | Gerçek PostgreSQL ve gRPC portu; `notification`'da gerçek Kafka |
| Orchestrator entegrasyonu | Tüm hata senaryoları, çökmeden devam | Gerçek PostgreSQL ve Temporal, sahte gRPC sunucuları |
| Sözleşme | REST cevapları ve olaylar `contracts/` ile uyumlu | Şema doğrulaması; gRPC'yi üretilen kod korur |
| Uçtan uca | Mutlu yol ve kritik hatalar gerçek altı servisle, `transfer` ve `account` üçer örnekle | Testcontainers, simülatör modları, konteyner öldürme |

- 14. bölümdeki her kriterin en az bir testi olur ve test adında kriter numarası geçer (`ac12_...`). Yüzde kapsam hedefi yerine bu izlenir.
- H2 kullanılmaz. Testlerde sabit `sleep` yerine Awaitility kullanılır.
- Sözleşme testleri `contracts/` şemalarını `com.networknt:json-schema-validator` ile doğrular (gerekçe: `tasks/plan.md`).

## 14. Başarı kriterleri

AC-39..AC-43 `SPEC-temporal.md` 9'da, AC-44..AC-51 (hisse alımı ve ortak bakiye) `SPEC-hisse.md` 5'te, AC-52..AC-60 18.5'te, AC-61..AC-68 19.5'tedir. Katılımcıların cevaplarında `503`, `TEMPORARILY_UNAVAILABLE` hatasını; `404`, "kayıtlı değil" cevabını; `409` ve `422` çakışma ve iş reddini anlatır.

Aksi yazmıyorsa başlangıç: bakiye 1.000,00, bloke 0, havale tutarı 100,00. "FAST'e gitmedi" ifadesi, karşı bankaya hiç ödeme gönderilmedi demektir.

### Mutlu yol ve giriş kontrolü

- **AC-01** Tüm servisler sağlıklıyken `POST /transfers` `202` döner, 5 sn içinde `status=COMPLETED` olur. Bakiye 900,00, bloke 0, karşı bankada bir `ACCEPTED` ödeme vardır. Başarı bildirimi, sonraki 10 sn içinde oluşur.
- **AC-02** Geçersiz IBAN, aynı gönderen ve alıcı, sıfır ya da negatif tutar, üç ondalıklı tutar ve eksik `Idempotency-Key` `400` alır; kayıt oluşmaz.

### İş retleri

- **AC-03** Tutar 50.000,01 ise `REJECTED` / `FRAUD_LIMIT_EXCEEDED`; bloke isteği hiç yapılmaz. Tam 50.000,00 fraud'dan geçer.
- **AC-04** Alıcı kara listedeyse `REJECTED` / `FRAUD_BLACKLISTED`; bloke isteği hiç yapılmaz.
- **AC-05** Tutar 1.000,01 ise `REJECTED` / `INSUFFICIENT_FUNDS`; FAST'e gitmedi, release çağrılmadı, bakiye değişmedi.
- **AC-06** Gönderen hesap yoksa `REJECTED` / `ACCOUNT_NOT_FOUND`; FAST'e gitmedi.
- **AC-07** Karşı banka reddederse `REJECTED` / `RECEIVER_ACCOUNT_CLOSED`; release bir kez uygulanır, bakiye 1.000,00, bloke 0, başarısızlık bildirimi vardır.

### Geçici hatalar

- **AC-08** Fraud iki kez `503` dönüp düzelirse havale `COMPLETED` olur; fraud'a üç çağrı yapılmıştır.
- **AC-09** Fraud'a hiç bağlanılamazsa 4 denemeden sonra `FAILED` / `FRAUD_UNAVAILABLE`; bloke isteği yapılmaz.
- **AC-10** Bloke 4 denemede de `503` alırsa release çağrılır, sonra `FAILED` / `ACCOUNT_UNAVAILABLE`; FAST'e gitmedi.
- **AC-11** Karşı banka 5 denemede de `503` döner ya da bağlantıyı reddederse release yapılır, `FAILED` / `FAST_UNAVAILABLE`, bakiye 1.000,00, bloke 0.
- **AC-12** Denemeler arasındaki bekleme `SPEC-temporal.md` 3.3'teki değerlerdir.

### Timeout ve belirsizlik

- **AC-13** Bloke konur ama cevabı kaybolursa ikinci deneme başarılı olur; bloke toplamı 100,00'dır, 200,00 değil.
- **AC-14** Karşı banka kabul edip cevap vermezse (`ACCEPT_NO_RESPONSE`) orchestrator sorgular, `COMPLETED` olur; karşı bankada tek ödeme vardır, bakiye 900,00.
- **AC-15** İstek karşı bankada kaybolursa (`DROP_NO_RESPONSE`, `times=1`) sorgu `404` alır, ödeme aynı `transferId` ile yeniden gönderilir, `COMPLETED` olur.
- **AC-16** Bir timeout'tan sonra karşı banka sürekli `503` dönerse 5 denemeden sonra da release **yapılmaz**; `status=PENDING`, bloke 100,00.
- **AC-17** AC-16 durumunda, sonucu öğrenme activity'sinin 10. başarısız denemesinde `attentionRequired=true` olur. Karşı banka düzelince havale müdahalesiz tamamlanır.
- **AC-18** Timeout'tan sonra sorgu `REJECTED` dönerse release yapılır ve `REJECTED` olur.
- **AC-19** FAST'ten `TEMPORARILY_UNAVAILABLE` kodu taşımayan `503` ya da `500` gelirse sonuç belirsiz sayılır: sıradaki deneme `GET` ile başlar.

### Pivottan sonrası ve telafi hataları

- **AC-20** Capture 12 kez `503` alıp düzelirse havale `COMPLETED` olur, bakiye bir kez düşer, release hiç çağrılmaz.
- **AC-21** Capture uygulanır ama cevabı kaybolursa tekrar denenir; bakiye 900,00'dır, 800,00 değil.
- **AC-22** Capture `409` alırsa workflow başarısız kapanır, `attentionRequired=true`, `status=PENDING`; yeni deneme yapılmaz.
- **AC-23** Karşı banka reddettikten sonra release 12 kez `503` alıp düzelirse 10. denemede `attentionRequired=true` olur, sonunda bloke 0 ve `status=REJECTED` olur. Release bitene kadar `status=PENDING` kalır.
- **AC-24** Kaldırıldı; yerine AC-54 geçti.

### Idempotency

- **AC-25** Aynı anahtar ve içerikle art arda iki istek aynı `transferId`'yi alır; bakiye bir kez düşer.
- **AC-26** Aynı anahtarla eş zamanlı 20 istek tek havale ve tek workflow oluşturur.
- **AC-27** Aynı anahtar farklı tutarla gelirse `409 IDEMPOTENCY_KEY_REUSED`; ilk havale etkilenmez.
- **AC-28** Dört gRPC katılımcısının her birinde aynı çağrı iki kez yapılınca iki cevap aynıdır ve etki bir kez oluşur. Capture ve release dahildir. `notification`'ın karşılığı AC-55'tir.
- **AC-29** Yetersiz bakiye reddinden sonra hesaba para gelse de aynı `transferId` ile bloke isteği yine `422` alır. Karşı bankanın reddi için de aynısı geçerlidir.
- **AC-30** Release blokeden önce ulaşırsa `200` alır; sonradan gelen bloke isteği `409 HOLD_ALREADY_RELEASED` alır, bloke 0 kalır.
- **AC-31** Aynı `transferId` için eş zamanlı bloke ve release hangi sırayla işlenirse işlensin sonunda bloke 0'dır.
- **AC-32** Bakiye 1.000,00 iken 100,00'lık eş zamanlı 20 farklı bloke isteğinin tam 10'u başarılı olur; bakiye hiçbir an eksiye düşmez.

### Çökme

- **AC-33** Orchestrator FAST isteği sırasında öldürülür ve ödeme karşı bankada kabul edilmiştir. Yeniden başlayınca ilk çağrı `GET`'tir, ikinci `PUT` yapılmaz, havale `COMPLETED` olur.
- **AC-34** Orchestrator FAST isteği ulaşmadan öldürülür. Yeniden başlayınca `GET` `404` alır, aynı `transferId` ile `PUT` yapılır, karşı bankada tek ödeme oluşur.
- **AC-35** Orchestrator dört uzak adımın, release'in ve sonucun yazılmasının her birinde, activity çalışırken öldürülür. Yeniden başladıktan sonraki 30 sn içinde devam eder ve çökmesiz akışla aynı sonuca varır.
- **AC-36** İki `transfer` örneği aynı veritabanıyla çalışırken 50 havalenin hepsi tamamlanır; her birinin karşı bankada tek ödemesi vardır.

### Genel tutarlılık

- **AC-37** Karışık simülatör modlarıyla 100 havale çalıştırılıp hepsi sonuçlandığında: `ACCEPTED` ödemeler ile `CAPTURED` blokeler birebir eşleşir, `HELD` bloke kalmaz, bakiyedeki toplam düşüş kabul edilen ödemelerin toplamına eşittir.
- **AC-38** Bütün REST cevapları, yazılan ve okunan olaylar `contracts/` şemalarına uyar. gRPC'nin biçimini üretilen kod, içerik kurallarını katılımcı testleri korur.

## 15. Sınırlar

**Her zaman**
- Sözleşmeyi koddan önce değiştir; davranış değişince bu spec'i güncelle.
- Uzak çağrıyı yalnızca activity'de yap; o sırada veritabanı transaction'ı açık tutma.
- Yayınlanmış workflow'un akışını `Workflow.getVersion` ile değiştir.
- Commit'ten önce `./mvnw clean verify` çalıştır.
- Loglarda `transferId` ya da `orderId` bulunsun, IBAN maskelensin.
- Bakiye kontrolünü ve değişikliğini tek `UPDATE`'te tut (5.4).

**Önce sor**
- Yeni bağımlılık eklemek ya da sürüm değiştirmek
- Uygulanmış bir Flyway dosyasından sonra şemayı değiştirmek
- `SPEC-temporal.md` 3.3'teki sayıları, saga adımlarını ya da durumlarını değiştirmek

**Asla**
- Sonucu belirsiz bir FAST denemesi ya da hisse emri varken release yapma.
- Bakiyeyi Java kilidiyle (`synchronized`) ya da bellekte koruma; `account`'un öteki örnekleri bunu görmez.
- Servisler arasında ortak Java kütüphanesi ya da ortak veritabanı kullanma.
- Para için `double` ya da `float` kullanma.
- Başarısız testi silerek ya da devre dışı bırakarak derlemeyi geçirme.
- Depoya parola ya da gizli bilgi koyma (yerel Compose'un örnek parolaları hariç).

## 16. Kapsam dışı (V1'de yok)

| Konu | Not |
|---|---|
| Circuit breaker, bulkhead, rate limit | İstek gereği. Tekrarlar yalnızca bekleme süreleriyle seyreltilir. |
| Raporlama, kimlik doğrulama, Kubernetes | İstek gereği. Kimlik doğrulama olmadığından sistem dışarıya açılmamalıdır. |
| Gerçek FAST entegrasyonu | İstek gereği. Gerçek karşı taraf, ödeme kimliğine göre tekilleştirme ve sorgulama sunmuyorsa 4.3 yeniden tasarlanmalıdır. |
| `MANUAL_REVIEW` için operatör API'si | Kimlik doğrulama olmadan açılması güvenli değildir. |
| Havale iptali, ileri tarihli havale | İstekte yok. |
| Hisse satışı, portföy, canlı fiyat, kısmi gerçekleşme, komisyon | Hisse servisi, bakiyeyi paylaşan ikinci işlem türü olarak simülatördür. |
| Yetersiz bakiyede sıraya alıp bekletme | İşlem hemen reddedilir (5.4). |

## 17. Karara bağlanan sorular

V1 için açık soru yok; 18. bölümün kararları 18.8'de, 19. bölümünkiler 19.8'de, hisse alımınınkiler `SPEC-hisse.md` 8'dedir. 2026-12-22'de onaylananlar:

1. Bildirim başarısız havalede de gider.
2. Timeout'tan sonra karşı banka ne kadar geç dönerse dönsün, sorgu `404` alırsa ödeme aynı kimlikle yeniden gönderilir; süre sınırı yoktur.
3. `POST /transfers` hemen `202` döner, sonuç `GET /transfers/{transferId}` ile sorgulanır.

## 18. Bildirimin Kafka üzerinden gitmesi

Durum: uygulandı (2026-12-23).

1-17 bu değişikliğe göre güncellendi; ayrıntılar ve gerekçeler burada kalır. `SPEC-temporal.md` ile çelişirse bu bölüm geçerlidir.

### 18.1 Amaç

`transfer`, `notification`'ı artık çağırmaz. Havale sonuçlanınca `transfer` kendi veritabanına bir olay yazar, Debezium bu olayı Kafka'ya taşır, `notification` Kafka'dan okuyup müşteriye bildirir.

Kazanç: `notification` ne kadar kapalı kalırsa kalsın havale bundan etkilenmez ve bildirim kaybolmaz. Önceden 10 denemeden sonra (yaklaşık 14 dakika) bildirimden vazgeçiliyordu.

### 18.2 Önceki ve bugünkü akış

```mermaid
flowchart LR
    subgraph once["Önceden"]
        T1[transfer] -->|"PUT /notifications/{id}"| N1[notification]
    end
    subgraph simdi["Şimdi"]
        T2[transfer] -->|"durum + olay, tek transaction"| DB[("transfer-db<br/>outbox tablosu")]
        DB -->|WAL| D[Debezium]
        D --> K["Kafka<br/>transfer.events"]
        K --> N2[notification]
        N2 --> NDB[(notification-db)]
    end
```

Fraud, bloke, FAST, capture ve release doğrudan çağrıdır (gRPC, 19. bölüm). Saga'nın bunların sonucuna göre karar vermesi gerekir; bildirimin sonucuna göre karar vermez.

### 18.3 Davranış

#### 18.3.1 Olayın yazılması (`transfer`)

- Havalenin sonucu (`COMPLETED`, `REJECTED`, `FAILED`) ile `outbox` satırı **aynı transaction'da** yazılır. Biri olmadan diğeri olmaz.
- "Ödeme onaylandı", paranın hesaptan düştüğü (capture) ve `status=COMPLETED` olduğu andır. Karşı bankanın kabulü tek başına yetmez; capture henüz yapılmamıştır.
- Bir havalenin tek olayı olur. Aynı activity ikinci kez çalışırsa ikinci satır oluşmaz (`aggregateid` benzersizdir).
- `transfer` Kafka'yı tanımaz: Kafka bağımlılığı ve ayarı yoktur. Kafka ya da Debezium kapalıyken havaleler tamamlanır.

`outbox` tablosu Debezium'un varsayılan kolonlarını kullanır:

| Kolon | Değer |
|---|---|
| `id` (UUID, PK) | Olayın kimliği |
| `aggregatetype` | `transfer` ya da `stock-order`; topic adını belirler |
| `aggregateid` (benzersiz) | `transferId` ya da `orderId`; Kafka mesajının anahtarı olur |
| `type` | `TransferFinished` ya da `StockOrderFinished` |
| `payload` (`bytea`) | Kafka'ya gidecek baytlar: şema kimliği ve Protobuf mesajı; eski satırlarda JSON metni |
| `created_at` | Yazılma zamanı |
| `traceparent` | Olayı doğuran isteğin izi (22.3.9); izlenmeyen işlerde ve eski satırlarda boş. Debezium bunu aynı adlı Kafka başlığına yazar |

Satırlar silinmez. Debezium'un okuma konumu kaybolursa olaylar bu tablodan yeniden üretilebilir. Eski satırların temizlenmesi kapsam dışıdır (18.7).

#### 18.3.2 Olay

Topic `transfer.events`, 3 partition. Sözleşme: `contracts/transfer_events.proto`; eski mesajlarınki `contracts/transfer-events.schema.json` (JSON Schema 2020-12).

```json
{
  "transferId": "7d0f5c3e-2a4b-4a53-9c1e-0b8f6d1a2c34",
  "senderIban": "TR060006200000000000001001",
  "receiverIban": "TR540006400000000000002001",
  "amount": "100.00",
  "outcome": "COMPLETED",
  "failureCode": null,
  "occurredAt": "2026-12-23T09:15:30Z"
}
```

- Header'lar: `id` (olayın kimliği) ve `eventType` (`TransferFinished`).
- **Mesaj Protobuf'tur** (`SPEC-schema-registry.md`); yukarıdaki JSON eski satırların biçimidir ve `notification` onu okumayı sürdürür.
- `outcome` ve `failureCode` bugünkü bildirim isteğindeki anlamlarını korur.
- Olay açık IBAN ve tutar taşır; bildirim metni bunlardan üretilir. Temporal geçmişinde yine bulunmazlar (AC-41). Kafka'da 7 gün saklanırlar.
- Yeni alan eklenebilir, tüketici tanımadığı alanı yok sayar. Alan silmek ya da anlamını değiştirmek yeni bir `eventType` gerektirir.

Hisse emrinin olayı `stock-order.events` topic'ine gider (`contracts/stock-order-events.schema.json`). `receiverIban` yerine `symbol`, `quantity` ve `price` taşır; bu bölümdeki diğer kurallar aynıdır, hatalı mesajları `stock-order.events.notification.dlt`'ye gider.

#### 18.3.3 Debezium

- Kafka Connect içinde tek connector: `transfer-db`'nin yalnızca `outbox` tablosunu okur, Outbox Event Router ile `transfer.events` ve `stock-order.events`'e yazar.
- PostgreSQL'in kendi eklentisi `pgoutput` kullanılır. `transfer-db` `wal_level=logical` ile çalışır; publication'ı Flyway migration'ı oluşturur.
- Connector ayarı depoda durur (`debezium/transfer-outbox.json`). Compose'daki `debezium-connector` servisi bunu `PUT` ile yükler, düşmüşse yeniden başlatır; tekrar çalışması zararsızdır. Servis açık kalır ve sağlık durumu connector'ın çalıştığını gösterir.
- **Debezium uzun süre kapalı kalırsa** PostgreSQL okunmamış WAL'ı saklar ve disk dolabilir, bu da havaleleri durdurur. Bu yüzden `max_slot_wal_keep_size=1GB` verilir. Sınır aşılırsa slot geçersiz olur ve connector yeniden kurulmalıdır; olaylar `outbox` tablosundan yeniden üretilir.

#### 18.3.4 Olayın okunması (`notification`)

- `PUT /notifications/{transferId}` kaldırılır. Servis yalnızca Kafka'dan beslenir; HTTP'de sadece `/actuator/health` kalır (port 8482).
- Consumer group `notification`. Kaydı olmayan grup en baştan okur.
- Okuma konumu, bildirim veritabanına yazıldıktan **sonra** ilerletilir.

Aynı olay birden çok kez gelebilir: Debezium ve Kafka hata sonrası **en az bir kez** teslim eder. Tekrarlar bugünkü gibi `transfer_id` birincil anahtarıyla elenir.

| Durum | Davranış |
|---|---|
| Aynı içerikle tekrar | Yok sayılır, ikinci bildirim oluşmaz |
| `notification-db` kapalı | Düzelene kadar denenir (1 sn'den 30 sn'ye büyüyen arayla); mesaj atlanmaz |
| Okunamayan ya da sözleşmeye uymayan mesaj | Denenmeden `transfer.events.notification.dlt` topic'ine gider, hata loglanır, sıradaki mesaja geçilir |
| Aynı `transferId`, farklı içerik | İlk kayıt korunur, mesaj DLT'ye gider |
| Tanınmayan `eventType` | Uyarı loglanıp atlanır |

Broker topic'i kendiliğinden açmaz; `transfer.events.notification.dlt`'yi ilk hatalı mesajda `notification` açar. DLT'deki mesaj özgün içeriğini ve header'larını korur, dolayısıyla maskesiz IBAN taşır.

#### 18.3.5 `notificationStatus` kaldırılır

`transfer` bildirimin gidip gitmediğini artık bilmez. Alan `GET /transfers/{id}` cevabından, sözleşmeden ve tablodan çıkar. **Bu, API'yi kullananlar için kırıcı bir değişikliktir.** Alanı tutup hep `PENDING` göstermek yanıltıcı olurdu.

#### 18.3.6 Süren havaleler

Workflow'dan bildirim adımı çıkar; son adım sonucun yazılmasıdır. Güncelleme sırasında sürmekte olan havaleler bozulmamalıdır:

- Değişiklik `Workflow.getVersion` ile, sonucun yazılmasından **önce** ayrılır. Kayıtlı `v1-*` geçmişleri oynatılabilir kalır (AC-43), yeni akış için `v2-*` geçmişleri eklenir.
- Sonucu eski kodla yazılmış ama bildirimi gitmemiş bir havale eski yoldan devam eder. O yoldaki `notifyCustomer` activity'si artık HTTP çağırmaz, `outbox`'a yazar; böylece bildirimi kaybolmaz.
- Güncellemede eski `transfer` örnekleri yenileri açılmadan durdurulur.

### 18.4 Teknoloji ve yapı

| Parça | Sürüm | Not |
|---|---|---|
| Kafka | `apache/kafka:4.4.0` | KRaft, tek broker |
| Debezium Connect | `quay.io/debezium/connect:3.8.0.Final` | PostgreSQL 18 ile #59'da kanıtlandı |
| Schema Registry | `quay.io/apicurio/apicurio-registry:3.4.0` | Olayların Protobuf şemaları, kendi PostgreSQL'inde |
| Kafka UI | `ghcr.io/huseyinbabal/kafka-ui:0.1.1` | Yalnızca yerel ortamda, topic'leri izlemek için |
| Spring Kafka | 4.1.2 | Sürümü Spring Boot yönetir; yalnızca `notification`'da |
| Testcontainers Kafka | Spring Boot yönetir | Test bağımlılığı |

```text
contracts/transfer-events.schema.json    yeni
contracts/notification.yaml              yalnızca health kalır
debezium/transfer-outbox.json            yeni, connector ayarı
transfer/                                outbox yazımı; NotificationClient silinir
notification/                            Kafka consumer; bildirim API'si silinir
compose.yaml                             kafka, connect ve connector kurulumu eklenir
```

Yerel portlar (yalnızca 127.0.0.1): Kafka `19092`, Connect `18083`, Kafka UI `18080` (`admin`/`admin`), Schema Registry `18084`. Connect'in alışılmış portu `8083`'ü `transfer` örnekleri kullanır.

Komutlar değişmez (`./mvnw clean verify`, `docker compose up -d --build --wait`). Akışı elle izlemek için:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic transfer.events --from-beginning
curl -s localhost:18083/connectors/transfer-outbox/status
```

### 18.5 Başarı kriterleri

Değişenler:

- **AC-01** Bildirim, havale `COMPLETED` olduktan sonraki 10 sn içinde oluşur. Kalan kısım aynıdır.
- **AC-24** Kalkar, yerine AC-54 gelir.
- **AC-28** Üç REST katılımcısı için geçerlidir. `notification`'ın karşılığı AC-55'tir.
- **AC-35** "Beş adım" yerine dört uzak adım ve sonucun yazılması.
- **AC-38** Yazılan ve okunan olaylar da sözleşme şemasına uyar.

Yeniler:

- **AC-52** Tamamlanan, reddedilen ve başarısız havalelerin her biri için `transfer.events`'te doğru sonuçlu tek olay ve bir bildirim oluşur.
- **AC-53** Durum ile olay birlikte yazılır: olay yazılamazsa durum da değişmez. Sonucu yazan activity iki kez çalışırsa tek olay oluşur.
- **AC-54** `notification` kapalıyken 20 havale `COMPLETED` olur. Servis açılınca 20 bildirimin hepsi, birer kez oluşur.
- **AC-55** Aynı olay iki kez gelirse tek bildirim oluşur. `notification`, bildirimi yazıp okuma konumunu ilerletmeden öldürülürse de sonuç aynıdır.
- **AC-56** Kafka ya da Debezium kapalıyken havaleler `COMPLETED` olur. Açılınca bekleyen bildirimler müdahalesiz gider.
- **AC-57** Bozuk bir mesaj DLT'ye gider ve arkasındaki geçerli mesajların bildirimi gecikmez.
- **AC-58** `notification-db` kapalıyken gelen olay kaybolmaz ve DLT'ye gitmez; veritabanı açılınca bildirim oluşur.
- **AC-59** Connector ilk kez kurulmadan önce yazılmış olaylar da Kafka'ya ulaşır.
- **AC-60** `v1-*` geçmişleri güncel kodla oynatılabilir. Sonucu eski kodla yazılıp bildirimi gitmemiş havalenin bildirimi gider.

**Test düzeyi:** `transfer` testleri Kafka'sız çalışır ve `outbox` satırına bakar. `notification` testleri gerçek Kafka kullanır (Testcontainers). Debezium yalnızca `e2e-tests`'te açılır: AC-01, AC-52, AC-54, AC-56 ve AC-59.

### 18.6 Riskler

- **Belgede yazmayan iki davranış:** Debezium'un PostgreSQL 18 ile çalıştığı ve connector'dan önce yazılmış satırları gönderdiği (AC-59) belgede açıkça geçmiyor. İkisi de #59'daki uçtan uca testle kanıtlandı; Debezium sürümü değişirse bu test belirleyicidir.
- **Bekleyen bildirim görünmez:** `notificationStatus` kalkınca biriken mesajlar yalnızca consumer lag'den ve DLT'den anlaşılır. Kubernetes'te lag alarmı vardır (22.3.13), Compose'da yoktur.
- **Kaynak:** Kafka ve Connect iki JVM daha demektir; yerel ortam ve uçtan uca testler ağırlaşır.
- **#19 ile çakışma:** Bekletilen dal aynı e2e dosyalarını değiştiriyor. Hangisi sonra birleşirse uyarlanır.

### 18.7 Sınırlar

15. bölüme ekler:

- **Her zaman:** Olay şemasını koddan önce değiştir. Olayı, anlattığı değişiklikle aynı transaction'da yaz.
- **Önce sor:** Yeni topic ya da ikinci connector eklemek.
- **Asla:** `transfer`'den Kafka'ya doğrudan yazma; veritabanı ile Kafka birlikte commit edilemez. Okuma konumunu bildirim yazılmadan ilerletme.

Kapsam dışı: gerçek SMS ya da e-posta, `notification`'dan `transfer`'e geri bildirim, bildirim sorgulama API'si, DLT'yi yeniden işleme aracı, `outbox` temizliği, Schema Registry, Kafka kimlik doğrulaması ve çoklu broker, diğer adımların asenkron yapılması.

### 18.8 Karara bağlanan sorular

1. **Reddedilen ve başarısız havaleler de olay üretir**; yalnızca onaylananlar gitseydi müşteri reddi öğrenemezdi.
2. **`notificationStatus` API'den kalkar** (18.3.5).
3. **Olaylar yalnızca `transfer-db`'den gelir.** Havalenin sonucunu yalnızca `transfer` bilir; `fast-gateway` karşı bankayı temsil eder.

## 19. Servisler arası iletişimin gRPC olması

Durum: uygulandı (2026-12-23).

1-18 bu değişikliğe göre güncellendi; ayrıntılar ve gerekçeler burada kalır. `SPEC-temporal.md` ile çelişirse bu bölüm geçerlidir.

### 19.1 Amaç

Müşteri `transfer` ile REST üzerinden konuşmaya devam eder. `transfer`'in `account`, `fraud` ve `fast-gateway`'e yaptığı çağrılar gRPC olur.

Kazanç: sözleşme koddan ayrı bir belge olmaktan çıkar; istemci ve sunucu kodu aynı `.proto` dosyasından üretilir, uymayan kod derlenmez. İş reddi ile teknik hata ayrı yerlerde taşınır. Hız bir gerekçe değildir; ölçülmedi.

K1-K4, saga adımları, deneme sayıları ve beklemeler (4.4) **değişmez**.

### 19.2 Kapsam

```mermaid
flowchart LR
    M([Müşteri]) -->|REST| T[transfer]
    T -->|gRPC| A[account]
    T -->|gRPC| F[fraud]
    T -->|gRPC| G[fast-gateway]
    T -.->|outbox, Debezium, Kafka| N[notification]
    O([İnsan ve testler]) -->|REST| A
    O -->|REST| G
```

| İletişim | Önceden | Şimdi |
|---|---|---|
| Müşteri → `transfer` (`/transfers`) | REST | **REST, değişmez** |
| `transfer` → `account`: bloke, capture, release | REST | gRPC |
| `transfer` → `fraud`: kontrol | REST | gRPC |
| `transfer` → `fast-gateway`: ödeme, sorgu | REST | gRPC |
| `transfer` → `notification` | Kafka (18. bölüm) | Kafka, değişmez |
| `GET /accounts/{iban}`, `PUT /simulator/behaviors/{receiverIban}` | REST | REST; başka servis çağırmaz, insan ve testler kullanır |
| `/actuator/health` | HTTP | HTTP |

gRPC'ye geçen REST uçları silindi; aynı iş için iki giriş yoktur.

### 19.3 Davranış

#### 19.3.1 Sözleşme

`contracts/` altında `account.proto`, `fraud.proto`, `fast_gateway.proto` ve `stock.proto` bulunur. Her servis ihtiyacı olan dosyadan **kendi** kodunu üretir; ortak Java modülü yine yoktur. Üretilen kod depoya girmez.

```protobuf
syntax = "proto3";

package bank.account.v1;

option java_multiple_files = true;
option java_package = "com.bank.account.v1";

service HoldService {
  rpc PlaceHold(PlaceHoldRequest) returns (PlaceHoldResponse);
  rpc CaptureHold(CaptureHoldRequest) returns (CaptureHoldResponse);
  rpc ReleaseHold(ReleaseHoldRequest) returns (ReleaseHoldResponse);
}

message PlaceHoldRequest {
  string transfer_id = 1;  // UUID
  string iban = 2;
  string amount = 3;       // "100.00"; tam iki ondalık
}

message PlaceHoldResponse {
  oneof result {
    Placed placed = 1;
    Rejection rejection = 2;
  }

  message Placed {}

  enum Rejection {
    REJECTION_UNSPECIFIED = 0;
    INSUFFICIENT_FUNDS = 1;
    ACCOUNT_NOT_FOUND = 2;
  }
}
// Capture ve release aynı düzendedir.
```

| Servis | Metot | İş sonucu |
|---|---|---|
| `HoldService` | `PlaceHold` | kondu; `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND` |
| | `CaptureHold`, `ReleaseHold` | yapıldı |
| `FraudService` | `CheckTransfer` | onay; `FRAUD_LIMIT_EXCEEDED`, `FRAUD_BLACKLISTED` |
| `PaymentService` | `SendPayment` | kabul; `RECEIVER_ACCOUNT_CLOSED`, `FAST_REJECTED` |
| | `GetPayment` | kabul, ret (nedeniyle) ya da **kayıtlı değil** |
| `OrderService` | `PlaceOrder` | gerçekleşti; `STOCK_REJECTED` |
| | `GetOrder` | gerçekleşti, ret ya da **kayıtlı değil** |

- Tutar metindir; `double` ve `float` kullanılmaz.
- Boş `oneof` ve `UNSPECIFIED` geçerli sonuç sayılmaz, çağıran `UNKNOWN` görür. Yeni eklenen, istemcinin tanımadığı bir ret kodu da böyledir.
- Alan numarası değiştirilmez ve silinen numara yeniden kullanılmaz (`reserved`).

#### 19.3.2 Sonuç ve hata nerede taşınır

**Kural:** İş sonucu (ret dahil) başarılı cevabın içindedir. gRPC hata kodu yalnızca iş yapılamadığında kullanılır.

Bunun nedeni, bazı gRPC hata kodlarını servis değil **kütüphanenin kendisi** üretebilmesidir. Ret hata koduyla taşınsaydı, kütüphanenin ürettiği bir hata karşı bankanın reddi sanılıp bloke yanlışlıkla kaldırılabilirdi.

Servisin bilerek döndüğü hata, `google.rpc.ErrorInfo` ayrıntısı taşır (`domain`: `bank.account` gibi, `reason`: aşağıdaki kod). Ayrıntısı olmayan hata servisten gelmiş sayılmaz.

| Durum | REST'teki karşılığı | gRPC |
|---|---|---|
| İş reddi | `422` + kod | `OK`, cevapta ret kodu |
| Ödeme sorgusunda kayıt yok | `404 PAYMENT_NOT_FOUND` | `OK`, "kayıtlı değil" |
| Geçersiz istek | `400 INVALID_REQUEST` | `INVALID_ARGUMENT` + `INVALID_REQUEST` |
| Capture'da bloke yok | `404 HOLD_NOT_FOUND` | `NOT_FOUND` + `HOLD_NOT_FOUND` |
| Aynı kimlik, farklı içerik | `409 IDEMPOTENCY_CONFLICT` | `FAILED_PRECONDITION` + `IDEMPOTENCY_CONFLICT` |
| Bloke durumu uygun değil | `409 HOLD_ALREADY_RELEASED` vb. | `FAILED_PRECONDITION` + aynı kod |
| Veritabanına hiç bağlanılamadı | `503 TEMPORARILY_UNAVAILABLE` | `UNAVAILABLE` + `TEMPORARILY_UNAVAILABLE` |
| Beklenmeyen hata | `500` | `INTERNAL`, ayrıntısız; iç bilgi sızdırmaz |

#### 19.3.3 Cevapların sınıflandırılması (4.1'in yerine)

`transfer` sırayla bakar, ilk uyan geçerlidir:

| # | Ne geldi | Sınıf |
|---|---|---|
| 1 | `OK`, başarı sonucu | `SUCCESS` |
| 2 | `OK`, tanınan ret kodu | `REJECTED` |
| 3 | `UNAVAILABLE` + `TEMPORARILY_UNAVAILABLE` ayrıntısı | `NOT_PROCESSED` |
| 4 | Ayrıntısı olan `INVALID_ARGUMENT`, `NOT_FOUND`, `FAILED_PRECONDITION` | `REJECTED`; bugünkü `400`, `404`, `409` ile aynı işlenir |
| 5 | Bağlantı **hiç kurulamadı**: `UNAVAILABLE` ve neden zincirinde `ConnectException` ya da `UnknownHostException` | `NOT_PROCESSED` |
| 6 | Diğer her şey: `DEADLINE_EXCEEDED`, `CANCELLED`, `INTERNAL`, ayrıntısız `UNAVAILABLE`, `UNIMPLEMENTED`, tanınmayan cevap | `UNKNOWN` |

`UNAVAILABLE` tek başına **hiçbir şey kanıtlamaz**. grpc-java 1.84.1 ile gerçek bağlantılar üzerinde ölçüldü (2026-12-23; Mac'te ve servis imajıyla aynı Linux'ta aynı sonuç):

| Durum | Kod | Nedeninde 5. satırdaki istisna | İstek işlendi mi? |
|---|---|---|---|
| Port kapalı | `UNAVAILABLE` | var | hayır |
| Adres cevap vermiyor, 1 sn | `UNAVAILABLE` | var | hayır |
| Servisin adı çözülmüyor (Compose'da durdurulmuş konteyner) | `UNAVAILABLE` | var | hayır |
| İstek işlendi, sonra bağlantı koptu | `UNAVAILABLE` | **yok** | **evet** |
| Cevap süresi doldu | `DEADLINE_EXCEEDED` | yok | **evet** |
| Sunucu çağrı sırasında kapandı | `CANCELLED` | yok | **evet** |

Yanlış sınıflandırmanın iki yönü eşit değildir. `NOT_PROCESSED`'i `UNKNOWN` saymak havaleyi yavaşlatır; tersi K1'i bozar. Bu yüzden şüphede `UNKNOWN` seçilir.

#### 19.3.4 İstemci

- **Süreler** 4.4'teki gibidir: bağlantı 1 sn; cevap 2 sn, FAST'te ve hisse emrinde 5 sn. gRPC'nin deadline'ı bağlantıyı da kapsar, bu yüzden bağlantı ve cevap süresinin toplamıdır (3 ve 6 sn). Her çağrıda deadline zorunludur; gRPC'nin varsayılanı sınırsız beklemektir.
- **Otomatik tekrar kapalıdır** (`disableRetry`). gRPC bazı çağrıları kendiliğinden yeniden gönderir; her deneme Temporal geçmişinde görünmelidir.
- **Yeniden bağlanma:** Kopan kanal giderek uzayan aralıklarla bağlanmayı dener ve arada gelen çağrıları hemen reddeder. Düzelen servis bu yüzden geç fark edilebilir, FAST'in 5 denemesi boşa gidebilir. İstemci, kanal hata durumundaysa çağrıdan önce beklemeyi sıfırlar (`resetConnectBackoff`) ve bağlantıya bağlantı süresi (1 sn) kadar zaman tanır; bu süre deadline'ın içindedir.
- **Birden çok örnek:** Kanal `dns:///` adresiyle ve `round_robin` ile açılır. gRPC'nin varsayılanı bütün çağrıları tek bağlantıdan, yani tek örneğe gönderir; `account`'un üç örneğinden ikisi boş dururdu.
- **Havale kimliği loglar için de gider.** Bir client interceptor, `transferId`'yi her çağrının metadata'sına `x-transfer-id` olarak koyar. İş kararı buna dayanmaz; tekilleştirme mesajdaki `transfer_id` iledir. Yeni bir kimlik üretilmez, havalenin kimliği bütün adımlarda ortaktır.

#### 19.3.5 Sunucu

- gRPC kendi portundan yayınlanır, HTTP portu sağlık ve kalan REST uçları için durur:

| Servis | HTTP | gRPC |
|---|---|---|
| `account` | 8182 | 9182 |
| `fraud` | 8282 | 9282 |
| `fast-gateway` | 8382 | 9382 |
| `stock` | 8582 | 9582 |

- İş mantığı değişmez: gRPC sınıfları, bugünkü controller'lar gibi var olan servis sınıflarını çağırır. Idempotency, bloke tablosu (5.3) ve doğrulama kuralları aynıdır.
- `ACCEPT_NO_RESPONSE` ve `DROP_NO_RESPONSE` modlarında çağrı thread tutmadan cevapsız bırakılır. `UNAVAILABLE` modu, `TEMPORARILY_UNAVAILABLE` ayrıntılı hata döner.
- Bir server interceptor `x-transfer-id`'yi log bağlamına (MDC) yazar; çağrı sırasında yazılan her satır, hata satırları dahil, kimliği `[...]` içinde taşır. Metadata yoksa ya da UUID değilse yok sayılır ve değeri loga yazılmaz. gRPC thread'leri yeniden kullandığı için kimlik her olaydan sonra kaldırılır; kalsaydı bir havalenin kimliği başkasının loguna geçerdi.
- Reflection açıktır; `grpcurl` ile `.proto` dosyası vermeden çağrı yapılabilir. Portlar yalnızca 127.0.0.1'e açılır, TLS ve kimlik doğrulama REST'teki gibi yoktur.

#### 19.3.6 Süren havaleler ve geçiş

- Workflow kodu ve adımları **değişmez**, `getVersion` gerekmez. Activity sonucunun (`StepResult`) Temporal'daki biçimi korunur: ret bugünkü durum sayılarıyla (`422`, `409` vb.) yazılmaya devam eder. `v1-*` ve `v2-*` geçmişleri değişmeden oynatılır.
- Geçiş servis servis yapılır: önce katılımcı gRPC'yi REST'in **yanında** açar, sonra `transfer` o servise gRPC ile gider, en son REST ucu silinir. Her adımda sistem çalışır durumdadır.

### 19.4 Teknoloji ve yapı

| Parça | Sürüm | Not |
|---|---|---|
| `spring-boot-starter-grpc-server` | Spring Boot 4.1.2 yönetir | Katılımcılar için. Spring gRPC 1.1.2, grpc-java 1.84.1, Netty |
| `spring-boot-starter-grpc-client` | Spring Boot 4.1.2 yönetir | `transfer`'in istemcisi için. Kanalları Spring kurar ve kapatır; adres `spring.grpc.client.channel.<ad>.target`, 19.3.4'teki ayarlar `GrpcChannelBuilderCustomizer` ile verilir. Hata sınıflandırması ve yeniden bağlanma bizim kodumuzdur. `grpc-netty` çıkarılır, Temporal'ın da kullandığı `grpc-netty-shaded` (1.84.1) kullanılır. |
| `io.github.ascopes:protobuf-maven-plugin` | 5.1.11, Spring Boot yönetir | `contracts/`'tan kod üretir; `protoc`'u kendisi indirir |

`ErrorInfo` için gereken `proto-google-common-protos` doğrudan ya da dolaylı bağımlılık olarak gelir. WireMock kaldırıldı.

```text
contracts/account.proto, fraud.proto, fast_gateway.proto    yeni
contracts/account.yaml          hesap sorgusu ve health kalır
contracts/fast-gateway.yaml     simülatör ucu ve health kalır
contracts/fraud.yaml            yalnızca health kalır
account/ fraud/ fast-gateway/   grpc/ paketi eklenir, taşınan controller'lar silinir
transfer/.../client/            ParticipantHttp yerine gRPC istemcisi, yeni sınıflandırma
compose.yaml                    gRPC portları ve adresleri
```

Derleme, test ve Compose komutları değişmez. Elle denemek için (`grpcurl` kurulu olmalıdır):

```bash
grpcurl -plaintext -d '{"transfer_id":"7d0f5c3e-2a4b-4a53-9c1e-0b8f6d1a2c34"}' \
  localhost:9382 bank.fastgateway.v1.PaymentService/GetPayment
```

### 19.5 Başarı kriterleri

Var olan bütün kriterler yeşil kalır; hata senaryoları gRPC karşılıklarıyla sınanır. Değişen:

- **AC-28** gRPC katılımcılarının hepsi için geçerlidir.
- **AC-38** Olaylar ve kalan REST uçları şemayla doğrulanır. gRPC'nin biçimini üretilen kod, içerik kurallarını (IBAN, tutar, UUID) katılımcı testleri korur.

Yeniler:

- **AC-61** Bir havale boyunca `transfer`'den katılımcılara HTTP/REST isteği gitmez; taşınan REST uçları `404` döner. `/transfers` sözleşmesi bu değişiklikten etkilenmez.
- **AC-62** 19.3.3'teki altı satırın her biri **gerçek ağ bağlantısıyla** sınanır; bellek içi gRPC taşıması bu hataları üretmez.
- **AC-63** Karşı banka ödemeyi kaydettikten sonra bağlantı koparsa havale belirsiz sayılır: bloke kalkmaz, önce sorgu yapılır, tek ödemeyle `COMPLETED` olur.
- **AC-64** FAST kapalıyken gönderilen havale 5 denemeden sonra `FAST_UNAVAILABLE` olur ve bloke kalkar; "bağlanılamadı" belirsizlik sayılmaz.
- **AC-65** Katılımcı 1 dakika kapalı kalıp açılınca sonraki ilk deneme ona ulaşır.
- **AC-66** Birden çok `account` örneği varken çağrılar hepsine dağılır; ölüp dönen örnek de yeniden çağrı alır.
- **AC-67** Kütüphanenin ürettiği hiçbir hata ret sayılmaz: ayrıntısız her gRPC hata kodu için FAST adımında release çağrılmaz.
- **AC-68** `v1-*` ve `v2-*` geçmişleri değişmeden oynatılır; REST'li sürümle başlamış bir havale gRPC'li sürümle tamamlanır.

**Test düzeyi:** Katılımcı testleri gerçek gRPC portuna bağlanır. `transfer` testlerinde WireMock'un yerini, istendiğinde bağlantıyı koparabilen sahte bir gRPC sunucusu alır.

### 19.6 Riskler

- **Sınıflandırma kütüphanenin iç davranışına dayanır.** Neden zincirindeki istisnalar belgelenmiş bir söz değildir; grpc-java sürümü değişince farklı olabilir. AC-62 bunu her derlemede sınar. Neden kaybolursa sonuç `UNKNOWN` olur, para güvendedir ama AC-64 düşer.
- **Elle deneme zorlaşır.** Bloke, fraud ve ödeme artık `curl` ile çağrılamaz. Tarayıcı ve genel HTTP araçları da göremez.
- **Yeni örnekler geç fark edilir.** İstemci DNS'e yalnızca bağlantı sorunlarında yeniden bakar; sonradan eklenen `account` örneği hemen yük almayabilir. Yerel ortamda örnek sayısı baştan sabittir.

### 19.7 Sınırlar

15. bölüme ekler:

- **Her zaman:** `.proto` dosyasını koddan önce değiştir. Her çağrıya deadline ver.
- **Önce sor:** Var olan bir alanın anlamını ya da türünü değiştirmek.
- **Asla:** İş reddini gRPC hata koduyla taşıma. `UNAVAILABLE` kodunu tek başına "işlenmedi" sayma. gRPC'nin otomatik tekrarını açma.

Kapsam dışı: müşteri API'sinin gRPC olması, streaming, TLS/mTLS, service mesh ve L7 yük dengeleyici, gRPC-Gateway, `buf` ile uyumluluk denetimi.

### 19.8 Karara bağlanan sorular

1. **`notification` Kafka'da kalır.** gRPC'ye alınsaydı 18. bölümle kazanılan bağımsızlık kaybolurdu.
2. **Hesap sorgusu ve simülatör ayarı REST kalır.** Bunları servisler değil, insan ve testler çağırır.
3. **Sıra:** önce bu değişiklik, sonra 18. bölümün kalanı (#61, #63, #64), sonra hisse alımı.

## 20. Değişiklik: GitHub Actions ile CI

Durum: onaylandı (2026-12-23), henüz uygulanmadı.

Bu bölüm davranış değiştirmez; 10. bölümdeki komutları her PR'da kendiliğinden çalıştırır.

### 20.1 Amaç

PR'ı inceleyen kişi, kodu kendi makinesinde çalıştırmadan üç soruya cevap bulur: derleniyor ve biçimi doğru mu, değişen servisin testleri geçiyor mu, coverage nasıl değişti?

### 20.2 Ne zaman ne çalışır

| İş | PR açılınca ya da güncellenince | Sürüm etiketi (`v*`) gönderilince |
|---|---|---|
| Lint | hep | hep |
| Servis testleri ve coverage | yalnızca etkilenen servisler | altısı da |
| Docker imajları | yalnızca etkilenen servisler, yalnızca derlenir | altısı da; testler geçince GHCR'a gönderilir |
| Uçtan uca testler | çalışmaz | hep |
| Coverage yorumu | en az bir servis test edildiyse | yok; sonuç sonraki PR'lar için saklanır |

İşler birbirini beklemeden paralel çalışır; her servisin testi ayrı bir makinededir. İki istisna vardır: coverage yorumu testleri, imaj gönderimi bütün testleri (uçtan uca dahil) bekler. PR'a yeni commit gelince eski çalışma iptal edilir.

`main`'e birleştirme hiçbir iş başlatmaz. Bütün işler `v` ile başlayan bir etiket gönderilince çalışır (`git tag v1.0.0 && git push origin v1.0.0`). Sürüm çalışmaları aynı anda çalışmaz; süren iptal edilmez, yenisi onu bekler.

Etikette altı servisin de test edilmesinin iki nedeni var: PR'ların karşılaştırılacağı tam bir coverage tablosu gerekir ve ayrı ayrı yeşil olan iki PR birleşince bozulabilir.

**Etkilenen servis** değişen dosyadan bulunur:

| Değişen dosya | Test | İmaj |
|---|---|---|
| `transfer/`, `account/`, `fraud/`, `fast-gateway/`, `stock/`, `notification/` | o servis | o servis |
| `contracts/`, kök `pom.xml`, `mvnw`, `.mvn/`, `.github/` | altısı da | altısı da |
| `Dockerfile`, `.dockerignore`, `compose.yaml` | yok | altısı da |
| `e2e-tests/`, `debezium/` | yok (lint, uçtan uca testleri derler) | yok |
| `gitops/` | yok (lint, manifestleri denetler) | `gitops/debezium-plugin/` değişirse yalnızca Debezium eklentisi |
| `*.md`, `tasks/`, `kafka-ui/`, `redocly.yaml`, `.gitignore` | yok | yok |
| Listede olmayan her dosya | altısı da | altısı da |

Son satır bilinçlidir: yeni bir klasör unutulursa fazla test çalışır, eksik test çalışmaz. Karşılaştırma son commit'le değil PR'ın tamamıyla yapılır; son commit yalnızca README'yi değiştirse bile PR'daki servisin testi yine çalışır.

### 20.3 İşler

- **Lint:** `./mvnw spotless:check`, artı `e2e-tests`'in derlenmesi. Uçtan uca testler PR'da çalışmadığı için en azından derlendikleri burada görülür. `gitops/` manifestleri de burada denetlenir (22.4), alarm kuralları da burada sınanır (22.3.13).
  - **Protobuf uyumluluğu:** PR'da `contracts/*.proto`, `buf breaking` ile hedef daldakilerle karşılaştırılır (`contracts/buf.yaml`). Alan eklenebilir; alanın numarası, tipi ve adı değişemez, gRPC çağrısı silinemez. Silinen alanın numarası ve adı `reserved` yapılır. Schema Registry olay şemalarını yine de açılışta denetler; gRPC sözleşmelerini yalnızca bu adım korur.
- **Test:** servis başına `./mvnw -pl <servis> verify`; birim ve entegrasyon testleri birlikte. Testler Docker'ı runner'ın kendisinden kullanır.
- **Docker imajı:** `docker buildx bake`, servis tanımlarını `compose.yaml`'dan okur; Maven derlemesi bütün servisler için bir kez çalışır. PR'da imaj yalnızca derlenir. Sürüm etiketinde `ghcr.io/huseyinbabal/banking-demo/<servis>` adıyla; commit SHA'sı, sürüm (`v1.0.0`) ve `latest` etiketiyle gönderilir. Bir test düşerse hiçbir imaj gönderilmez. `latest` yalnızca en büyük sürümün çalışmasında taşınır.
- **Mimari:** Gönderilen imajlar `linux/amd64` ve `linux/arm64` içerir; GitHub makineleri amd64, geliştirici Mac'leri arm64'tür. Jar mimariden bağımsız olduğu için yalnızca son katman iki kez hazırlanır.
- **Uçtan uca:** `./mvnw -pl e2e-tests -am verify`, diğer modüllerin testleri tekrar edilmeden.
- **Sonuç (`ci`):** bütün işlerin sonucunu tek kontrolde toplar. Bir iş düşerse ya da iptal olursa kırmızıdır, gerekmediği için atlananlar sorun sayılmaz. `main`'e birleştirmek için yalnızca bu kontrol zorunludur; servis testleri her PR'da çalışmadığı için tek tek zorunlu yapılamaz.

Test düşünce surefire ve failsafe raporları indirilebilir dosya olarak eklenir.

### 20.4 Coverage

- **Araç:** JaCoCo. Birim ve entegrasyon testleri birlikte ölçülür. Yerel komutları yavaşlatmamak için yalnızca `-Pcoverage` ile açılır.
- **Ölçülen:** satır ve dal (branch). `.proto`'dan üretilen kod (`com.bank.*.v1`) sayılmaz; bizim yazmadığımız binlerce satır yüzdeyi anlamsız kılardı.
- **Ölçülmeyen:** testin ayrı süreç olarak açtığı uygulama (`CrashRecoveryIT`, `TwoInstancesIT`, `CrashIT`) ve uçtan uca testlerin konteynerleri. Buralarda çalışan kod kapsanmamış görünebilir.
- **Karşılaştırma:** en son tam çalışmanın (sürüm etiketi) coverage sonucu. Son etiketten sonra birleşen başka PR'ların etkisi de Değişim sütununda görünür; sık etiket farkı küçültür.
- **Eşik yoktur.** Düşen coverage derlemeyi kırmaz; 13. bölümdeki karar (yüzde hedefi yerine kriter başına test) geçerlidir. Tablo bilgi verir.

PR'a tek yorum yazılır, sonraki commit'lerde **aynı yorum güncellenir**:

> **Coverage** (son tam çalışma `5b78f55` ile karşılaştırma)
>
> | Servis | Satır | Değişim | Dal | Değişim |
> |---|---|---|---|---|
> | account | %97,1 | 🟢 ▲ +0,4 | %87,4 | 0,0 |
> | transfer | %95,9 | 🔴 ▼ −1,3 | %94,0 | 🔴 ▼ −0,6 |
>
> Testi çalışmayan servisler: fraud, fast-gateway, notification

(Sayılar örnektir.) Karşılaştırılacak sonuç yoksa Değişim sütunu `—` olur ve nedeni yazılır; ilk PR'da böyle olacaktır.

**Bugünkü değerler** (`feat/75` dalı, JaCoCo 0.8.16, Java 25):

| Servis | Satır | Dal |
|---|---|---|
| account | %96,7 | %87,4 |
| fast-gateway | %96,9 | %90,1 |
| fraud | %98,3 | %95,3 |
| notification | %97,2 | %82,0 |
| transfer | %97,2 | %94,6 |

Üretilen kod da sayılsaydı `.proto` kullanan dört serviste ölçülen satırların çoğu bizim yazmadığımız kod olurdu (`transfer`'de 667'ye karşı 4431 satır).

### 20.5 Güvenlik

Depo herkese açıktır, PR'ı herkes açabilir.

- İş akışı `pull_request` olayıyla çalışır. `pull_request_target` **kullanılmaz**: dışarıdan gelen kodu yazma yetkisiyle çalıştırırdı.
- Varsayılan yetki yalnızca okumadır; `pull-requests: write` yalnızca yorumu yazan işe, `packages: write` yalnızca sürüm etiketinde imaj gönderen işe verilir. GHCR'a GitHub'ın kendi geçici token'ıyla girilir.
- Fork'tan gelen PR'da GitHub yazma yetkisi vermez, yorum yazılamaz. Tablo o durumda çalışma özetinde görünür ve iş kırmızı olmaz.
- Karşılaştırma yalnızca bu depoya gönderilen sürüm etiketlerinin ürettiği sonuçla yapılır; bir PR'ın aynı adla yüklediği dosya kullanılmaz.
- Yalnızca `actions/*` ve `docker/*` action'ları kullanılır, sürümleri commit SHA'sına sabitlenir. Yorum ve tablo için dışarıdan action alınmaz. Gizli bilgi gerekmez.

### 20.6 Teknoloji ve yapı

| Parça | Sürüm |
|---|---|
| `org.jacoco:jacoco-maven-plugin` | 0.8.16 (yeni bağımlılık, yalnızca derlemede) |
| `docker/setup-buildx-action`, `setup-qemu-action`, `login-action` | v4 |
| `actions/checkout`, `setup-java`, `upload-artifact`, `download-artifact` | v7, v6, v7, v8 |
| Runner | `ubuntu-24.04`; herkese açık depoda 4 CPU, 16 GB ve ücretsiz |

```text
.github/workflows/ci.yml          bütün işler
.github/scripts/                  etkilenen servisler, coverage tablosu, imajlar; Python ve bash, ek paket yok
.github/scripts/tests/            Python betiklerinin birim testleri; lint işinde çalışır
pom.xml                           coverage profili
Dockerfile                        derleme katmanı makinenin kendi mimarisinde çalışır
```

```bash
./mvnw -Pcoverage -pl account verify              # yerelde coverage: account/target/site/jacoco/index.html
python3 -m unittest discover .github/scripts/tests
```

### 20.7 Başarı kriterleri

- **AC-69** Yalnızca `account/` değişen PR'da `account`'un testi ve imajı çalışır, diğerlerininki çalışmaz.
- **AC-70** `contracts/` ya da kök `pom.xml` değişen PR'da altı servisin testi de çalışır. Tanınmayan dosyada da böyledir.
- **AC-71** Yalnızca doküman değişen PR'da servis testi ve imaj derlemesi çalışmaz, `ci` kontrolü yeşil olur.
- **AC-72** Uçtan uca testler PR'da ve `main`'e birleşmede çalışmaz, her sürüm etiketinde çalışır.
- **AC-73** Düşen test, biçim hatası ya da derlenmeyen imaj `ci` kontrolünü kırmızı yapar.
- **AC-74** PR'da coverage tablosu tek yorumdur; ikinci commit yeni yorum açmaz, var olanı günceller.
- **AC-75** Tablodaki değişim, PR ile son tam çalışmanın değerlerinin farkıdır. Karşılaştırma yoksa sıfır değil `—` yazar.
- **AC-76** Yazma yetkisi olmayan PR'da işler çalışır, tablo çalışma özetine yazılır, `ci` yetki yüzünden kırmızı olmaz.
- **AC-77** `ci` kontrolü kırmızıyken ya da bitmemişken PR `main`'e birleştirilemez.
- **AC-78** Sürüm etiketinde bütün testler yeşilse altı servisin imajı GHCR'da o commit'in SHA'sı ve sürüm adıyla bulunur, en büyük sürümse `latest` de onu gösterir; bir test düşerse hiçbiri değişmez. PR'dan ve `main`'e birleşmeden imaj gönderilmez.
- **AC-79** Aynı imaj etiketi hem amd64 hem arm64 makinede çalışır.

**Test düzeyi:** Dosyadan servis bulma ve tablo üretme betikleri birim testiyle sınanır. AC-69, AC-71, AC-73 ve AC-74 gerçek PR'larda gözle doğrulanır; iş akışı yerelde çalıştırılamaz. AC-76 için fork gerekir, denenemezse PR'da açıkça yazılır.

### 20.8 Riskler

- **Uçtan uca hata ancak etikette görülür.** Servislerin arasını bozan bir PR yeşil görünüp `main`'i kırabilir ve bu, sonraki sürüm etiketine kadar fark edilmez; o arada birleşen PR'lar arasında nedeni aramak gerekir.
- **Maven önbelleği.** GitHub, PR'a yalnızca kendi ve hedef dalının önbelleğini verir. `main`'de iş çalışmadığı için `pom.xml` değişince her PR'ın ilk çalışması bağımlılıkları yeniden indirir.
- **İmajlar ilk gönderimde kapalıdır.** GHCR yeni paketi özel açar, deponun görünürlüğünü almaz. Herkesin çekebilmesi için depo sahibi altı paketi elle açar; açılan paket geri kapatılamaz.
- **Zamana duyarlı testler.** Bazı testler sürelere dayanıyor ve GitHub makineleri farklı hızda; ilk çalışmalarda yerelde görülmeyen düşüşler çıkabilir. Çözüm testi düzeltmektir, otomatik tekrar açılmaz.
- **İndirme sınırları.** Her iş imajları Docker Hub'dan yeniden indirir; sınıra takılırsa iş hatasız kodda da düşer ve kontrol zorunlu olduğu için birleştirmeyi bekletir.

### 20.9 Sınırlar

- **Her zaman:** Yeni servis eklenince 20.2'deki listeye ve test listesine ekle.
- **Önce sor:** İmajı GHCR dışında bir yere ya da PR'dan göndermek, coverage eşiği koymak, birleştirme kuralını değiştirmek, yeni bir action kullanmak.
- **Asla:** `pull_request_target` ile PR kodu çalıştırma. Düşen testi CI'da atlayarak geçirme.

Kapsam dışı: dağıtım, `compose.yaml`'ın GHCR imajlarını kullanması, eski imajların silinmesi, imaj güvenlik taraması, bağımlılık güncelleme botu, `contracts/` için Redocly denetimi.

### 20.10 Karara bağlanan sorular

1. **Lint yalnızca Spotless'tır.**
2. **Uçtan uca testler yalnızca sürüm etiketinde çalışır** (önceki karar: `main`'e her birleşmede), `e2e-tests/` ya da `debezium/` değişen PR'da da çalışmaz. PR'da yalnızca derlendikleri denetlenir.
3. **`ci` kontrolü birleştirme için zorunludur.** Kural en son, iş akışı birkaç PR'da sorunsuz çalıştıktan sonra depo ayarından açılır; önce açılsaydı `ci` işi `main`'de henüz yokken bütün PR'lar beklerdi.
4. **İmajlar GHCR'dadır.** Yalnızca sürüm etiketinden ve testler geçtikten sonra gönderilir; `latest` her zaman sınanmış bir commit'tir.

## 21. Değişiklik: müşteri uygulamasıyla contract test

Durum: **onaylandı** (2026-12-24), henüz uygulanmadı.

Bu bölüm `transfer`'in davranışını değiştirmez; müşteri uygulamasının güvendiği davranışı teste bağlar.

### 21.1 Amaç

`transfer`'in cevapları bugün `contracts/transfer.yaml` ile karşılaştırılıyor (AC-38). Kod ve sözleşme **birlikte** değişirse bu testler yeşil kalır, ama eski alanı kullanan müşteri uygulaması bozulur. `notificationStatus` böyle kaldırıldı (18.3.5).

Consumer-driven contract testte beklentiyi API'yi sunan değil, kullanan taraf yazar. `transfer` bu beklentiyi bozarsa kendi testi düşer.

### 21.2 Kapsam

Tüketici mobil uygulamadır. Depoda böyle bir uygulama olmadığı için onu `mobile-client` modülü temsil eder. Gerçek uygulama gelince sözleşmeleri onun ekibi yazar.

| Senaryo | Havale | Hisse emri |
|---|---|---|
| Başlatma: `202`, kimlik ve `PENDING` | var | var |
| Aynı anahtar, farklı içerik: `409 IDEMPOTENCY_KEY_REUSED` | var | var |
| Geçersiz istek: `400 INVALID_REQUEST` | var | var |
| Sorgu: `PENDING`, `COMPLETED`, `REJECTED` ve nedeni, `FAILED` ve nedeni | var | var |
| Sorgu: kayıt yok, `404` | var | var |

Servisler arası gRPC çağrıları ve Kafka olayları kapsam dışıdır.

### 21.3 Nasıl çalışır

```mermaid
flowchart LR
    C["contracts/consumers/mobile-client/*.yaml"]
    C -->|sahte transfer üretilir| M["mobile-client testleri"]
    C -->|test üretilir| T["transfer testleri<br/>(gerçek HTTP ve PostgreSQL)"]
```

- **Sözleşme**, bir istek ve ona beklenen cevaptır (YAML). Yalnızca uygulamanın **kullandığı** alanları yazar; `transfer` yeni alan eklediğinde test düşmez.
- **`mobile-client`**, `transfer`'i çağıran küçük bir HTTP istemcisidir. Testinde Stub Runner aynı YAML'lardan sahte bir `transfer` açar. Docker gerekmez. Servis değildir; imajı ve Compose kaydı yoktur.
- **`transfer`** tarafında eklenti her sözleşme için bir `*ContractIT` testi üretir. Testler açık olan gerçek porta istek atar. Sorgulanan kayıtları ortak üst sınıf (`ConsumerContractBase`) hazırlar, workflow çalıştırılmaz. Üretilen kod depoya girmez.
- `contracts/transfer.yaml` API'nin tamamını anlatmaya devam eder; consumer sözleşmeleri onun yerine geçmez.

**Kırıcı değişiklik nasıl yapılır?** Önce uygulama o alanı kullanmayı bırakır ve sözleşmesinden çıkarır, sonra `transfer` alanı siler.

### 21.4 Teknoloji ve yapı

| Parça | Sürüm | Not |
|---|---|---|
| Spring Cloud Contract | 5.0.3 | Yeni bağımlılık, yalnızca testte; `transfer`'in çalışma zamanı bağımlılıkları değişmez |
| REST Assured | 7.0.1 | Contract'ın getirdiği 5.5.7, Boot'un yönettiği Groovy 5 ile gövdesiz isteklerde `NullPointerException` verir |

Spring Boot 4.1.2 ve Java 25 ile iki örnek sözleşmede denendi (2026-12-24): iki taraf da çalıştı. `failureCode` hem koddan hem `transfer.yaml`'dan silinince contract testi düştü.

Eklentide `incrementalContractTests=false` verilir. Varsayılan ayarla, `clean` yapılmayan derlemede üretilen testler sessizce kayboluyordu (üç koşunun ikisinde); bu ayarla üçünde de çalıştılar.

```text
contracts/consumers/mobile-client/    sözleşmeler
mobile-client/                        HTTP istemcisi ve testleri
transfer/                             ConsumerContractBase, eklenti ayarı
.github/                              mobile-client testleri lint işinde çalışır
```

```bash
./mvnw -pl mobile-client verify                          # tüketici tarafı
./mvnw -pl transfer verify -Dit.test='*ContractIT'       # sağlayıcı tarafı
```

**CI:** `contracts/` değişince `transfer`'in testleri zaten çalışır (20.2). `mobile-client`'ın testleri Docker istemediği için her PR'da lint işinde çalışır; yalnızca `mobile-client/` değişen PR servis testi ya da imaj başlatmaz.

### 21.5 Başarı kriterleri

- **AC-80** 21.2'deki her senaryonun sözleşmesi vardır; hem `mobile-client` hem `transfer` testinde doğrulanır.
- **AC-81** Uygulamanın kullandığı bir alan koddan ve `transfer.yaml`'dan birlikte silinirse `transfer`'in contract testi düşer.
- **AC-82** `transfer` cevaba yeni alan eklediğinde contract testleri yeşil kalır.
- **AC-83** Bir sözleşme değişince `transfer`'in contract testleri PR'da çalışır.
- **AC-84** Contract testleri `clean` yapılmadan art arda koşulduğunda da çalışır.

AC-81, AC-82 ve AC-84 kodu geçici olarak bozup elle denenir, sonucu PR'a yazılır.

### 21.6 Riskler

- **Tüketiciyi de biz yazıyoruz.** Gerçek uygulama gelene kadar sözleşmeler bizim tahminimizdir.
- **Sürüm uyumu.** REST Assured, Contract'ın sınandığı sürümden iki ana sürüm ileridedir. Contract yükseltilince bu ayarın hâlâ gerekli olup olmadığına bakılır.

### 21.7 Sınırlar

- **Her zaman:** Müşteriye açık bir uç değişince önce consumer sözleşmesine bak.
- **Önce sor:** Var olan bir consumer sözleşmesini değiştirmek ya da silmek; yeni tüketici eklemek.
- **Asla:** `transfer`'in testi geçsin diye sözleşmeyi değiştirme. Uygulamanın kullanmadığı alanı sözleşmeye yazma.

## 22. Değişiklik: Kubernetes ve GitOps

Durum: **onaylandı** (2026-12-24), henüz uygulanmadı.

Bu bölüm iş kurallarını değiştirmez; sistemin nerede ve nasıl çalıştığını ekler. Docker Compose yerel geliştirme için olduğu gibi kalır.

### 22.1 Amaç

> **`prod` şimdilik kurulmuyor (2026-12-24).** Bu bölümde `prod` için yazılanlar uygulanmadı; AC-96 ve AC-86'nın `prod` kısmı kapsam dışıdır. O zamana kadar kararlı bir etiket imaj yayınlar ama hiçbir ortama çıkmaz.

Bütün sistem yerel bir kind kümesinde, bu depodaki manifestlerden, iki ayrı ortam olarak çalışır: `testing` ve `prod`. Kümeye elle `kubectl apply` yapılmaz: Flux depoyu izler ve kümeyi `main`'deki hale getirir.

Kazanç: PostgreSQL ve Kafka'nın bir kopyası ölünce sistemin çalışmaya devam ettiği ve K1-K5'in bozulmadığı gösterilebilir. Compose'da ikisi de tek kopyadır.

### 22.2 Genel görünüm

```mermaid
flowchart LR
    G[("GitHub: main<br/>gitops/")] -->|izler| F["Flux<br/>(Flux Operator + FluxInstance)"]
    F --> O["operators (ortak)<br/>CloudNativePG, Strimzi, k6"]
    O --> D
    subgraph E["testing ve prod: her birinde ayrı ayrı"]
        D["data<br/>PostgreSQL ×3, Kafka ×3"] --> T["temporal"]
        T --> A["apps<br/>altı servis"]
        A --> C["cdc<br/>Kafka Connect + Debezium"]
    end
```

Her kutu bir Flux `Kustomization`'ıdır ve soldaki hazır olmadan başlamaz. `cdc` en sondadır, çünkü okuyacağı tabloyu ve publication'ı `transfer`'in migration'ı oluşturur.

| Parça | Kurulum | Kopya (ortam başına) |
|---|---|---|
| Flux | Flux Operator (Helm), sonra tek bir `FluxInstance` | kümede 1 |
| PostgreSQL | CloudNativePG `Cluster` | 1 primary, 2 replika |
| Kafka | Strimzi `Kafka` + `KafkaNodePool`, KRaft | 3; her biri hem broker hem controller |
| Temporal | Resmi Helm chart'ı ve arayüzü | her bileşenden 1 |
| Debezium | Strimzi `KafkaConnect` + `KafkaConnector` | 1 |
| `transfer`, `account` | Deployment | 3 |
| `fraud`, `fast-gateway`, `stock`, `notification` | Deployment | 1 |

**İki ortam, iki namespace:** `testing` ve `prod`. Her birinin kendi PostgreSQL'i, Kafka'sı, Temporal'ı, parolaları ve servisleri vardır; veri ve olay paylaşmazlar. Boyutları aynıdır, böylece `testing`'de denenen failover `prod` için de geçerlidir. Tek fark imaj sürümü ve onu seçen kuraldır (22.3.2).

Flux ve operatörler kendi namespace'lerindedir ve ortaktır; operatör sürümü iki ortamda ayrı ayrı denenemez. Bir ortamın hazır olmaması diğerini bekletmez.

### 22.3 Davranış

#### 22.3.1 GitOps

- `FluxInstance`, Flux'u kurar ve bu deponun `main` dalındaki `gitops/clusters/kind` klasörünü izler. Erişim 22.3.2'dedir.
- Elle yapılan değişiklik geri alınır. Depodan silinen kaynak kümeden de silinir; PostgreSQL ve Kafka bunun dışındadır (`prune: disabled`), çünkü silinmeleri veri kaybıdır.
- **Hazır olma:** CNPG `Cluster`'ı ilk anda durum bildirmez ve Flux onu hazır sayabilir. Operatör kaynakları için `healthCheckExprs` ile `Ready` koşulu beklenir.

#### 22.3.2 Sürüm çıkarma

| Git etiketi | Gittiği ortam | `ImagePolicy` |
|---|---|---|
| `v1.1.0-rc.1` (sürüm adayı) | yalnızca `testing` | yalnızca `vX.Y.Z-rc.N` biçimi, en büyüğü |
| `v1.1.0` (kararlı) | yalnızca `prod` | `>=1.0.0`; semver aralığı ön sürümleri almaz |

```mermaid
flowchart LR
    RC["v1.1.0-rc.1"] --> CI1["CI: bütün testler"] --> G1["GHCR"] --> P1["testing ImagePolicy"] --> K1["Flux main'e yazar"] --> T["testing"]
    ST["v1.1.0"] --> CI2["CI: bütün testler"] --> G2["GHCR"] --> P2["prod ImagePolicy"] --> K2["Flux main'e yazar"] --> P["prod"]
```

- Her namespace'te servis başına bir `ImagePolicy` ve ortam başına bir `ImageUpdateAutomation` bulunur. Otomasyon yalnızca kendi ortamının klasörünü değiştirir (`gitops/envs/testing/apps` ya da `gitops/envs/prod/apps`). Bunlar ayrı bir Flux adımındadır (`testing-images`): ilk sürüm yayınlanana kadar hazır olmazlar ve veritabanını bekletmemelidirler.
- Seçilen sürüm `main`'e commit olarak yazılır, küme oradan güncellenir. Hangi ortamda hangi sürümün ne zaman çalıştığı Git geçmişinden okunur.
- **Kararlı etiketi göndermek `prod`'a yayma onayıdır**; ondan sonra insan adımı yoktur. Kararlı etiket, `testing`'de denenmiş son `rc` ile aynı commit'e konur. İmaj yeniden derlenir, kod aynıdır.
- `testing` kararlı etiketi almaz, son `rc`'de kalır.
- **`latest`** yalnızca kararlı sürümde taşınır. Kuralı `.github/scripts/image_tags.py` uygular. Manifestlerde `latest` kullanılmaz.
- **Geri dönüş:** Yalnızca commit'i geri almak yetmez, otomasyon aynı sürümü yeniden yazar. Önce o ortamın `ImageUpdateAutomation`'ı durdurulur (`suspend: true`, Git'ten), sonra sürüm geri alınır. Kalıcı çözüm yeni bir yama sürümüdür.

**Depoya erişim.** `FluxInstance` depoya HTTPS ve bir GitHub token'ıyla bağlanır (`sync.pullSecret`); aynı token hem okur hem otomasyonun commit'ini yazar. Token `gh` CLI'dan alınıp doğrudan kümedeki Secret'a aktarılır (22.4). Ekrana, dosyaya, komut geçmişine ya da depoya yazılmaz. #91 ile `main` korunursa bu commit'lere istisna tanınır.

#### 22.3.3 PostgreSQL: tek küme, ayrı veritabanları

Compose'daki altı PostgreSQL yerine her ortamda tek küme vardır. **Servisler veritabanı paylaşmaz** (15. bölüm geçerlidir): her servisin kendi veritabanı ve kendi rolü olur, rol başka veritabanına bağlanamaz.

| Veritabanı | Sahibi |
|---|---|
| `transfer`, `account`, `fraud`, `fastgateway`, `stock`, `notification` | aynı adlı rol |
| `temporal`, `temporal_visibility` | `temporal` |

Debezium ayrı bir `debezium` rolüyle bağlanır: `REPLICATION` yetkisi ve yalnızca `outbox` üzerinde `SELECT`.

- **Kopyalama senkrondur** (`synchronous: any 1`, `dataDurability: required`): commit, en az bir replika yazmadan tamamlanmaz. CNPG'nin varsayılanı asenkrondur; o durumda primary ölünce onaylanmış son işlemler kaybolabilir. Kaybolan bir bloke ya da capture K1'i bozardı.
- **Geride kalan replika primary yapılmaz** (`failoverQuorum`): Son işlem yalnızca bir replikada olabilir. Primary ile o replika birlikte ölürse failover yapılmaz, yazma durur; aksi hâlde onaylanmış işlem kaybolurdu.
- **Bedeli:** İki replika birden kapalıysa yazma durur. Çağrılar zaman aşımına uğrar, sonuç `UNKNOWN` sayılır ve düzelince sürer (4.3). Para güvendedir, sistem durur.
- **Servisler yalnızca primary'ye bağlanır** (`-rw` adresi). Replikadan bakiye okunmaz; geriden gelebilir.
- **Failover sırasında** bağlantılar kopar ve bütün servisler aynı anda birkaç saniye hata verir. Temporal denemeleri sürdürür. Yarım açık kalan bağlantı thread'i tutmasın diye JDBC adresine `socketTimeout` verilir.
- **Bağlantı sayısı:** Servislerin havuzları 100 bağlantı tutar (on pod, onar bağlantı); Temporal ve sürüm geçişindeki fazladan pod'larla PostgreSQL'in varsayılan 100 sınırı aşılır. `max_connections=300` verilir, Temporal en çok 100 bağlantı açacak biçimde sınırlanır.
- **Kurulum süresi:** Yeni replika primary'nin checkpoint'ini bekler ve varsayılan ayar onu 4,5 dakikaya yayar. `checkpoint_completion_target=0` ile üç kopya yaklaşık 1 dakikada hazırdır. Bedeli checkpoint sırasında daha yoğun disk yazmasıdır.

#### 22.3.4 Parolalar

Depo herkese açıktır, içine parola konmaz. Her rol bir `DatabaseRole` kaynağıdır ve parolasını CloudNativePG kümede üretir (`password.mode: generate`), Secret'a yazar. Servisler, Temporal ve Debezium oradan okur. Otomatik yenileme açılmaz: servisler parolayı yalnızca açılışta okur.

**Vault** her ortamda ayrıca kurulur; servisler onu **henüz kullanmaz**, parolalar yukarıdaki Secret'lardan okunmayı sürdürür.

- Bank-Vaults operatörü kurar. HashiCorp'un operatörü Vault sunucusu kurmaz, yalnızca Vault'taki sırları Secret'lara kopyalar.
- Üç kopya, veri Raft ile kopyalanır. Sürüm, operatörün denediği 2.0 serisidir.
- Açma anahtarları ve root token kümede üretilir, `vault-unseal-keys` Secret'ında durur. O Secret'ı okuyabilen Vault'u açabilir; gerçek ortamda yerine bulut KMS'i kullanılır.
- Vault'un hesabı yalnızca o Secret'ı okuyabilir. Operatörün örneğindeki yetki, namespace'teki veritabanı parolalarını da okuturdu.

#### 22.3.5 Kafka ve Debezium

- Üç düğüm, `replication.factor=3`, `min.insync.replicas=2`: bir düğüm ölünce olaylar akmaya devam eder.
- `transfer.events`, `stock-order.events` ve DLT topic'leri `KafkaTopic` olarak yazılır (olay topic'leri 3 partition).
- **Kimlik:** Kafka yalnızca parolayla (SCRAM-SHA-512) bağlanılan bir dinleyici sunar. `notification` ve `debezium` birer `KafkaUser`'dır; parolalarını User Operator üretir ve `kafka-user-…` Secret'larına yazar. Dinleyicide TLS yoktur, trafiği mesh şifreler.
- **İzinler:** Yazılmamış her şey reddedilir. `notification` iki olay topic'ini okur, kendi DLT'lerine yazar; `debezium` olayları ve nabzı yazar, Connect'in kendi topic'lerini kullanır. Her biri yalnızca kendi grubunu kullanır. Strimzi'nin kendi parçaları sertifikayla bağlanır ve bu kurallara girmez.
- **Yetki hatasında durmaz:** Spring Kafka böyle bir hatada dinleyiciyi kalıcı durdurur; `notification` bunun yerine 10 sn'de bir yeniden dener. Parola değişirse pod yeniden başlatılır.
- Compose'daki Kafka kimlik sormaz.
- Debezium eklentisi, bizim yayınladığımız küçük bir imajdan Kubernetes image volume ile bağlanır. Strimzi'nin kümede imaj derlemesi için registry'ye yazma parolası gerekirdi.
- **Slot failover'ı:** Okuma konumu PostgreSQL'deki replication slot'tadır. Yeni primary'de bulunması için `synchronizeLogicalDecoding`, `sync_replication_slots`, `hot_standby_feedback` ve Debezium'da `slot.failover=true` gerekir. Yoksa failover'dan sonra olaylar kaybolabilir.
- **Arka arkaya iki failover** slot'u yine de silebilir: yeni katılan replikada slot, Debezium yeni primary'den okuyana kadar geçicidir ve o replika primary olursa kaybolur. Bu yüzden `snapshot.mode=when_needed` kullanılır: okuma konumu bulunamazsa `outbox` baştan okunur. Satırlar silinmediği için olay kaybolmaz; tekrarları `notification` eler (AC-55).
- **Boşta geçen süre slot'u geçersiz kılabilir.** Slot yalnızca `transfer` veritabanındaki değişikliklerle ilerler, WAL ise bütün küme için ortaktır. Havale gelmezken Temporal'ın yazdıkları `max_slot_wal_keep_size` sınırını (1 GB) aşınca PostgreSQL slot'u geçersiz kılar ve bildirimler durur; `when_needed` bu durumda kendiliğinden toparlamaz (2026-12-24'te yaşandı). Bu yüzden Debezium 10 sn'de bir `transfer`'e bir WAL kaydı yazar (`heartbeat.action.query`); tablo ve ek izin gerekmez.
- **Slot yine de geçersiz olursa** elle silinir (`pg_drop_replication_slot`) ve connector'ın görevi yeniden başlatılır; `outbox` baştan okunur.
- **Ölçümler:** Düğümler kendi ölçümlerini Strimzi'nin eklentisiyle verir. Tüketici gruplarının gecikmesini (lag) `extraMetrics` pod'u ekler. İkisini de Prometheus toplar, Grafana'da `banking` klasöründeki Kafka panosu gösterir. Debezium'unkiler henüz toplanmaz.
- **`outbox` izni** Connect'ten önce çalışan bir `Job` ile verilir. Migration'da olsaydı `debezium` rolü bulunmayan Compose ve testlerde düşerdi.
- **Bedeli:** Slot güvenliği için bir replika kapalıyken bildirimler bekler (CNPG'nin bilinçli tercihi). Havaleler etkilenmez.

#### 22.3.6 Temporal

- Compose'daki geliştirme sunucusunun yerini Helm chart'ı alır; durumu PostgreSQL'dedir. Şemayı chart'ın işi kurar, veritabanlarını CNPG açar.
- `numHistoryShards=64`. Kurulumdan sonra değiştirilemez; varsayılan 512 bu boyutta gereksiz yük getirir.
- Resmi chart kullanılır, topluluğun Temporal operatörü değil: onun son sürümü (0.22) Temporal'ı 1.28'e, Kubernetes'i 1.33'e kadar deniyor.

#### 22.3.7 Servisler

- **gRPC katılımcıları headless Service'tir** (`fraud` hariç, 22.3.8). Normal Service tek IP verir; `transfer` tek bağlantı açar ve bütün çağrılar tek `account` pod'una giderdi. Headless adres bütün pod'ları döner, `round_robin` dağıtır (19.3.4). `transfer` adresleri yalnızca bir bağlantı kopunca yeniden sorar; sonradan açılan pod fark edilsin diye `account` bağlantıları 30 sn'de bir yeniler (`max-age`).
- **Sağlık:** `readiness` ve `liveness` Actuator'ın kendi gruplarıdır, veritabanına bakmaz. Baksaydı kısa bir veritabanı kesintisi bütün pod'ları yeniden başlatırdı; servis o sırada `503` / `TEMPORARILY_UNAVAILABLE` dönmeyi zaten bilir.
- **Kapanma:** Pod'a süren activity'leri bitirmesi için en az 45 sn verilir; `transfer` 30 sn bekler.
- **Dağılım:** Bir servisin, PostgreSQL'in ve Kafka'nın kopyaları ayrı düğümlere yerleşir.
- **Erişim:** Dışarıya port açılmaz, kimlik doğrulama yoktur. `kubectl port-forward` kullanılır.

#### 22.3.8 Service mesh

Servislerin birbiriyle konuşması Kiali'de canlı bir harita olarak görülür ve aralarındaki trafik mTLS ile şifrelenir.

- **Istio ambient modundadır:** Pod'lara sidecar eklenmez. Her düğümdeki `ztunnel` trafiği taşır, şifreler ve ölçer. Sidecar her pod'a bellek ekler, biten işlerin (`Job`, k6) kapanmasını da zorlaştırırdı.
- **`testing`'in tamamı mesh'tedir:** Etiket namespace'tedir (`istio.io/dataplane-mode: ambient`). Servisler, PostgreSQL, Kafka, Temporal, Debezium ve Vault arasındaki trafik de şifrelenir ve haritada görünür. Operatörler ve `port-forward` mesh dışından bağlanır; Istio şifresiz bağlantıyı da kabul eder.
- **Kafka'nın ağ kuralları:** Strimzi yalnızca Kafka'nın portlarını açar, mesh trafiği ise 15008'den gelir. Ayrı bir `NetworkPolicy` bu portu `testing`'in içinden gelenlere açar. Sonucu: ortamdaki her pod Kafka'nın iç portlarına da ulaşabilir; o portlar yine Strimzi'nin sertifikasını ister.
- **Harita bağlantı düzeyindedir (L4):** Kimin kimle, ne kadar konuştuğu ve bağlantı hataları görünür. HTTP ve gRPC durum kodları yalnızca waypoint'ten geçen `fraud` çağrılarında görünür.
- **`fraud` çağrılarını waypoint taşır ve yeniden dener.** `UNAVAILABLE`, bağlantı hatası ya da 0,9 sn'de gelmeyen cevap başka bir pod'da en çok 2 kez daha denenir; üçü birden `transfer`'in 3 sn'lik süresine sığar. Kısa hatayı mesh yutar, Temporal'ın denemeleri (4.4) uzun kesintiye kalır. En kötü durumda bir havale `fraud`'a 4 x 3 = 12 istek gönderir; karar aynı kimlikle tekrarlandığı için zararsızdır.
- **`fraud` bu yüzden headless değildir:** Waypoint yalnızca Service adresine giden çağrıyı yakalar, headless adres ise pod IP'si döner. Çağrıları pod'lara waypoint dağıtır; iki kopyadır, çünkü o olmadan `fraud`'a ulaşılamaz.
- **Diğer servisler waypoint'e alınmaz.** Istio, kural yazılmayan her çağrıyı `UNAVAILABLE` ve `CANCELLED`'da kendiliğinden 2 kez daha dener. FAST ödemesi ve hisse emri için bu yasaktır (4.4); alınırlarsa kendi kurallarında retry kapatılmalıdır.
- **`account`'un yük dağıtımı değişmez:** `transfer`, pod'larına kendisi dağıtır (22.3.7).
- **Prometheus ve Grafana** `kube-prometheus-stack` ile gelir. Veri bir gün tutulur ve kalıcı değildir. Istio'nun yedi hazır panosu Grafana'da `istio` klasöründedir; HTTP panelleri yalnızca `fraud` için dolar.
- **Kiali giriş istemez**, bu yüzden yalnızca okur ve dışarıya açılmaz: `kubectl -n istio-system port-forward svc/kiali 20001`.
- **Bedeli:** `testing` artık Istio'ya bağlıdır. Mesh'teki pod'un ağı, düğümündeki `ztunnel` çalışmadan kurulamaz; bu yüzden Flux ortamı `mesh` adımından sonra kurar. Kiali, Prometheus ve Grafana ise beklenmez.

#### 22.3.9 Dağıtık izleme

Bir isteğin geçtiği servisler, başlattığı workflow ve bildirimi Grafana'da tek iz olarak açılır. Bildirime iz `outbox` üstünden ulaşır: iz bağlamı satırla birlikte saklanır, Debezium onu Kafka mesajının başlığına yazar (18.3.1).

- **İzler Tempo'ya OTLP ile gönderilir:** `tempo.monitoring:4317` (gRPC) ve `:4318` (HTTP). Tempo tek kopyadır, mesh'in dışındadır; `testing`'deki pod'lar ona şifresiz bağlanır.
- **İzler bir gün tutulur ve kalıcı değildir.** Tempo'nun pod'u yeniden açılınca silinirler.
- **Servisler izi Spring Boot'un OpenTelemetry desteğiyle üretir:** gelen HTTP isteği, gRPC çağrısının iki ucu, SQL sorgusu ve okunan Kafka mesajı ayrı span'dir. Bağlam `traceparent` başlığıyla taşınır.
- **Adres verilmezse iz gönderilmez** (`MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT`). Compose ve testler bu yüzden Tempo istemez. `testing`'de her istek izlenir; başka yerde varsayılan %10'dur (`MANAGEMENT_TRACING_SAMPLING_PROBABILITY`).
- **Tempo kapalıyken servisler çalışır:** İzler arka planda gönderilir, gönderilemeyenler atılır.
- **IBAN, tutar ve sorgu parametreleri izlere yazılmaz.** Hesap sorgusunun adresi kalıbıyla (`/accounts/{iban}`) görünür. PostgreSQL'in hata metnindeki satır ayrıntısı bunun için kapatılır; loglarda da görünmez.
- **Sağlık sorguları, arka plan görevleri ve worker'ın Temporal'ı yoklaması izlenmez.** Activity'nin SQL'i izlenir; activity'nin span'ini Micrometer değil OpenTelemetry açar.
- **Workflow izi isteğin izine bağlıdır.** Temporal SDK'nın OpenTracing interceptor'ları bağlamı Temporal başlığında taşır: istek, `StartWorkflow`, `RunWorkflow`, her activity denemesi (`RunActivity`) ve onun katılımcı çağrısı tek izdedir. Başarısız deneme hatalı görünür. Temporal kapalıyken alınıp sonradan başlatılan workflow'un izi isteğe bağlanmaz; onu arka plan görevi başlatır.
- **Replay span üretmez.** Önbellekten atılan workflow baştan oynatılınca (pod silinince olduğu gibi) `RunWorkflow` yeniden açılmaz; workflow'u başlatanın bağlamı kullanılır, sonraki adımlar aynı izde kalır. **Bedeli:** Pod aniden ölürse ilk `RunWorkflow` span'i gönderilmemiş olur, replay'inki de yazılmaz; iz tek kalır ama o satır görünmez. Bu sürümden önce başlatılmış, başlığında iz bağlamı olmayan workflow'ların adımları ayrı izdedir.
- **Temporal sunucusunun span'leri de Tempo'ya gider** (`OTEL_*` ortam değişkenleri). `transfer`, izlenen bir işin içinden yaptığı çağrılara (workflow'u başlatma gibi) iz bağlamını gRPC başlığında ekler. Yoklamalarda bağlam yoktur; çok sık oldukları için sunucu bunların %10'unu izler.
- **Service graph'ı Tempo üretir.** `service-graphs` ve `span-metrics` işlemcileri izleri ölçüme çevirip Prometheus'a yazar; Grafana'daki Tempo veri kaynağı haritayı oradan çizer. Kiali'nin haritası bağlantılardan, bu harita izlerden çıkar. PostgreSQL ve Kafka kendi izlerini göndermez; onlara yapılan çağrılardan çıkarılırlar. Kafka'nın iki yanındaki oklar da ona bakar (`transfer → kafka ← notification`): ok verinin yönünü değil, kimin kime bağlandığını gösterir. Debezium görünmez: haritada `transfer` doğrudan `kafka`'ya yazar.
- **Tempo beklenmez:** Hiçbir Flux adımı ona bağlı değildir.

#### 22.3.10 Loglar

Bütün pod'ların logları Grafana'dan aranır ve izlerle iki yönlü bağlıdır.

- **Alloy** her worker düğümünde çalışır, pod'ların log dosyalarını okuyup **Loki**'ye gönderir. Control-plane düğümü kapsam dışıdır. Alloy'un Secret okuma yetkisi yoktur.
- **Etiketler yalnızca** `namespace`, `pod`, `container` ve `service_name`'dir. Havale ve iz kimliği satırın içinde aranır (`{service_name="account"} |= "<kimlik>"`); etiket olsalar her değer ayrı bir akış açar, Loki'yi yavaşlatırdı.
- **Log ile iz:** Servisler her satıra `[izKimliği-spanKimliği]` yazar. Grafana satırdan Tempo'daki ize, izden de aynı servisin loglarına geçer.
- **Loglar bir gün tutulur ve kalıcı değildir.** Loki'nin pod'u yeniden açılınca silinirler. Silinen bir pod'un logları bu süre içinde okunabilir kalır.
- **Loki kapalıyken servisler etkilenmez:** Loglar düğümdeki dosyalara yazılmayı sürdürür. Alloy yaklaşık yarım saat yeniden dener, Loki açılınca kaldığı yerden gönderir.

#### 22.3.11 Sırlar

External Secrets Operator, Vault'taki sırları Kubernetes Secret'ına yazar. İlk kullanımı Alertmanager'ın Slack adresidir. Veritabanı parolalarını CloudNativePG üretmeyi sürdürür (22.3.4).

- **Yetki dardır:** Operatör yalnızca `monitoring` namespace'inin Secret'larını okuyup yazabilir. Varsayılan kurulumu kümedeki bütün Secret'ları okurdu. Başka bir namespace gerekirse yetki ayrıca verilir.
- **Kimlik:** Vault'a `vault-reader` hesabının kısa ömürlü Kubernetes token'ıyla bağlanır. Depoda ve kümede saklanan bir Vault token'ı yoktur.
- **Politika:** Vault'ta yalnızca `secret/monitoring/` altını okuyabilir, yazamaz.
- **TLS:** Vault'un sertifikası doğrulanır. Bank-Vaults `monitoring`'e yalnızca CA sertifikasını kopyalar, anahtarını kopyalamaz.
- **Güncelleme:** Vault'ta değişen değer Secret'a en geç bir dakikada gelir (`refreshInterval: 1m`). Vault erişilemezken mevcut Secret olduğu gibi kalır.

#### 22.3.12 Ölçümler ve panolar

Servislerin, PostgreSQL'in ve Kafka'nın ölçümleri Prometheus'ta toplanır. Panoları Grafana'da `banking` klasöründedir: Servisler, JVM, PostgreSQL, Kafka ve k6 yük testi.

- **Servisler** ölçümlerini `/actuator/prometheus`'ta verir; her pod ayrı okunur. Actuator'dan yalnızca `health` ve `prometheus` açıktır.
- **PostgreSQL** ölçümlerini CloudNativePG'nin kendisi verir. Failover, PostgreSQL panosundaki "Primary hangisi" panelinde görülür.
- **İş sonuçları:** `transfer`, sonuçlanan havale ve hisse emirlerini `bank_results_total` ile sayar (`kind`, `outcome`, `failure_code`). Yeniden denenen bir adım aynı sonucu iki kez sayabilir; kesin sayı veritabanındadır.
- **k6** ölçümlerini koşu sürerken Prometheus'a kendisi yazar; pano koşuları adıyla (`testid`) ayırır. Müşterinin gördüğü süreyi ve sonucu gösterir, servislerinki kendi panolarındadır.
- **IBAN ve kimlik etiket olmaz:** Adresler kalıbıyla görünür (`/accounts/{iban}`).
- **Panolar depodadır**, Grafana'da değiştirilemez. Ölçümler bir gün tutulur (22.3.8).

#### 22.3.13 Alarmlar

Prometheus kuralları değerlendirir, Alertmanager yanan alarmı Slack'e gönderir. Her mesaj neyin bozulduğunu ve nereye bakılacağını söyler.

| Alarm | Ne zaman |
|---|---|
| `ServiceDown` | Servisin çalışan pod'u 1 dakikadır yok |
| `ServiceDegraded` | 5 dakikadır eksik pod var |
| `ServiceErrorRate` | HTTP ve gRPC çağrılarının %5'inden fazlası ve 5 dakikada en az 5'i sistem hatası; iş gereği ret sayılmaz |
| `PodRestarting` | Pod 15 dakikada 3 kez yeniden başladı |
| `PostgresReplicaMissing` | Primary'ye bağlı replika 5 dakikadır 2'den az |
| `PostgresReplicaLagging` | Replika 5 dakikadır 30 saniyeden fazla geride |
| `DebeziumStopped` | Debezium slot'u 5 dakikadır okunmuyor |
| `DebeziumSlotGrowing` | Slot 5 dakikadır 128 MiB'tan fazla WAL bekletiyor (sınır 1 GiB) |
| `KafkaUnderReplicated` | 5 dakikadır eksik kopyalı partition var |
| `NotificationLagHigh` | 5 dakikadır 50'den fazla bildirim bekliyor |

- **Slack'e yalnızca bunlar gider** (`channel=slack` etiketi). Chart'ın hazır alarmları Prometheus'ta görünür ama gönderilmez; saat eşitleme ve disk alarmları kind'da hep yanar.
- **Gruplama:** Aynı alarmın aynı andaki örnekleri tek mesajdır. Alarm sürerse 4 saatte bir hatırlatılır, bitince "Düzeldi" mesajı gelir. `ServiceDown` yanarken aynı servisin `ServiceDegraded`'ı gönderilmez.
- **Slack adresi Vault'tadır** (`secret/monitoring/slack`, alan `webhook-url`) ve Alertmanager'a dosya olarak gelir (22.3.11). Vault'ta yoksa Alertmanager yine açılır ama gönderemez; Flux'ta `monitoring-secrets` hazır olmaz.
- **Ölçüm gelmezse alarm da yanmaz.** Prometheus'un kendisini izleyen bir şey yoktur.
- **Kurallar birim testlidir** (`.github/scripts/alert_rules.yaml`), CI'da `promtool` ile koşar.

Adresi repo sahibi yazar. Komut adresi gizli sorar; ekrana, komut geçmişine ve süreç listesine düşmez:

```bash
read -rs "URL?Slack webhook: " && { kubectl --context kind-banking-gitops -n testing get secret vault-unseal-keys \
    -o jsonpath='{.data.vault-root}' | base64 -d; echo; printf %s "$URL"; } |
  kubectl --context kind-banking-gitops -n testing exec -i vault-0 -c vault -- sh -c \
    'read -r VAULT_TOKEN; export VAULT_TOKEN VAULT_CACERT=/vault/tls/ca.crt; vault kv put secret/monitoring/slack webhook-url=-'; unset URL
```

#### 22.3.14 API gateway

Müşteri istekleri `transfer`'e doğrudan değil, Apache APISIX üzerinden gider. k6 de bu yolu kullanır.

- **POST ve GET ayrı sınırlanır:** Bir istemci IP'si 10 saniyede en çok 60 `POST` ve 1500 `GET` gönderebilir; fazlası `transfer`'e ulaşmadan `429` alır. `POST` para hareketi ve bir Temporal akışı başlatır, `GET` ise sonucu saniyede bir soran müşteriden gelir. İkisi ayrı sayıldığı için dolan `POST` sınırı sonucun sorulmasını engellemez.
- **`429` alan istek aynı `Idempotency-Key` ile yinelenir;** reddedilen istek hiç işlenmemiştir.
- **Sayaç kopya başınadır:** İki gateway kopyası vardır ve ortak sayaç için Redis gerekirdi. İstekleri iki kopyaya da dağılan bir istemci sınırın en çok iki katını geçirebilir.
- **Yalnızca yazılan uçlar açıktır:** `/transfers` ve `/stock-orders`. `/actuator` dahil geri kalan her adres `404` döner.
- **Rotalar depodadır** (`ApisixRoute`, `gitops/base/gateway/`). APISIX Ingress Controller onları Kubernetes'ten okuyup kopyalara gönderir; etcd kurulmaz. APISIX'in belgeleri bu kipi deneysel sayar.
- **Servisler gateway'i beklemez;** birbirleriyle konuşurken de kullanmazlar.
- **Dışarıya port açılmaz:** `kubectl -n apisix port-forward svc/apisix-gateway 9080:80`. Bu yolla gelen herkesin IP'si aynı görünür (`127.0.0.1`).

### 22.4 Teknoloji ve yapı

Sürümler 2026-12-24'te kontrol edildi. CloudNativePG 1.31 ve Flux 2.10, Kubernetes 1.37'yi desteklediğini yazıyor; Strimzi 1.4 "1.32 ve üstü" diyor.

| Parça | Sürüm |
|---|---|
| kind / Kubernetes | 0.33.0 / 1.37 |
| Flux Operator / Flux | 0.65.0 / 2.10.x |
| CloudNativePG | 1.31.0 (chart 0.30.0); PostgreSQL 19.0 (Compose ve testler 18'dedir) |
| Strimzi / Kafka | 1.4.0 / 4.4.0 |
| Temporal | chart 1.10.0, sunucu 1.33.0 |
| Istio / Kiali | 1.32.2 (ambient) / 2.36.1 |
| Prometheus, Grafana | `kube-prometheus-stack` 96.9.5 |
| Tempo | 3.1.2 (chart 3.2.2) |
| Loki / Alloy | 3.7.11 (chart 22.6.1) / 1.23.0 (chart 1.17.0) |
| Debezium | 3.8.0.Final |
| Vault | Bank-Vaults operatörü 1.25.0; Vault 2.0.4 |
| External Secrets Operator | 3.0.0 |
| Apache APISIX | 3.21.0 (chart 3.1.0; Ingress Controller 2.2.0) |
| Apicurio Registry | 3.4.0 (operatörüyle aynı sürüm) |
| k6 | operatör 1.8.0 (chart 4.8.0); k6 2.4.0 |

```text
gitops/
  kind/cluster.yaml          1 control-plane, 3 worker
  flux/flux-instance.yaml    elle uygulanan tek kaynak
  clusters/kind/             Flux'un izlediği klasör: Kustomization'lar ve sıraları
  operators/                 iki ortamın ortak operatörleri
  mesh/  monitoring/         Istio; Prometheus, Grafana, Tempo, Loki, Alloy ve Kiali
  gateway/                   APISIX ve Ingress Controller'ı
  base/                      data/  registry/  temporal/  vault/  apps/  gateway/  images/  cdc/
  envs/testing/  envs/prod/  namespace; apps/ imaj sürümleri; images/ ImagePolicy, ImageUpdateAutomation
  debezium-plugin/Dockerfile
  tests/                     dayanıklılık betiği ve k6 yükü
```

```bash
kind create cluster --name banking-gitops --config gitops/kind/cluster.yaml
helm install flux-operator oci://ghcr.io/controlplaneio-fluxcd/charts/flux-operator \
  --version 0.65.0 -n flux-system --create-namespace --kube-context kind-banking-gitops
kubectl --context kind-banking-gitops -n flux-system create secret generic github-token \
  --from-literal=username=git --from-file=password=<(gh auth token | tr -d '\n')
kubectl --context kind-banking-gitops apply -f gitops/flux/flux-instance.yaml
flux --context kind-banking-gitops get kustomizations --watch
kubectl --context kind-banking-gitops -n testing port-forward svc/transfer 8082
python3 gitops/tests/resilience.py                     # testing'de pod siler
python3 gitops/tests/fraud_retry.py                    # testing'e bozuk bir fraud pod'u ekler, sonra kaldırır
python3 gitops/tests/traces.py                         # Tempo'ya deneme izi gönderir
python3 gitops/tests/logs.py                           # testing'de iz kimliği yazan bir pod açar, sonra siler
python3 gitops/tests/vault_secrets.py                  # Vault'a deneme değeri yazar ve liderini siler, sonra temizler
python3 gitops/tests/rate_limit.py                     # gateway'e boş POST ve GET gönderir; havale oluşmaz
python3 gitops/tests/kafka_access.py                   # transfer.events'e bir bozuk mesaj yazar; DLT'de kalır
python3 gitops/tests/schema_registry.py                # bir registry pod'unu ve PostgreSQL primary'sini siler
python3 gitops/tests/metrics.py                        # Kafka, PostgreSQL ve servis ölçümleri Prometheus'a geliyor mu
git tag v1.1.0-rc.1 && git push origin v1.1.0-rc.1     # testing'e çıkar
```

Bütün komutlar kümeyi açıkça yazar; geçerli context başka bir küme olabilir.

**CI:** `gitops/` değişince servis testi ve imaj çalışmaz. Lint işi manifestleri derler ve şemalarına göre denetler (`.github/scripts/validate_manifests.py`); chart'ları da depodaki değerlerle açıp denetler. `images` işine Debezium eklentisi eklenir. kind kümesi CI'da açılmaz.

### 22.5 Başarı kriterleri

- **AC-85** Boş kümede yalnızca Flux Operator, token Secret'ı ve `FluxInstance` kurulur; başka elle adım olmadan 20 dakika içinde iki ortamın bütün `Kustomization`'ları hazır olur.
- **AC-86** `v*-rc.*` etiketinden sonra yeni sürüm elle adım olmadan yalnızca `testing`'e, kararlı etiketten sonra yalnızca `prod`'a çıkar; ikisi de `main`'de bir commit bırakır. Kümede elle değiştirilen kopya sayısı eski haline döner.
- **AC-87** Üç PostgreSQL örneği ayrı düğümlerdedir. Bir servisin rolü başka servisin veritabanına bağlanamaz.
- **AC-88** Kümede havale ve hisse emri `COMPLETED` olur, bildirimleri oluşur.
- **AC-89** Karışık 100 havale sürerken primary silinir: hepsi sonuçlanır, karşı bankadaki ödemeler ile capture'lar birebir eşleşir (AC-37'deki denetim), `HELD` bloke kalmaz.
- **AC-90** Failover'dan sonra sonuçlanan her havalenin bildirimi vardır ve tektir.
- **AC-91** Bir Kafka düğümü, bir `transfer` ve bir `account` pod'u silinirken gönderilen havaleler tamamlanır.
- **AC-92** Çağrılar üç `account` pod'una da dağılır.
- **AC-93** Depoda parola ya da token yoktur. Veritabanı parolaları kümede üretilir; GitHub token'ı kurulumda hiçbir çıktıda görünmez.
- **AC-94** Şemaya uymayan manifest `ci` kontrolünü kırmızı yapar.
- **AC-95** `docker compose up` ve var olan bütün testler değişmeden çalışır.
- **AC-96** `testing`'deki havale `prod`'un veritabanında, Kafka'sında ve Temporal'ında görünmez. `testing`'in rolleri `prod` veritabanına bağlanamaz.
- **AC-97** `rc` etiketi `latest`'i taşımaz.
- **AC-98** Bir test düşerse imaj gönderilmez, iki ortam da eski sürümde kalır.

**Test düzeyi:** AC-94 CI'dadır. Diğerleri yerel kümede elle doğrulanır; AC-88..AC-91 için tekrar çalıştırılabilir bir betik bulunur (`gitops/tests/resilience.py`):

- **Yük:** k6 operatörünün `TestRun` kaynağı 30 saniyede 100 havale ve 20 hisse emri gönderir (`load.js`). Müşteri gibi davranır: cevapsız kalan isteği aynı anahtarla yineler, sonucu sorar.
- **Arıza:** Yük sürerken betik primary'yi ya da birer Kafka, `transfer` ve `account` pod'unu siler.
- **Denetim:** Sonunda her işlem için ödeme, capture ve bildirim karşılaştırılır.
- `TestRun` Flux'un uyguladığı klasörlerde değildir; olsaydı test kendiliğinden başlardı.
- Pod sildiği için hedefi değiştirilemez: her zaman `kind-banking-gitops` ve `testing`.

### 22.6 Riskler

- **Denenmemiş birleşimler.** Slot failover'ı (CNPG + Debezium), image volume ile Debezium eklentisi ve chart'ın CNPG'de şema kurması belgelerde yazıyor ama birlikte denenmedi. Planda ilk görevler bunlardır.
- **Tek küme, ortak kesinti.** Failover bütün servisleri ve Temporal'ı aynı anda etkiler. Ayrı kümeler bunu önlerdi, bellek yetmezdi.
- **Bilinen hata daha sık görülür.** Sorgu ortasında kopan veritabanı bağlantısı `503` yerine `500`/`INTERNAL` dönüyor. Para için güvenlidir (`UNKNOWN` sayılır), ama müşteri failover anında `500` görür. Bu iş kapsamında düzeltilmesi önerilir.
- **Bellek.** İki ortam için tahmin 19-22 GB; Docker Desktop'a en az 32 GB verilmelidir. Yetmezse `testing` tek kopyaya indirilir, o zaman failover denemeleri orada yapılamaz.
- **Servisler aynı anda güncellenmez.** Altı imaj ayrı ayrı seçilir; kısa süre eski ve yeni servisler birlikte çalışır. gRPC sözleşmeleri ve olaylar geriye uyumlu kalmalıdır (19.3.1, 18.3.2); migration'lar da eski sürümü bozmamalıdır.
- **Token geniş yetkilidir.** `gh` CLI'ın token'ı yalnızca bu depoya değil, hesabın bütün depolarına yazabilir ve iş akışlarını değiştirebilir. Kümede Secret okuyabilen herkes onu alır; küme bu yüzden yerel kalır ve dışarıya açılmaz. Daha dar yol, yalnızca bu depoya `Contents: write` yetkili fine-grained token'dır; geçmek için Secret'ı değiştirmek yeter.
- **Token geçersizleşirse** (`gh auth logout`, yetkinin kaldırılması) Flux yeni değişiklik alamaz; çalışan sistem durmaz. Secret yeniden oluşturulur.
- **kind'da disk düğüme bağlıdır.** Düğüm tamamen silinirse üzerindeki PostgreSQL kopyası geri gelmez, yeniden oluşturulur.
- **GHCR paketleri.** Biri özel kalırsa o servis `ImagePullBackOff`'ta bekler ve sonraki adımlar başlamaz. Açma işlemi geri alınamaz.

### 22.7 Sınırlar

- **Her zaman:** Kararlı etiketten önce aynı commit'i `rc` olarak `testing`'de dene. Kümeyi depo üzerinden değiştir. Her komutta context'i yaz. Sürümleri sabitle.
- **Önce sor:** PostgreSQL ya da Kafka kaynağını silmek veya yeniden oluşturmak, senkron kopyalamayı gevşetmek, kararlı etiket göndermek, `prod`'da pod silmek, kind dışında bir kümeye kurmak.
- **Asla:** Depoya parola koyma. GitHub token'ını yazdırma ya da kind dışında bir kümeye koyma. `prod`'un kuralını `rc` alacak biçimde genişletme. Replikadan bakiye okuma. Bu kimlik doğrulamasız sistemi dışarıya açma.

Kapsam dışı: bulut kümesi, Ingress ve TLS, yedekleme ve geri yükleme, otomatik ölçekleme, Debezium ve operatör sürümlerinin otomatik güncellenmesi, Kafka UI, Compose'daki verinin taşınması.

Uygulanınca 16. bölümdeki "Kubernetes" kapsam dışı satırı, 9-11 ve 20.2-20.3 güncellenir.

### 22.8 Karara bağlanan sorular

1. **İmajlar GHCR'dan gelir ve parola istemez.** İlk `v*` etiketinden sonra depo sahibi paketleri bir kez herkese açar: GHCR yeni paketi, depo herkese açık olsa da özel oluşturur (20.8). Açılana kadar küme imajları çekemez.
2. **Kafka üç düğümdür.**
3. **Manifestler bu depoda, `gitops/` altındadır.**
4. **İki ortam vardır:** `rc` sürümler `testing`'e, kararlı sürümler `prod`'a kendiliğinden çıkar. Seçilen sürümü Flux `main`'e yazar (önceki karar: sürüm PR ile değişir).
5. **Flux depoya `gh` CLI'ın token'ıyla bağlanır** (22.3.2).
