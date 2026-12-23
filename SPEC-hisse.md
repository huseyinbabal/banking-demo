# Spec Değişikliği: Hisse alımı ve aynı bakiyeyi paylaşan işlemler

Durum: **onaylandı** (2026-12-22), henüz uygulanmadı
Ana spec: `SPEC.md` ve `SPEC-temporal.md`. Burada yazmayan her şey orada olduğu gibi geçerlidir.

## 1. Amaç

Müşteri aynı hesaptan hem FAST havalesi yapar hem hisse alır. İki işlem aynı anda, `transfer`'in (orchestrator) üç örneğinden herhangi birine gelebilir; `account` da üç örnekle çalışır. Kaç istek gelirse gelsin, bakiyeyi önce biri, sonra diğeri kullanır; aynı para iki kez harcanmaz.

- **K5.** Bir hesapta kabul edilen blokelerin ve düşülen paranın toplamı hiçbir anda bakiyeyi aşmaz; işlemin türü ve isteğin hangi orchestrator örneğinden geldiği fark etmez.

K1-K4 hisse alımı için de geçerlidir ("karşı banka" yerine "hisse servisi", "ödeme" yerine "emir").

## 2. Bugünkü durum

`account` bakiyeyi zaten satır kilidiyle koruyor. Bloke tek bir koşullu `UPDATE`'tir:

```sql
UPDATE account
SET held = held + :amount
WHERE iban = :iban AND balance - held >= :amount
```

Aynı hesaba gelen ikinci `UPDATE`, ilkinin transaction'ı bitene kadar PostgreSQL'de bekler. Sonra koşul **güncel** bakiyeyle yeniden değerlendirilir. AC-32 bunu tek tür işlem için kanıtlıyor. Hisse servisi, ikinci işlem türü ve üç örnekle çalışan bir test yok.

## 3. Kilit kararı

**Seçim: veritabanı satır kilidi, `account` içinde. Redis kilidi ve ayrı bir kilit tablosu eklenmez.**

| | Satır kilidi (seçilen) | Redis kilidi | Ayrı kilit tablosu |
|---|---|---|---|
| Kilit ile bakiye | Aynı veritabanı, aynı transaction | İki ayrı sistem | Aynı veritabanı olabilir |
| Kilidi tutan çökerse | Bağlantı kopar, kilit hemen kalkar | TTL dolana kadar bekler | Temizleyen bir iş gerekir |
| Kilidi tutan yavaşlarsa | Kilit sürer | TTL dolar, iki sahip oluşabilir; ayrıca fencing token gerekir | Süre sınırı varsa aynı sorun |
| Orchestrator örnek sayısı | Fark etmez | Fark etmez | Fark etmez |
| Ek altyapı | Yok | Redis | Tablo ve temizlik işi |

Redis kullansak bile bakiyeyi koruyan son kontrol yine bu `UPDATE` olurdu.

### İki ayrı süre

- **Satır kilidi** yalnızca bloke, capture ya da release transaction'ı boyunca tutulur (milisaniyeler). Uzak çağrı sırasında tutulmaz.
- **Bloke (`held`)** işlem sonuçlanana kadar durur ve parayı diğer işlemden korur. Veritabanında kayıtlıdır, çökmeden etkilenmez.

Hesap saga boyunca kilitlenmez: karşı banka cevap vermezse K3 gereği işlem saatlerce sürebilir ve müşteri bu sürede hiçbir işlem yapamazdı.

### Eş zamanlı istekler

İstekler aynı anda, farklı orchestrator ve `account` örneklerinden gelebilir. Kilit uygulamanın belleğinde değil, bütün `account` örneklerinin paylaştığı PostgreSQL'dedir:

- **Aynı hesap, farklı işlem:** Hesap satırında sıraya girerler; her biri bir öncekinin bıraktığı bakiyeyi görür.
- **Aynı işlem iki kez** (tekrar deneme başka örneğe düşebilir): `hold.transfer_id` birincil anahtardır; tek bloke oluşur.
- **Farklı hesaplar:** Birbirini beklemez.

Uyulacak kurallar:

- Bakiye önce okunup sonra yazılmaz; kontrol ve değişiklik tek `UPDATE`'te kalır.
- Java kilidi (`synchronized`) ya da bellekte bakiye tutulmaz; örnekler birbirininkini görmez.
- Kilit sırası hep önce bloke, sonra hesaptır (deadlock olmaması için).
- Bütün `account` örnekleri aynı veritabanının yazılabilir (primary) sunucusuna bağlanır.

### Örnek: bakiye 1000 TL

| Sıra | İşlem | Sonuç | Kullanılabilir |
|---|---|---|---|
| 1 | FAST 700 TL bloke ister | Kabul | 300 |
| 2 | Hisse 500 TL bloke ister, 1'in transaction'ını bekler | `INSUFFICIENT_FUNDS` | 300 |
| 3 | Hisse 200 TL bloke ister | Kabul, FAST'in bitmesini beklemez | 100 |

**Sıra:** Kilidi önce alan önce kullanır. Bu, isteğin müşteriden çıkış sırası olmayabilir; istekler farklı örneklerden farklı hızda ulaşır.

## 4. Yeni davranış

### 4.1 `stock` servisi (8582)

Diğer katılımcılar gibi kendi PostgreSQL'i vardır, kimseyi çağırmaz. FAST gateway gibi bir simülatördür. Emir ve sorgu gRPC'dir (port 9582), simülatör ayarı REST'tir; hata ve sonuç kuralları `SPEC.md` 19.3'teki gibidir.

| Uç | Davranış |
|---|---|
| gRPC `OrderService/PlaceOrder` | Emri gerçekleştirir ya da reddeder; kararı saklar. Aynı kimlik aynı kararı döner, farklı içerik `IDEMPOTENCY_CONFLICT`. |
| gRPC `OrderService/GetOrder` | Kararı ya da "kayıtlı değil" döner. |
| `PUT /simulator/behaviors/{symbol}` | FAST simülatörüyle aynı beş mod. |

### 4.2 Orchestrator

- `POST /stock-orders`: `senderIban`, `symbol`, `quantity` (tam sayı), `price`. `Idempotency-Key` zorunludur. `202` döner.
- `GET /stock-orders/{orderId}`: durum; alanlar havaledekiyle aynı anlamdadır.
- Tutar = `quantity` × `price`. Emir tam bu fiyattan gerçekleşir.
- `failureCode`: `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND`, `ACCOUNT_UNAVAILABLE`, `STOCK_REJECTED`, `STOCK_UNAVAILABLE`, `INTERNAL_ERROR`.
- Emrin kaydı ile workflow'un başlatılması havaledeki güvenceyi kullanır (T 3.2): Temporal kapalıysa emir kaybolmaz.

Yeni `StockOrderWorkflow`:

| # | Adım | Tür | Telafisi |
|---|---|---|---|
| 1 | Bloke | Telafi edilebilir | Release |
| 2 | Hisse emri | **Pivot** | Yok |
| 3 | Capture | Tekrar denenebilir | Yok |
| 4 | Bildirim | Tekrar denenebilir | Yok |

Tekrar denemeleri, belirsizlikte "önce sor", 10. denemede uyarı ve inceleme kuralları FAST akışıyla aynıdır. Fraud kontrolü yoktur; kuralları alıcı IBAN'a bağlıdır.

### 4.3 `account`

Üretim kodu ve sözleşme değişmez. `HoldService` hisse emrinde `transfer_id` alanına `orderId` yazılarak çağrılır; ikisi de UUID'dir ve çakışmaz.

### 4.4 `notification`

Bugünkü sözleşme `receiverIban` ister; hisse emrinde alıcı yoktur. Hisse sonucu için ayrı bir olay tanımlanır ve `stock-order.events` topic'inden okunur; HTTP ucu açılmaz. `transfer` olayı, emrin sonucuyla aynı transaction'da `outbox`'a yazar. Tekrar ve hata kuralları `SPEC.md` 18.3.4'teki gibidir.

### 4.5 Üçer örnek

`transfer` Compose'da üç örnekle çalışır, portları 8082-8084'tür. Örnekler aynı veritabanını ve aynı Temporal'ı kullanır; aralarında kilit yoktur.

`account` da üç örnekle çalışır ve tek `account-db`'yi paylaşır. Orchestrator'ın çağrıları üç örneğe `round_robin` ile dağılır (`SPEC.md` 19.3.4); tek örneğe yapışan bağlantılar doğruluğu bozmaz ama testi anlamsızlaştırır.

## 5. Başarı kriterleri

- **AC-44** Bakiye 1000 TL iken aynı anda, farklı orchestrator örneklerine gelen 700 TL FAST ve 500 TL hisse alımından tam biri `COMPLETED`, diğeri `REJECTED / INSUFFICIENT_FUNDS` olur. İkisi aynı anda serbest bırakılır ve test 20 kez tekrarlanır; hangisinin kazandığı önemli değildir.
- **AC-45** Bakiye 1000 TL iken üç orchestrator ve üç `account` örneğiyle, aynı anda gönderilen, her biri 100 TL'lik 100 FAST ve 100 hisse isteğinin tam 10'u `COMPLETED`, 190'ı `INSUFFICIENT_FUNDS` ile `REJECTED` olur. Bakiye ve bloke 0 olur; `FAILED` işlem yoktur.
- **AC-46** AC-45 sürerken hiçbir anda `held > balance` ya da `balance < 0` görülmez.
- **AC-47** Sonucu belirsiz bir FAST havalesi blokesini korurken, kalan bakiye yetiyorsa hisse alımı beklemeden tamamlanır.
- **AC-48** Orchestrator ya da `account` örneklerinden biri AC-45 sırasında öldürülürse bütün işlemler yine sonuçlanır ve toplamlar tutar.
- **AC-49** Hisse emrinin cevabı kaybolursa orchestrator önce sorar; hisse servisinde tek emir oluşur, para bir kez düşer.
- **AC-50** Hisse emri reddedilirse bloke kalkar ve para hemen FAST için kullanılabilir.
- **AC-51** Aynı bloke isteği aynı anda üç `account` örneğine giderse tek bloke oluşur ve üçü de aynı cevabı alır.

## 6. Riskler

- **Kalabalık hesap:** Aynı satırı bekleyen istekler `account`'un bağlantı havuzunu doldurabilir. O zaman `503` döner ve bugünkü 4 bloke denemesi yetmezse işlem `FAILED` olur. AC-45 bunu ölçer; düşerse havuz ya da deneme sayısı ayrıca kararlaştırılır.

- **Bağlantı sayısı:** Her `account` örneğinin kendi havuzu vardır (varsayılan 10); üç örnek 30 bağlantı açar. PostgreSQL'in varsayılan sınırı 100'dür.
- **Tek veritabanı:** Örnek sayısını artırmak `account-db` çökerse korumaz ve aynı hesaba gelen istekleri hızlandırmaz; onlar yine sıraya girer.

## 7. Sınırlar

Kapsam dışı: hisse satışı, portföy, canlı fiyat, kısmi gerçekleşme, komisyon, yetersiz bakiyede sıraya alıp bekletme.

Outbox/Debezium ile asenkron bildirim `SPEC.md` 18. bölümdedir ve önce yapılır. Circuit breaker, bulkhead ve rate limit bu değişiklikte yoktur; ayrı spec'lerde ele alınır.

## 8. Karara bağlanan sorular

1. **Para başka bir işlemin blokesindeyse** ikinci işlem beklemez, hemen `INSUFFICIENT_FUNDS` ile reddedilir.
2. **Hisse akışı `transfer` servisinin içindedir**; servisin adı değişmez.

