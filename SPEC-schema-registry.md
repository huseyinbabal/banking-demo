# Değişiklik: Schema Registry ve Protobuf olaylar

Durum: **onaylandı** (2026-12-25)

## 1. Amaç

`transfer.events` ve `stock-order.events` bugün JSON'dur. Sözleşmeleri `contracts/*-events.schema.json` dosyalarında durur, ama çalışırken kimse mesajı onlara göre denetlemez: `transfer` bir alanı değiştirse bunu ancak `notification` mesajı DLT'ye atınca anlarız.

Bu değişiklikle olaylar **Protobuf** olur ve şemaları bir **Schema Registry**'de tutulur. Uyumsuz bir şema, tek mesaj bile yazılmadan reddedilir.

Kapsam yalnızca bu iki topic'tir. gRPC sözleşmeleri ve HTTP API'si değişmez.

## 2. Kararlar

| Konu | Karar | Neden |
|---|---|---|
| Registry | Apicurio Registry 3.4.0 | Apache 2.0, Kubernetes operatörü var, kütüphanesi Maven Central'da. Confluent'in sunucusu Community License'tadır, kütüphanesi ek bir Maven deposu ister. |
| Şemaların saklandığı yer | PostgreSQL | Kafka'da saklansaydı, Kafka kapalıyken açılan `transfer` şemasını bulamazdı. `transfer` PostgreSQL'e zaten bağlıdır. |
| Protobuf'a çeviren | `transfer`, `outbox`'a yazarken | Hazır kütüphane yeter; Debezium baytları olduğu gibi taşır. Seçeneği 3.2'dedir. |
| Şemayı kaydeden | `transfer`, açılışta | Ayrı bir kurulum adımı gerekmez. |
| Uyum kuralı | `BACKWARD` | Yeni şemayı bilen tüketici eski mesajları da okuyabilmelidir; Kafka'da 7 günlük eski mesaj durur. |

## 3. Davranış

### 3.1 Sözleşme

`contracts/transfer_events.proto` ve `contracts/stock_order_events.proto`, JSON Schema dosyalarının yerini alır.

```protobuf
message TransferFinished {
  string transfer_id = 1;
  string sender_iban = 2;
  string receiver_iban = 3;
  string amount = 4;                          // "100.00"; ondalık sayı tipi kuruşu bozar
  Outcome outcome = 5;
  FailureCode failure_code = 6;               // COMPLETED'da FAILURE_CODE_UNSPECIFIED
  google.protobuf.Timestamp occurred_at = 7;
}
```

- Alanların anlamı değişmez. Kafka mesajının anahtarı, `id`, `eventType` ve `traceparent` başlıkları da aynı kalır.
- **Protobuf zorunlu alanı bilmez:** eksik alan boş gelir. IBAN, tutar ve sonuç kurallarını bugünkü gibi `notification` denetler; tutmayan mesaj DLT'ye gider.
- Silinen alanın numarası `reserved` yapılır.

### 3.2 Yazma (`transfer`)

- `outbox.payload` kolonu `jsonb`'den `bytea`'ya döner. İçinde Kafka'ya gidecek baytların aynısı durur: şema kimliği ve Protobuf mesajı.
- **Bedeli:** `payload` artık `psql`'de okunamaz.
- `transfer` şemasını açılışta kaydeder ve kimliğini bellekte tutar. Registry sonradan kapansa da havaleler sürer.
- Kayıt, veritabanı migration'larından **önce** yapılır: açılamayan yeni sürüm tabloyu değiştirip çalışan eskisini bozmaz.
- Registry kapalıyken ya da şema uyumsuzken **yeni açılan** `transfer` pod'u hazır olmaz. Eski pod'lar çalışmaya devam eder, sürüm yayılmaz.

**Değerlendirilen seçenek:** Çeviriyi Debezium tarafında kendi yazacağımız bir eklenti yapabilirdi. `transfer` registry'yi hiç bilmezdi, ama bakımı bizde olan ek kod isterdi ve hatalı bir olay havale sırasında değil, sonradan connector'ı durdurarak anlaşılırdı.

### 3.3 Taşıma (Debezium)

`value.converter`, Debezium belgelerinin ikili `outbox` için önerdiği `BinaryDataConverter` olur. Bayt olmayan değerleri (nabız ve kolon değişmeden önceki JSON satırlar) `StringConverter` çevirir.

### 3.4 Okuma (`notification`)

- Mesajdaki kimlikle şemayı registry'den bir kez alır, sonra bellekten kullanır.
- **Eski JSON mesajları da okur.** Ayrım ilk bayttan yapılır: JSON `{` ile, yeni biçim `0x00` ile başlar. Kafka'daki eski mesajlar ve `outbox`'ın baştan okunması bunu gerektirir.
- **Registry kapalıysa mesaj DLT'ye gitmez;** veritabanı kapalıyken olduğu gibi düzelene kadar denenir.
- Şema kimliği bilinmeyen ya da çözülemeyen mesaj DLT'ye gider.

### 3.5 Kurulum

- **Kubernetes:** Apicurio operatörü `gitops/operators/`'a eklenir; chart'ı olmadığı için yayınlanan manifesti sürümüyle alınır. `testing`'de iki kopya ayrı düğümlerde çalışır; ortak PostgreSQL kümesinde kendi veritabanı ve rolü olur. Bağlantı havuzu pod başına 10'la sınırlanır. Web arayüzü kurulmaz.
- **Compose:** `registry` ve `registry-db` eklenir. Portlar yalnızca 127.0.0.1'e açılır.
- **Kimlik doğrulama yoktur.** `testing`'deki her pod şema yazabilir. Diğer HTTP uçları da böyledir.

## 4. Geçiş

Tek sürümde çıkarsa, `transfer` Protobuf yazmaya başladığında eski `notification` hâlâ çalışıyor olabilir ve mesajları DLT'ye atar. Bu yüzden **iki sürüm etiketi** gerekir:

1. Registry kurulur, `notification` iki biçimi de okur, Debezium'un ayarı değişir. `transfer` JSON yazmayı sürdürür.
2. `transfer` Protobuf yazar, kolon `bytea` olur. Eski satırların içeriği korunur.

İkinci adımda, yenilenmemiş `transfer` pod'larının `outbox` yazımı kısa süre hata alır; Temporal bunları yeniden dener.

**Geri dönüş:** Birinci adım serbestçe geri alınır. İkincisinden sonra `transfer`'in eski sürümüne dönmek yeni bir migration ister.

## 5. Başarı kriterleri

- **AC-S1** Havale ve hisse emri olayları Kafka'da Protobuf'tur, şemaları registry'dedir; bildirimleri oluşur.
- **AC-S2** Uyumsuz şemalı `transfer` hazır olmaz ve mesaj yazmaz; eski sürüm hizmet vermeyi sürdürür.
- **AC-S3** Alan eklenmiş bir şema kabul edilir; eski `notification` bu mesajı okur.
- **AC-S4** `notification` eski JSON mesajları da okur.
- **AC-S5** Registry kapalıyken çalışan `transfer` havaleleri sonuçlandırır. Registry açılınca bütün bildirimler oluşur, DLT'ye mesaj düşmez.
- **AC-S6** Bozuk mesaj ve bilinmeyen şema kimliği DLT'ye gider, sıradaki mesaj işlenir.
- **AC-S7** İki geçiş adımı da yük altında yapılır; `outbox` ile bildirim sayıları eşit kalır.
- **AC-S8** Havalenin izi bugünkü gibi tektir ve `notification`'a kadar uzanır.
- **AC-S9** `docker compose up`, uçtan uca testler, `resilience.py` ve `kafka_access.py` yeşildir.

## 6. Riskler

- **Birlikte çalışma kanıtlandı** (#183, `ProtobufEventChainIT`): Apicurio kütüphanesi Java 25'te çalışır; `BinaryDataConverter`, `EventRouter` ve ek başlıklarla baytları bozmaz. Connector çalışırken `payload` kolonunun `bytea`'ya dönmesi de sınanır.
- **Bağımlılık ağırdır:** Apicurio'nun kütüphanesi Vert.x ve Kotlin'i de getirir.
- **`transfer` Kafka'yı tanımaz** kuralı (`SPEC.md` 18.3.1) korunur: Apicurio'nun Kafka'ya bağlı olmayan paketi kullanılır.
- **Bellek:** Kümeye iki registry pod'u ve bir operatör eklenir.
- **Kafka UI** Protobuf mesajları okunur göstermeyebilir; denenmedi. Apicurio varsayılan olarak mesaja kendi tür bilgisini ekler; Confluent biçimini bekleyen araçlar için ayarla değiştirilebilir (`send-indexes`, `send-type-ref`). Biçim ilk mesajdan önce, #185'te seçilir.

## 7. Kapsam dışı

Registry'de kimlik doğrulama, uyumun PR'da denetlenmesi, eski JSON okuma kodunun kaldırılması (7 gün sonra değil, `outbox` temizliği yapılınca), CloudEvents, gRPC şemalarının registry'ye taşınması.
