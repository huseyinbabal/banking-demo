package com.bank.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.bank.stockorder.events.v1.StockOrderFinished;
import com.bank.transfer.events.v1.FailureCode;
import com.bank.transfer.events.v1.Outcome;
import com.bank.transfer.events.v1.TransferFinished;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UnknownFieldSet;
import com.sun.net.httpserver.HttpServer;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaSerializer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Protobuf olaylar ve Schema Registry kesintisi (SPEC-schema-registry 3.4). */
@Testcontainers
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@DirtiesContext
@ExtendWith(OutputCaptureExtension.class)
class ProtobufEventsIT {

  private static final String DLT = "transfer.events.notification.dlt";

  @Container @ServiceConnection
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine");

  @Container @ServiceConnection
  static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

  @Container
  static final GenericContainer<?> REGISTRY =
      new GenericContainer<>("quay.io/apicurio/apicurio-registry:3.4.0")
          .withExposedPorts(8080)
          .waitingFor(Wait.forHttp("/apis/registry/v3/system/info"));

  private static HttpServer proxy;
  private static volatile boolean registryIsDown;

  /** Servisin registry'ye gönderdiği istekler. */
  private static final AtomicInteger LOOKUPS = new AtomicInteger();

  @Autowired JdbcClient jdbc;
  @Autowired ProducerFactory<String, byte[]> producers;
  @Autowired ConsumerFactory<String, byte[]> consumers;

  private final UUID id = UUID.randomUUID();

  /** Konteyneri durdurmadan registry'yi kapatabilmek için servis ona bu aracıdan ulaşır. */
  @DynamicPropertySource
  static void registry(DynamicPropertyRegistry properties) throws IOException {
    proxy = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    var http = HttpClient.newHttpClient();
    proxy.createContext(
        "/",
        exchange -> {
          try (exchange) {
            LOOKUPS.incrementAndGet();
            if (registryIsDown) {
              exchange.sendResponseHeaders(503, -1);
              return;
            }
            var target = URI.create(registryAddress() + exchange.getRequestURI());
            var response =
                http.send(HttpRequest.newBuilder(target).build(), BodyHandlers.ofByteArray());
            response
                .headers()
                .firstValue("Content-Type")
                .ifPresent(type -> exchange.getResponseHeaders().add("Content-Type", type));
            exchange.sendResponseHeaders(response.statusCode(), response.body().length);
            exchange.getResponseBody().write(response.body());
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    proxy.start();
    properties.add(
        "schema-registry.url",
        () -> "http://localhost:%d/apis/registry/v3".formatted(proxy.getAddress().getPort()));
  }

  @AfterEach
  void openTheRegistry() {
    registryIsDown = false;
  }

  @AfterAll
  static void stopTheProxy() {
    proxy.stop(0);
  }

  @Test
  void transferEventBecomesANotification(CapturedOutput output) {
    publish(transfer(id).build());

    awaitNotification(id);

    assertThat(
            jdbc.sql(
                    """
                    SELECT concat_ws(' ', sender_iban, receiver_iban, amount, outcome, failure_code)
                    FROM notification WHERE transfer_id = ?
                    """)
                .param(id)
                .query(String.class)
                .single())
        .isEqualTo(
            TransferEvents.SENDER
                + " "
                + TransferEvents.RECEIVER
                + " 1250.00 REJECTED INSUFFICIENT_FUNDS");
    assertThat(output.getAll()).doesNotContain(TransferEvents.SENDER, TransferEvents.RECEIVER);
  }

  @Test
  void stockOrderEventBecomesANotification() {
    var order =
        StockOrderFinished.newBuilder()
            .setOrderId(id.toString())
            .setSenderIban(TransferEvents.SENDER)
            .setSymbol("THYAO")
            .setQuantity(2)
            .setPrice("100.00")
            .setAmount("200.00")
            .setOutcome(com.bank.stockorder.events.v1.Outcome.COMPLETED)
            .setOccurredAt(Timestamp.newBuilder().setSeconds(1_798_000_000))
            .build();
    send("stock-order.events", "StockOrderFinished", serialize("stock-order.events", order));

    await()
        .atMost(Duration.ofSeconds(20))
        .untilAsserted(() ->
            assertThat(
                    jdbc.sql(
                            """
                            SELECT concat_ws(' ', symbol, quantity, price, amount, outcome, failure_code)
                            FROM stock_order_notification WHERE order_id = ?
                            """)
                        .param(id)
                        .query(String.class)
                        .list())
                .containsExactly("THYAO 2 100.00 200.00 COMPLETED"));
  }

  /** Alan eklenmiş yeni şemayla yazılmış mesaj; servis alanı tanımaz (AC-S3). */
  @Test
  void unknownFieldIsIgnored() {
    var newField =
        UnknownFieldSet.newBuilder()
            .addField(
                99,
                UnknownFieldSet.Field.newBuilder()
                    .addLengthDelimited(ByteString.copyFromUtf8("yeni"))
                    .build())
            .build();
    publish(transfer(id).setUnknownFields(newField).build());

    awaitNotification(id);
  }

  @Test
  void acS5_eventWaitsForTheRegistryInsteadOfBeingLost(CapturedOutput output) {
    var event = withASchemaTheServiceHasNotSeen(transfer(id).build());
    registryIsDown = true;

    send(TransferEvents.TOPIC, "TransferFinished", event);
    await().atMost(Duration.ofSeconds(60)).until(() -> retries(output) >= 2);
    assertThat(isSaved(id)).isFalse();
    registryIsDown = false;

    awaitNotification(id);
    assertThat(deadLetters()).isEmpty();
  }

  @Test
  void schemaIsAskedOnlyOnce() {
    publish(transfer(id).build());
    awaitNotification(id);
    var event = serialize(TransferEvents.TOPIC, transfer(id).build());
    var before = LOOKUPS.get();
    registryIsDown = true;

    var next = UUID.randomUUID();
    var nextEvent = replaceId(event, id, next);
    kafka().send(record(TransferEvents.TOPIC, next, "TransferFinished", nextEvent)).join();

    awaitNotification(next);
    assertThat(LOOKUPS.get()).isEqualTo(before);
  }

  @Test
  void acS6_unknownSchemaGoesToTheDlt() {
    var event = serialize(TransferEvents.TOPIC, transfer(id).build());
    event[1] = 0x7f;

    send(TransferEvents.TOPIC, "TransferFinished", event);
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).containsExactly(event);
    assertThat(isSaved(id)).isFalse();
  }

  @Test
  void acS6_truncatedMessageGoesToTheDlt() {
    var whole = serialize(TransferEvents.TOPIC, transfer(id).build());

    for (var length : List.of(1, 3, 5, whole.length - 3)) {
      send(TransferEvents.TOPIC, "TransferFinished", Arrays.copyOf(whole, length));
    }
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).hasSize(4);
    assertThat(isSaved(id)).isFalse();
  }

  static Stream<Arguments> brokenRules() {
    return Stream.of(
        rule("kimlik yok", TransferFinished.Builder::clearTransferId),
        rule("kimlik kısaltılmış", e -> e.setTransferId("1-1-1-1-1")),
        rule("IBAN yok", TransferFinished.Builder::clearSenderIban),
        rule("IBAN yanlış", e -> e.setReceiverIban("TR550006400000000000002001")),
        rule("tutar yok", TransferFinished.Builder::clearAmount),
        rule("tutar kuruşsuz", e -> e.setAmount("100")),
        rule("tutar sıfır", e -> e.setAmount("0.00")),
        rule("sonuç yok", TransferFinished.Builder::clearOutcome),
        rule("sonuç tanınmıyor", e -> e.setOutcomeValue(42)),
        rule("neden yok", TransferFinished.Builder::clearFailureCode),
        rule("neden tanınmıyor", e -> e.setFailureCodeValue(42)),
        rule("başarılıda neden var", e -> e.setOutcome(Outcome.COMPLETED)),
        rule("zaman yok", TransferFinished.Builder::clearOccurredAt),
        rule(
            "zaman sınırın dışında",
            e -> e.setOccurredAt(Timestamp.newBuilder().setSeconds(Long.MAX_VALUE))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("brokenRules")
  void messageOutsideTheContractGoesToTheDlt(
      String name, UnaryOperator<TransferFinished.Builder> change) {
    var event = serialize(TransferEvents.TOPIC, change.apply(transfer(id)).build());

    send(TransferEvents.TOPIC, "TransferFinished", event);
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).containsExactly(event);
    assertThat(isSaved(id)).isFalse();
  }

  private static Arguments rule(String name, UnaryOperator<TransferFinished.Builder> change) {
    return Arguments.of(name, change);
  }

  private static TransferFinished.Builder transfer(UUID id) {
    return TransferFinished.newBuilder()
        .setTransferId(id.toString())
        .setSenderIban(TransferEvents.SENDER)
        .setReceiverIban(TransferEvents.RECEIVER)
        .setAmount("1250.00")
        .setOutcome(Outcome.REJECTED)
        .setFailureCode(FailureCode.INSUFFICIENT_FUNDS)
        .setOccurredAt(Timestamp.newBuilder().setSeconds(1_798_000_000).setNanos(123_456_000));
  }

  /** transfer gibi, registry'ye doğrudan bağlanır. */
  private static byte[] serialize(String topic, Message event) {
    try (var serializer = new ProtobufKafkaSerializer<Message>()) {
      serializer.configure(
          Map.of(
              "apicurio.registry.url",
              registryAddress() + "/apis/registry/v3",
              "apicurio.registry.auto-register",
              true),
          false);
      return serializer.serialize(topic, event);
    }
  }

  /** Aynı içerik, yeni kaydedilmiş bir şemanın kimliğiyle. */
  private static byte[] withASchemaTheServiceHasNotSeen(TransferFinished event) {
    var other = serialize("other-" + UUID.randomUUID(), StockOrderFinished.getDefaultInstance());
    var bytes = serialize(TransferEvents.TOPIC, event);
    System.arraycopy(other, 1, bytes, 1, 4);
    return bytes;
  }

  /** Kimlikler aynı uzunlukta olduğu için mesajın geri kalanı değişmez. */
  private static byte[] replaceId(byte[] event, UUID old, UUID replacement) {
    var text = new String(event, StandardCharsets.ISO_8859_1);
    return text.replace(old.toString(), replacement.toString())
        .getBytes(StandardCharsets.ISO_8859_1);
  }

  private void publish(TransferFinished event) {
    send(TransferEvents.TOPIC, "TransferFinished", serialize(TransferEvents.TOPIC, event));
  }

  private void send(String topic, String type, byte[] event) {
    kafka().send(record(topic, id, type, event)).join();
  }

  private KafkaTemplate<String, byte[]> kafka() {
    return new KafkaTemplate<>(
        producers, Map.of("value.serializer", ByteArraySerializer.class.getName()));
  }

  private static ProducerRecord<String, byte[]> record(
      String topic, UUID key, String type, byte[] event) {
    var message = new ProducerRecord<>(topic, 0, key.toString(), event);
    message.headers().add("eventType", type.getBytes(StandardCharsets.UTF_8));
    return message;
  }

  /** Mesajlar sırayla okunur: sonradan yazılan işlendiyse öncekiler de işlenmiştir. */
  private void awaitEverythingBeforeThisIsRead() {
    var last = UUID.randomUUID();
    var event = serialize(TransferEvents.TOPIC, transfer(last).build());
    kafka().send(record(TransferEvents.TOPIC, last, "TransferFinished", event)).join();
    awaitNotification(last);
  }

  private void awaitNotification(UUID transferId) {
    await().atMost(Duration.ofSeconds(60)).until(() -> isSaved(transferId));
  }

  private boolean isSaved(UUID transferId) {
    return jdbc.sql("SELECT count(*) FROM notification WHERE transfer_id = ?")
            .param(transferId)
            .query(Integer.class)
            .single()
        == 1;
  }

  private long retries(CapturedOutput output) {
    return output
        .getAll()
        .lines()
        .filter(line -> line.contains("yeniden denenecek") && line.contains(id.toString()))
        .count();
  }

  private List<byte[]> deadLetters() {
    var letters = new ArrayList<byte[]>();
    try (var consumer = consumers.createConsumer("dlt-reader", null)) {
      if (!consumer.listTopics().containsKey(DLT)) {
        return letters;
      }
      var partition = new TopicPartition(DLT, 0);
      consumer.assign(List.of(partition));
      consumer.seekToBeginning(List.of(partition));
      var end = consumer.endOffsets(List.of(partition)).get(partition);
      while (consumer.position(partition) < end) {
        consumer
            .poll(Duration.ofMillis(200))
            .forEach(letter -> {
              if (id.toString().equals(letter.key())) {
                letters.add(letter.value());
              }
            });
      }
    }
    return letters;
  }

  private static String registryAddress() {
    return "http://%s:%d".formatted(REGISTRY.getHost(), REGISTRY.getMappedPort(8080));
  }
}
