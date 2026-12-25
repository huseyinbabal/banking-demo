package com.bank.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.bank.stockorder.events.v1.StockOrderFinished;
import com.bank.transfer.events.v1.FailureCode;
import com.bank.transfer.events.v1.Outcome;
import com.bank.transfer.events.v1.TransferFinished;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaDeserializer;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaSerializer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/**
 * Protobuf olayın {@code outbox}'tan Kafka'ya bozulmadan geçtiği (SPEC-schema-registry 3.3 ve 4).
 * Servis kodu değil, parçaların birlikte çalışması sınanır.
 */
class ProtobufEventChainIT {

  private static final String TRACEPARENT =
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

  private static final String HEARTBEAT = "__debezium-heartbeat.transfer-db";

  private static final Network NETWORK = Network.newNetwork();

  private static final PostgreSQLContainer DATABASE =
      new PostgreSQLContainer("postgres:18-alpine")
          .withNetwork(NETWORK)
          .withNetworkAliases("transfer-db")
          .withDatabaseName("transfer")
          .withUsername("transfer")
          .withPassword("transfer")
          .withCommand("postgres", "-c", "fsync=off", "-c", "wal_level=logical");

  private static final KafkaContainer KAFKA =
      new KafkaContainer("apache/kafka:4.4.0").withNetwork(NETWORK).withListener("kafka:19092");

  private static final GenericContainer<?> REGISTRY =
      new GenericContainer<>("apicurio/apicurio-registry:3.4.0")
          .withExposedPorts(8080)
          .waitingFor(Wait.forHttp("/apis/registry/v3/system/info"));

  private static final GenericContainer<?> DEBEZIUM =
      new GenericContainer<>("quay.io/debezium/connect:3.8.0.Final")
          .withNetwork(NETWORK)
          .withExposedPorts(8083)
          .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
          .withEnv("GROUP_ID", "debezium")
          .withEnv("CONFIG_STORAGE_TOPIC", "debezium-configs")
          .withEnv("OFFSET_STORAGE_TOPIC", "debezium-offsets")
          .withEnv("STATUS_STORAGE_TOPIC", "debezium-status")
          .withEnv("CONNECT_PLUGIN_DISCOVERY", "SERVICE_LOAD")
          .dependsOn(KAFKA)
          .waitingFor(Wait.forHttp("/connectors").withStartupTimeout(Duration.ofMinutes(3)));

  private static final Map<String, ConsumerRecord<String, byte[]>> RECEIVED = new HashMap<>();

  private static KafkaConsumer<String, byte[]> consumer;

  @BeforeAll
  static void start() throws Exception {
    Startables.deepStart(DATABASE, REGISTRY, DEBEZIUM).join();
    sql(
        """
        CREATE TABLE outbox (
            id UUID PRIMARY KEY, aggregatetype VARCHAR(255) NOT NULL,
            aggregateid VARCHAR(255) NOT NULL UNIQUE, type VARCHAR(255) NOT NULL,
            payload JSONB NOT NULL, traceparent VARCHAR(55))
        """);
    sql("CREATE PUBLICATION transfer_outbox FOR TABLE outbox WITH (publish = 'insert')");
    installConnector();
    consumer =
        new KafkaConsumer<>(
            Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(),
                "group.id", "test",
                "auto.offset.reset", "earliest",
                "metadata.max.age.ms", "1000"),
            new StringDeserializer(),
            new ByteArrayDeserializer());
    consumer.subscribe(List.of("transfer.events", "stock-order.events", HEARTBEAT));
  }

  @AfterAll
  static void stop() {
    if (consumer != null) {
      consumer.close();
    }
    DEBEZIUM.stop();
    KAFKA.stop();
    REGISTRY.stop();
    DATABASE.stop();
    NETWORK.close();
  }

  /** Geçişteki sıra: JSON satır, çalışan connector'ın altında değişen kolon, Protobuf satırlar. */
  @Test
  void eventsSurviveTheChangeFromJsonToProtobuf() throws Exception {
    var old = UUID.randomUUID();
    insert("transfer", old, "TransferFinished", "{\"amount\": \"1.00\"}", "?::jsonb");
    assertThat(new String(received(old).value(), StandardCharsets.UTF_8))
        .isEqualTo("{\"amount\": \"1.00\"}");

    sql("ALTER TABLE outbox ALTER payload TYPE bytea USING convert_to(payload::text, 'UTF8')");
    var transfer =
        TransferFinished.newBuilder()
            .setTransferId(UUID.randomUUID().toString())
            .setSenderIban(TransferEvents.SENDER)
            .setReceiverIban(TransferEvents.RECEIVER)
            .setAmount("123.45")
            .setOutcome(Outcome.REJECTED)
            .setFailureCode(FailureCode.FRAUD_LIMIT_EXCEEDED)
            .setOccurredAt(Timestamp.newBuilder().setSeconds(1_798_000_000).setNanos(123_456_000))
            .build();
    var order =
        StockOrderFinished.newBuilder()
            .setOrderId(UUID.randomUUID().toString())
            .setSymbol("THYAO")
            .setQuantity(2)
            .setOutcome(com.bank.stockorder.events.v1.Outcome.COMPLETED)
            .build();
    publish("transfer", transfer.getTransferId(), transfer);
    publish("stock-order", order.getOrderId(), order);

    var message = received(UUID.fromString(transfer.getTransferId()));
    assertThat(deserialize(message, TransferFinished.class)).isEqualTo(transfer);
    assertThat(message.value()[0]).as("JSON'dan ilk baytla ayrılır").isZero();
    assertThat(header(message, "eventType")).isEqualTo("TransferFinished");
    assertThat(header(message, "traceparent")).isEqualTo(TRACEPARENT);
    assertThat(header(message, "id")).isNotBlank();
    assertThat(deserialize(received(UUID.fromString(order.getOrderId())), StockOrderFinished.class))
        .isEqualTo(order);
    // Bayt değildir; öteki çeviriciye düşmeseydi connector burada dururdu.
    assertThat(RECEIVED.values()).anyMatch(r -> r.topic().equals(HEARTBEAT));
  }

  private static void publish(String aggregateType, String id, Message event) throws Exception {
    try (var serializer = new ProtobufKafkaSerializer<Message>()) {
      serializer.configure(
          Map.of("apicurio.registry.url", registryUrl(), "apicurio.registry.auto-register", true),
          false);
      insert(
          aggregateType,
          UUID.fromString(id),
          event.getDescriptorForType().getName(),
          serializer.serialize(aggregateType + ".events", event),
          "?");
    }
  }

  private static <E extends Message> E deserialize(
      ConsumerRecord<String, byte[]> message, Class<E> type) {
    try (var deserializer = new ProtobufKafkaDeserializer<E>()) {
      deserializer.configure(
          Map.of(
              "apicurio.registry.url",
              registryUrl(),
              "apicurio.registry.deserializer.value.return-class",
              type.getName()),
          false);
      return deserializer.deserialize(message.topic(), message.value());
    }
  }

  private static ConsumerRecord<String, byte[]> received(UUID aggregateId) {
    await()
        .pollInSameThread()
        .atMost(Duration.ofSeconds(60))
        .until(() -> {
          consumer.poll(Duration.ofMillis(200)).forEach(r -> RECEIVED.put(r.key(), r));
          return RECEIVED.containsKey(aggregateId.toString());
        });
    return RECEIVED.get(aggregateId.toString());
  }

  private static String header(ConsumerRecord<?, ?> message, String name) {
    return new String(message.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  private static void insert(
      String aggregateType, UUID aggregateId, String type, Object payload, String placeholder)
      throws SQLException {
    var insert =
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload, traceparent)"
            + " VALUES (gen_random_uuid(), ?, ?, ?, "
            + placeholder
            + ", ?)";
    try (var connection = DATABASE.createConnection("");
        var statement = connection.prepareStatement(insert)) {
      statement.setString(1, aggregateType);
      statement.setString(2, aggregateId.toString());
      statement.setString(3, type);
      statement.setObject(4, payload);
      statement.setString(5, TRACEPARENT);
      statement.executeUpdate();
    }
  }

  private static void sql(String command) throws SQLException {
    try (var connection = DATABASE.createConnection("");
        var statement = connection.createStatement()) {
      statement.execute(command);
    }
  }

  /** Depodaki ayar, Protobuf'un gerektirdiği çevirici ve Kubernetes'teki nabızla. */
  @SuppressWarnings("unchecked")
  private static void installConnector() throws Exception {
    var json = JsonMapper.shared();
    Map<String, Object> config =
        json.readValue(
            Files.readString(Path.of("..", "debezium", "transfer-outbox.json")), Map.class);
    config.put("heartbeat.interval.ms", "1000");
    config.put("value.converter", "io.debezium.converters.BinaryDataConverter");
    config.put(
        "value.converter.delegate.converter.type",
        "org.apache.kafka.connect.storage.StringConverter");
    var request =
        HttpRequest.newBuilder(
                URI.create(
                    "http://%s:%d/connectors/transfer-outbox/config"
                        .formatted(DEBEZIUM.getHost(), DEBEZIUM.getMappedPort(8083))))
            .header("Content-Type", "application/json")
            .PUT(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(config)))
            .build();
    try (var http = HttpClient.newHttpClient()) {
      var response = http.send(request, HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
    }
  }

  private static String registryUrl() {
    return "http://%s:%d/apis/registry/v3"
        .formatted(REGISTRY.getHost(), REGISTRY.getMappedPort(8080));
  }
}
