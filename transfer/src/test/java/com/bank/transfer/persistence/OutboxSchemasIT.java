package com.bank.transfer.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bank.transfer.ProtobufPayload;
import com.bank.transfer.SchemaRegistryContainer;
import com.bank.transfer.TransferApplication;
import com.bank.transfer.events.v1.TransferFinished;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/** Şemaların kaydı ve {@code outbox}'ın Protobuf'a geçişi (SPEC-schema-registry 3.2). */
@Testcontainers
class OutboxSchemasIT {

  /** Tutarın tipi değişmiş, çalışan sürümle uyumsuz şema. */
  private static final String INCOMPATIBLE =
      """
      syntax = "proto3";
      package bank.transfer.events.v1;
      message TransferFinished { string transfer_id = 1; int64 amount = 4; }
      """;

  @Container private final SchemaRegistryContainer registry = new SchemaRegistryContainer();

  @Container
  private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

  @Test
  void acS5_eventsAreStillWrittenAfterTheRegistryStops() throws Exception {
    var serializer = new OutboxEventSerializer(registry.url());
    registry.stop();
    var event = TransferFinished.newBuilder().setTransferId("1").build();

    var payload = serializer.serialize("transfer.events", event);

    assertThat(ProtobufPayload.schemaIdOf(payload)).isPositive();
    assertThat(ProtobufPayload.transferIn(payload)).isEqualTo(event);
  }

  /** Üç kopya boş registry'ye aynı anda kaydolur. */
  @Test
  void instancesStartingTogetherShareTheSchema() {
    var ids =
        IntStream.range(0, 6)
            .mapToObj(i ->
                CompletableFuture.supplyAsync(() -> {
                  var serializer = new OutboxEventSerializer(registry.url());
                  return ProtobufPayload.schemaIdOf(
                      serializer.serialize(
                          "transfer.events", TransferFinished.getDefaultInstance()));
                }))
            .toList()
            .stream()
            .map(CompletableFuture::join)
            .toList();

    assertThat(ids).hasSize(6).containsOnly(ids.getFirst());
  }

  @Test
  void acS2_incompatibleVersionDoesNotStartOrTouchTheDatabase() throws Exception {
    register("transfer.events-value", INCOMPATIBLE);

    assertDoesNotStart(registry.url());
  }

  @Test
  void applicationWithoutARegistryDoesNotStartOrTouchTheDatabase() {
    var url = registry.url();
    registry.stop();

    assertDoesNotStart(url);
  }

  @Test
  void oldJsonRowsKeepTheirContent() {
    var id = UUID.randomUUID();
    var json =
        """
        {"transferId": "%s", "amount": "1.00", "failureCode": null, "note": "Şğı"}\
        """
            .formatted(id);
    migrate("7");
    var jdbc = jdbc();
    jdbc.sql(
            """
            INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
            VALUES (:id, 'transfer', :id, 'TransferFinished', :json::jsonb)
            """)
        .param("id", id)
        .param("json", json)
        .update();

    migrate("latest");

    var payload = jdbc.sql("SELECT payload FROM outbox").query(byte[].class).single();
    assertThat(payload[0]).isEqualTo((byte) '{');
    assertThat(JsonMapper.shared().readTree(new String(payload, StandardCharsets.UTF_8)))
        .isEqualTo(JsonMapper.shared().readTree(json));
  }

  private void assertDoesNotStart(String registryUrl) {
    assertThatThrownBy(() ->
            SpringApplication.run(
                TransferApplication.class,
                "--server.port=0",
                "--transfer.worker-enabled=false",
                "--schema-registry.url=" + registryUrl,
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword()))
        .hasStackTraceContaining("OutboxEventSerializer");
    assertThat(
            jdbc()
                .sql("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
                .query(Integer.class)
                .single())
        .isZero();
  }

  private void migrate(String target) {
    Flyway.configure()
        .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
        .target(target)
        .load()
        .migrate();
  }

  private JdbcClient jdbc() {
    return JdbcClient.create(
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
  }

  private void register(String artifact, String schema) throws IOException, InterruptedException {
    var body =
        Map.of(
            "artifactId",
            artifact,
            "artifactType",
            "PROTOBUF",
            "firstVersion",
            Map.of("content", Map.of("content", schema, "contentType", "application/x-protobuf")));
    var request =
        HttpRequest.newBuilder(URI.create(registry.url() + "/groups/default/artifacts"))
            .header("Content-Type", "application/json")
            .POST(BodyPublishers.ofString(JsonMapper.shared().writeValueAsString(body)))
            .build();
    try (var http = HttpClient.newHttpClient()) {
      var response = http.send(request, BodyHandlers.ofString());
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    }
  }
}
