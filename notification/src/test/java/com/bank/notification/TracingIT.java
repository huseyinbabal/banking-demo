package com.bank.notification;

import static com.bank.notification.TransferEvents.finished;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;

/** İzler (SPEC 22.3.9). Tempo'nun adresi cevap vermez: izin gidememesi çağrıyı etkilememelidir. */
@AutoConfigureTracing
@SpringBootTest(
    webEnvironment = WebEnvironment.RANDOM_PORT,
    properties = {
      "management.opentelemetry.tracing.export.otlp.endpoint=http://localhost:1/v1/traces",
      "management.opentelemetry.tracing.export.schedule-delay=100ms",
      "management.tracing.sampling.probability=1.0"
    })
@Import({InfrastructureTestConfiguration.class, TracingIT.Spans.class})
class TracingIT {

  private static final String IBAN = TransferEvents.RECEIVER;
  private static final String AMOUNT = "123.45";

  @LocalServerPort int port;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired InMemorySpanExporter spans;
  @Autowired ObservationRegistry observations;
  @Autowired JdbcClient jdbc;

  private final String traceId = UUID.randomUUID().toString().replace("-", "");

  @BeforeEach
  void forgetOldSpans() {
    spans.reset();
  }

  @Test
  void eventContinuesTheTraceItCarriesDownToTheSql() {
    var event = finished(UUID.randomUUID(), AMOUNT, "COMPLETED", null);
    event.headers().add("traceparent", parent().getBytes(StandardCharsets.UTF_8));
    kafka.send(event);

    var trace = traceWithSql();
    var consumer = trace.stream().filter(s -> s.getKind() == SpanKind.CONSUMER).toList();
    assertThat(consumer)
        .singleElement()
        .extracting(SpanData::getParentSpanId)
        .isEqualTo(PARENT_SPAN);
    assertThat(trace.toString())
        .contains("db.system.name=\"postgresql\"", "peer.service=\"notification-db\"", "INSERT")
        .doesNotContain(IBAN, AMOUNT);
    // Tempo, üstü olan CONSUMER span'inden Kafka'ya ok çizmez; oku bu CLIENT span'i çizdirir.
    assertThat(trace)
        .filteredOn(s -> s.getKind() == SpanKind.CLIENT)
        .filteredOn(
            s -> "kafka".equals(s.getAttributes().get(AttributeKey.stringKey("peer.service"))))
        .singleElement()
        .extracting(SpanData::getName, SpanData::getParentSpanId)
        .containsExactly("transfer.events read", consumer.getFirst().getSpanId());
  }

  /** Eski satırlarda iz yoktur; Debezium onların başlığını boş yazar. */
  @Test
  void eventWithoutATraceIsHandled() {
    var withoutHeader = UUID.randomUUID();
    var withEmptyHeader = UUID.randomUUID();
    var event = finished(withEmptyHeader, AMOUNT, "COMPLETED", null);
    event.headers().add("traceparent", null);

    kafka.send(finished(withoutHeader, AMOUNT, "COMPLETED", null));
    kafka.send(event);

    await()
        .until(() -> notificationsOf(withoutHeader) == 1 && notificationsOf(withEmptyHeader) == 1);
  }

  @Test
  void repeatedEventOfATraceLeavesASingleNotification() {
    var id = UUID.randomUUID();
    for (var i = 0; i < 2; i++) {
      var event = finished(id, AMOUNT, "COMPLETED", null);
      event.headers().add("traceparent", parent().getBytes(StandardCharsets.UTF_8));
      kafka.send(event);
    }

    await()
        .until(() ->
            recorded().stream()
                    .filter(s -> s.getTraceId().equals(traceId))
                    .filter(s -> s.getKind() == SpanKind.CONSUMER)
                    .count()
                == 2);
    assertThat(notificationsOf(id)).isEqualTo(1);
  }

  private int notificationsOf(UUID transferId) {
    return jdbc.sql("SELECT count(*) FROM notification WHERE transfer_id = ?")
        .param(transferId)
        .query(Integer.class)
        .single();
  }

  /** PostgreSQL, reddettiği satırın bütün değerlerini hata metnine ekler. */
  @Test
  void databaseErrorDoesNotLeakTheRow() {
    Observation.createNotStarted("test", observations)
        .observe(() ->
            assertThatThrownBy(() ->
                    jdbc.sql("INSERT INTO notification VALUES (?, ?, ?, ?, 'COMPLETED', NULL, '')")
                        .params(UUID.randomUUID(), IBAN, IBAN, -987.65)
                        .update())
                .isNotNull());

    await().until(() -> recorded().stream().anyMatch(s -> !s.getEvents().isEmpty()));
    assertThat(recorded().toString()).contains("notification").doesNotContain(IBAN, "987.65");
  }

  /** Kubernetes sağlık adresini sürekli sorar; izler bunlarla dolmamalıdır. */
  @Test
  void healthChecksAreNotTraced() throws InterruptedException {
    assertThat(new NotificationHttpClient(port).health().status()).isEqualTo(200);

    Thread.sleep(500);
    assertThat(recorded()).isEmpty();
  }

  private static final String PARENT_SPAN = "00f067aa0ba902b7";

  private String parent() {
    return "00-" + traceId + "-" + PARENT_SPAN + "-01";
  }

  /** Çağıranın izindeki span'ler; SQL'inki geldiğinde tamamdır, mesajınki en son kapanır. */
  private List<SpanData> traceWithSql() {
    return await()
        .until(
            () -> recorded().stream().filter(s -> s.getTraceId().equals(traceId)).toList(),
            found ->
                found.stream().anyMatch(s -> s.getKind() == SpanKind.CLIENT)
                    && found.stream().anyMatch(s -> s.getKind() == SpanKind.CONSUMER));
  }

  private List<SpanData> recorded() {
    return spans.getFinishedSpanItems();
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class Spans {
    @Bean
    InMemorySpanExporter spanRecorder() {
      return InMemorySpanExporter.create();
    }
  }
}
