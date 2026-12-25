package com.bank.transfer.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.json.JsonMapper;

/** Olay, onu doğuran isteğin izini taşır (SPEC 18.3.1). */
@AutoConfigureTracing
@TestPropertySource(
    properties = {
      "management.opentelemetry.tracing.export.schedule-delay=100ms",
      "management.tracing.sampling.probability=1.0"
    })
@Import(EventTracingIT.Spans.class)
class EventTracingIT extends WorkflowScenario {

  private static final String SENDER = "TR060006200000000000001001";
  private static final AttributeKey<String> PEER = AttributeKey.stringKey("peer.service");

  @Autowired InMemorySpanExporter spans;

  private final String traceId = UUID.randomUUID().toString().replace("-", "");

  @Test
  void eventOfATransferCarriesTheTraceOfTheRequest() throws Exception {
    var id =
        post(
            "/transfers",
            "{\"senderIban\":\"%s\",\"receiverIban\":\"TR540006400000000000002001\",\"amount\":\"1.00\"}",
            "/transferId");
    awaitWorkflow(UUID.fromString(id), WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    assertThat(traceparentOf(id)).matches("00-" + traceId + "-[0-9a-f]{16}-01");
    // Service graph'ta Kafka ve Temporal bu iki span'den çıkar.
    assertThat(spanTo("kafka").getName()).isEqualTo("transfer.events publish");
    assertThat(spanTo("temporal").getName()).contains("StartWorkflowExecution");
    // İkisi eşleşseydi Tempo Kafka'yı atlayıp transfer'i doğrudan notification'a bağlardı.
    assertThat(traceparentOf(id)).doesNotContain(spanTo("kafka").getSpanId());
    assertThat(trace().toString()).doesNotContain(SENDER);
  }

  @Test
  void eventOfAStockOrderCarriesTheTraceToo() throws Exception {
    var id =
        post(
            "/stock-orders",
            "{\"senderIban\":\"%s\",\"symbol\":\"THYAO\",\"quantity\":1,\"price\":\"1.00\"}",
            "/orderId");
    awaitWorkflow(
        StockOrderWorkflow.idFor(UUID.fromString(id)),
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    assertThat(traceparentOf(id)).startsWith("00-" + traceId);
    assertThat(spanTo("kafka").getName()).isEqualTo("stock-order.events publish");
  }

  /** Worker Temporal'ı sürekli yoklar; bu çağrılar iz açmamalıdır. */
  @Test
  void pollingTemporalIsNotTraced() throws InterruptedException {
    Thread.sleep(2000);

    assertThat(spans.getFinishedSpanItems()).noneMatch(span -> span.getName().contains("Poll"));
  }

  private String traceparentOf(String aggregateId) {
    return jdbc.sql("SELECT traceparent FROM outbox WHERE aggregateid = :id")
        .param("id", aggregateId)
        .query(String.class)
        .single();
  }

  private SpanData spanTo(String peer) {
    return await()
        .until(
            () ->
                trace().stream()
                    .filter(span -> peer.equals(span.getAttributes().get(PEER)))
                    .findFirst(),
            Optional::isPresent)
        .orElseThrow();
  }

  private List<SpanData> trace() {
    return spans.getFinishedSpanItems().stream()
        .filter(span -> span.getTraceId().equals(traceId))
        .toList();
  }

  private String post(String path, String body, String idField) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .header("traceparent", "00-" + traceId + "-00f067aa0ba902b7-01")
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .header("Content-Type", "application/json")
            .POST(BodyPublishers.ofString(body.formatted(SENDER)))
            .build();
    try (var http = HttpClient.newHttpClient()) {
      var response = http.send(request, BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(202);
      return JsonMapper.shared().readTree(response.body()).at(idField).asString();
    }
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class Spans {
    @Bean
    InMemorySpanExporter spanRecorder() {
      return InMemorySpanExporter.create();
    }
  }
}
