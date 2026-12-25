package com.bank.transfer.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.grpc.Status;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.json.JsonMapper;

/**
 * Workflow'un izi, onu başlatan HTTP isteğinin izine bağlıdır (SPEC 22.3.9, #157). Workflow
 * asenkron çalışsa da istek, workflow, activity'ler ve katılımcı çağrıları tek izdedir.
 *
 * <p>Tempo adresi verilmez: cevap vermeyen adrese gönderim, span'lerin buraya gelişini de
 * geciktirir. Tempo kapalıyken davranışı {@code TracingIT} sınar.
 */
@AutoConfigureTracing
@TestPropertySource(
    properties = {
      "management.opentelemetry.tracing.export.schedule-delay=100ms",
      "management.tracing.sampling.probability=1.0"
    })
@Import(WorkflowTracingIT.Spans.class)
class WorkflowTracingIT extends WorkflowScenario {

  private static final String SENDER = "TR060006200000000000001001";
  private static final String RECEIVER = "TR540006400000000000002001";
  private static final String AMOUNT = "123.45";
  private static final String PARENT_SPAN = "00f067aa0ba902b7";

  @Autowired InMemorySpanExporter spans;

  private final String traceId = UUID.randomUUID().toString().replace("-", "");

  @BeforeEach
  void forgetOldSpans() {
    spans.reset();
  }

  @Test
  void transferIsOneTraceFromTheRequestToTheLastActivity() throws Exception {
    var body =
        """
        {"senderIban":"%s","receiverIban":"%s","amount":"%s"}\
        """
            .formatted(SENDER, RECEIVER, AMOUNT);
    var id = UUID.fromString(post("/transfers", body, "/transferId"));
    awaitWorkflow(id, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    var trace = traceUntil("RunActivity:Complete");

    assertThat(names(trace))
        .contains(
            "StartWorkflow:TransferWorkflow",
            "RunWorkflow:TransferWorkflow",
            "RunActivity:CheckFraud",
            "RunActivity:PlaceHold",
            "RunActivity:SendPayment",
            "RunActivity:CaptureHold",
            "RunActivity:Complete",
            "bank.fraud.v1.FraudService/CheckTransfer",
            "bank.fastgateway.v1.PaymentService/SendPayment");
    assertThat(trace.toString()).doesNotContain(SENDER, RECEIVER, AMOUNT);
  }

  /** Activity'nin yazdığı satırlar da izdedir; arka plan görevinin SQL'i gibi elenmez. */
  @Test
  void sqlOfTheLastActivityIsPartOfTheTrace() throws Exception {
    var body =
        """
        {"senderIban":"%s","receiverIban":"%s","amount":"%s"}\
        """
            .formatted(SENDER, RECEIVER, AMOUNT);
    var id = UUID.fromString(post("/transfers", body, "/transferId"));
    awaitWorkflow(id, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    var trace = traceUntil("RunActivity:Complete");
    var complete =
        trace.stream().filter(s -> s.getName().equals("RunActivity:Complete")).findFirst().get();

    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(() ->
            assertThat(spans.getFinishedSpanItems())
                .filteredOn(s -> s.getParentSpanId().equals(complete.getSpanId()))
                .extracting(SpanData::getName)
                .contains("UPDATE transfer", "transfer.events publish"));
  }

  @Test
  void everyActivityAttemptIsItsOwnSpanAndFailedOnesAreErrors() throws Exception {
    PARTICIPANTS.answerFirst(
        FakeParticipants.FRAUD_CHECK,
        FakeParticipants.fails(Status.Code.UNAVAILABLE, "TEMPORARILY_UNAVAILABLE"),
        FakeParticipants.fails(Status.Code.UNAVAILABLE, "TEMPORARILY_UNAVAILABLE"));
    var body =
        """
        {"senderIban":"%s","receiverIban":"%s","amount":"%s"}\
        """
            .formatted(SENDER, RECEIVER, AMOUNT);
    var id = UUID.fromString(post("/transfers", body, "/transferId"));
    awaitWorkflow(id, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    var trace = traceUntil("RunActivity:Complete");

    assertThat(trace)
        .filteredOn(s -> s.getName().equals("RunActivity:CheckFraud"))
        .extracting(s -> s.getStatus().getStatusCode())
        .containsExactlyInAnyOrder(StatusCode.ERROR, StatusCode.ERROR, StatusCode.UNSET);
    assertThat(trace.toString()).doesNotContain(SENDER, RECEIVER, AMOUNT);
  }

  @Test
  void stockOrderIsOneTraceFromTheRequestToTheLastActivity() throws Exception {
    var body =
        """
        {"senderIban":"%s","symbol":"THYAO","quantity":3,"price":"%s"}\
        """
            .formatted(SENDER, AMOUNT);
    var id = post("/stock-orders", body, "/orderId");
    awaitWorkflow(
        StockOrderWorkflow.idFor(UUID.fromString(id)),
        WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);

    var trace = traceUntil("RunActivity:StockOrderComplete");

    assertThat(names(trace))
        .contains(
            "StartWorkflow:StockOrderWorkflow",
            "RunWorkflow:StockOrderWorkflow",
            "RunActivity:PlaceOrderHold",
            "RunActivity:PlaceOrder",
            "RunActivity:CaptureHold",
            "RunActivity:StockOrderComplete");
    assertThat(trace.toString()).doesNotContain(SENDER, AMOUNT);
  }

  /** İsteği çağıranın izinde gönderir; cevaptaki kimliği döner. */
  private String post(String path, String body, String idField) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .header("traceparent", "00-" + traceId + "-" + PARENT_SPAN + "-01")
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .header("Content-Type", "application/json")
            .POST(BodyPublishers.ofString(body))
            .build();
    try (var http = HttpClient.newHttpClient()) {
      var response = http.send(request, BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(202);
      return JsonMapper.shared().readTree(response.body()).at(idField).asString();
    }
  }

  /** Çağıranın izindeki span'ler; verilen span kapanınca tamamdır. */
  private List<SpanData> traceUntil(String lastSpan) {
    return await()
        .atMost(Duration.ofSeconds(10))
        .until(
            () ->
                spans.getFinishedSpanItems().stream()
                    .filter(s -> s.getTraceId().equals(traceId))
                    .toList(),
            found -> names(found).contains(lastSpan));
  }

  private static List<String> names(List<SpanData> trace) {
    return trace.stream().map(SpanData::getName).toList();
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class Spans {
    @Bean
    InMemorySpanExporter spanRecorder() {
      return InMemorySpanExporter.create();
    }
  }
}
