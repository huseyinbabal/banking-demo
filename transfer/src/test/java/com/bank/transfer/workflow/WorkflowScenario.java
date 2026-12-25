package com.bank.transfer.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.bank.stockorder.events.v1.StockOrderFinished;
import com.bank.transfer.InfrastructureTestConfiguration;
import com.bank.transfer.ProtobufPayload;
import com.bank.transfer.TransferClient;
import com.bank.transfer.events.v1.TransferFinished;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.client.WorkflowClient;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Gerçek Temporal ve PostgreSQL, sahte katılımcılar. Bu sınıftan türeyen testler tek uygulamayı ve
 * tek katılımcı sunucusunu paylaşır; sunucu bu yüzden test sınıfının sonunda kapatılmaz.
 */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(InfrastructureTestConfiguration.class)
abstract class WorkflowScenario {

  static final FakeParticipants PARTICIPANTS = new FakeParticipants();

  private static final String SENDER = "TR060006200000000000001001";
  private static final String RECEIVER = "TR540006400000000000002001";
  private static final String AMOUNT = "123.45";

  @LocalServerPort int port;
  @Autowired WorkflowClient temporal;
  @Autowired JdbcClient jdbc;

  TransferClient transfers;

  @DynamicPropertySource
  static void participants(DynamicPropertyRegistry registry) {
    PARTICIPANTS.register(registry);
  }

  @BeforeEach
  void setUp() {
    PARTICIPANTS.reset();
    transfers = new TransferClient(port);
  }

  UUID startTransfer() {
    var response = transfers.create(UUID.randomUUID().toString(), SENDER, RECEIVER, AMOUNT);
    assertThat(response.status()).isEqualTo(202);
    return UUID.fromString(response.json("/transferId"));
  }

  /** 3 adet, 123,45 TL'den: toplam 370,35 TL. */
  UUID startStockOrder() {
    var response =
        transfers.createStockOrder(UUID.randomUUID().toString(), SENDER, "THYAO", 3, AMOUNT);
    assertThat(response.status()).isEqualTo(202);
    return UUID.fromString(response.json("/orderId"));
  }

  void awaitWorkflow(UUID transferId, WorkflowExecutionStatus status) {
    awaitWorkflow("transfer-" + transferId, status);
  }

  void awaitWorkflow(String workflowId, WorkflowExecutionStatus status) {
    var workflow = temporal.newUntypedWorkflowStub(workflowId);
    await()
        .atMost(Duration.ofSeconds(20))
        .pollInterval(Duration.ofMillis(50))
        .untilAsserted(() -> assertThat(workflow.describe().getStatus()).isEqualTo(status));
  }

  /** Müşteriye bildirilecek sonuçlar: {@code COMPLETED} ya da {@code REJECTED FAST_REJECTED}. */
  List<String> eventsOf(UUID transferId) {
    return jdbc.sql("SELECT type, payload FROM outbox WHERE aggregateid = :id")
        .param("id", transferId.toString())
        .query((row, number) -> {
          var message = ProtobufPayload.messageOf(row.getBytes("payload"));
          return row.getString("type").equals("StockOrderFinished")
              ? resultOf(StockOrderFinished.parser(), message)
              : resultOf(TransferFinished.parser(), message);
        })
        .list();
  }

  /** İki olayda da alanların adı aynıdır; verilmeyen hata kodu yazılmaz. */
  private static String resultOf(Parser<? extends Message> parser, byte[] bytes) {
    try {
      var event = parser.parseFrom(bytes);
      var fields = event.getDescriptorForType();
      var outcome = event.getField(fields.findFieldByName("outcome"));
      var code = fields.findFieldByName("failure_code");
      return event.getAllFields().containsKey(code)
          ? outcome + " " + event.getField(code)
          : outcome.toString();
    } catch (InvalidProtocolBufferException e) {
      throw new AssertionError(e);
    }
  }

  /** Temporal arayüzünü açan herkes geçmişi görür (AC-41). */
  void assertHistoryHasNoCustomerData(UUID transferId) {
    var history = temporal.fetchHistory("transfer-" + transferId).getEvents().toString();

    assertThat(history).contains(transferId.toString()).doesNotContain(SENDER, RECEIVER, AMOUNT);
  }
}
