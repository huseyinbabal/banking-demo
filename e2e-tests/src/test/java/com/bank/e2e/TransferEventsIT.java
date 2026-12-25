package com.bank.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Outbox satırı gerçek Debezium ile Kafka'ya, oradan bildirime ulaşır (SPEC 18.3.3, 18.3.4). */
class TransferEventsIT {

  private static final String TOPIC = "transfer.events";
  private static final String RECEIVER = "TR540006400000000000002001";

  private final BankingEnvironment bank = BankingEnvironment.shared();

  @Test
  void ac38_completedTransferReachesTheTopicOnceAsPlainJson() throws IOException {
    var sender = bank.openAccount("1000.00");
    var id =
        bank.transfer
            .createTransfer(UUID.randomUUID().toString(), sender, RECEIVER, "100.00")
            .json("/transferId");

    var event = awaitOnlyEventOf(id);

    var outboxId =
        bank.transfer.query("SELECT id FROM outbox WHERE aggregateid = '%s'".formatted(id));
    var traceparent =
        bank.transfer.query(
            "SELECT traceparent FROM outbox WHERE aggregateid = '%s'".formatted(id));
    assertThat(event.headers())
        .contains(
            "eventType:TransferFinished",
            "id:" + outboxId.getFirst(),
            "traceparent:" + traceparent.getFirst());
    assertThat(traceparent.getFirst()).startsWith("00-");
    assertMatchesContract(event.value());
    var json = JsonMapper.shared().readTree(event.value());
    assertThat(json.at("/transferId").asString()).isEqualTo(id);
    assertThat(json.at("/senderIban").asString()).isEqualTo(sender);
    assertThat(json.at("/amount").asString()).isEqualTo("100.00");
    assertThat(json.at("/outcome").asString()).isEqualTo("COMPLETED");
  }

  @Test
  void ac59_eventWrittenBeforeTheConnectorIsDeliveredToo() {
    awaitOnlyEventOf(bank.transferBeforeConnector);
  }

  /** Kolon eklenmeden önce yazılan satırlar gibi. */
  @Test
  void eventWithoutATraceIsDeliveredToo() {
    var id = UUID.randomUUID().toString();
    bank.transfer.execute(
        """
        INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
        VALUES (gen_random_uuid(), 'transfer', '%1$s', 'TransferFinished',
                '{"transferId": "%1$s", "senderIban": "TR060006200000000000001001",
                  "receiverIban": "%2$s", "amount": "1.00", "outcome": "COMPLETED",
                  "failureCode": null, "occurredAt": "2026-12-25T09:15:30Z"}')
        """
            .formatted(id, RECEIVER));

    awaitOnlyEventOf(id);
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertThat(notificationsOf(id)).containsExactly("COMPLETED"));
  }

  @Test
  void topicHasThreePartitions() {
    awaitOnlyEventOf(bank.transferBeforeConnector);

    assertThat(bank.kafka.describe(TOPIC)).contains("PartitionCount: 3");
  }

  @Test
  void ac52_everyOutcomeLeavesOneEventAndOneNotification() {
    var rejecting = bank.receiverThat("{\"mode\":\"REJECT\"}");
    var unavailable = bank.receiverThat("{\"mode\":\"UNAVAILABLE\"}");
    var expected =
        Map.of(
            transferTo(RECEIVER), "COMPLETED",
            transferTo(rejecting), "REJECTED RECEIVER_ACCOUNT_CLOSED",
            transferTo(unavailable), "FAILED FAST_UNAVAILABLE");

    // Ulaşılamayan karşı bankadan 30 sn sonra vazgeçilir.
    await()
        .atMost(Duration.ofSeconds(60))
        .untilAsserted(() ->
            expected.forEach(
                (id, outcome) -> assertThat(notificationsOf(id)).containsExactly(outcome)));

    var events = bank.kafka.events(TOPIC);
    expected.forEach((id, outcome) ->
        assertThat(events.stream().filter(event -> event.key().equals(id)))
            .singleElement()
            .extracting(event -> JsonMapper.shared().readTree(event.value()).at("/outcome"))
            .extracting(JsonNode::asString)
            .isEqualTo(outcome.split(" ")[0]));
  }

  private String transferTo(String receiver) {
    return bank.transfer
        .createTransfer(
            UUID.randomUUID().toString(), bank.openAccount("1000.00"), receiver, "100.00")
        .json("/transferId");
  }

  private List<String> notificationsOf(String transferId) {
    return bank.notification.query(
        "SELECT concat_ws(' ', outcome, failure_code) FROM notification WHERE transfer_id = '%s'"
            .formatted(transferId));
  }

  private BankingEnvironment.Event awaitOnlyEventOf(String transferId) {
    var events =
        await()
            .atMost(Duration.ofMinutes(1))
            .until(() -> eventsOf(transferId), found -> !found.isEmpty());
    assertThat(events).hasSize(1);
    return events.getFirst();
  }

  /** Olayın anahtarı havalenin kimliğidir. */
  private List<BankingEnvironment.Event> eventsOf(String transferId) {
    return bank.kafka.events(TOPIC).stream()
        .filter(event -> event.key().equals(transferId))
        .toList();
  }

  private static void assertMatchesContract(String value) throws IOException {
    var contract = Files.readString(Path.of("..", "contracts", "transfer-events.schema.json"));
    var schema =
        SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12).getSchema(contract);
    assertThat(schema.validate(value, InputFormat.JSON)).as(value).isEmpty();
  }
}
