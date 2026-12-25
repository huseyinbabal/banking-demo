package com.bank.transfer.persistence;

import static com.bank.transfer.events.v1.FailureCode.FAILURE_CODE_UNSPECIFIED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bank.transfer.InfrastructureTestConfiguration;
import com.bank.transfer.ProtobufPayload;
import com.bank.transfer.domain.Amount;
import com.bank.transfer.domain.FailureCode;
import com.bank.transfer.domain.Iban;
import com.bank.transfer.domain.IdempotencyKey;
import com.bank.transfer.domain.TransferOrder;
import com.bank.transfer.events.v1.Outcome;
import com.bank.transfer.events.v1.TransferFinished;
import com.bank.transfer.workflow.ParticipantActivities;
import com.bank.transfer.workflow.TransferRecordActivities;
import com.google.protobuf.InvalidProtocolBufferException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.EnumSource.Mode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Havalenin sonucu ile olayı birlikte yazılır (SPEC 18.3.1). */
@SpringBootTest(
    webEnvironment = WebEnvironment.RANDOM_PORT,
    properties = "transfer.worker-enabled=false")
@Import(InfrastructureTestConfiguration.class)
class OutboxIT {

  private static final String SENDER = "TR060006200000000000001001";
  private static final String RECEIVER = "TR540006400000000000002001";

  @Autowired TransferRepository transfers;
  @Autowired ParticipantActivities activities;
  @Autowired TransferRecordActivities records;
  @Autowired JdbcClient jdbc;

  private final UUID id = UUID.randomUUID();

  private record Event(String aggregateType, String aggregateId, String type, byte[] payload) {

    TransferFinished message() {
      try {
        return TransferFinished.parseFrom(ProtobufPayload.messageOf(payload));
      } catch (InvalidProtocolBufferException e) {
        throw new AssertionError(e);
      }
    }
  }

  @BeforeEach
  void savePendingTransfer() {
    var order =
        new TransferOrder(
            new Iban(SENDER), new Iban(RECEIVER), new Amount(new BigDecimal("1234.5")));
    transfers.saveIfKeyIsNew(new IdempotencyKey(id.toString()), id, order);
  }

  @Test
  void ac38_completedTransferLeavesAnEventThatMatchesTheContract() {
    transfers.complete(id);

    assertThat(statusOf(id)).isEqualTo("COMPLETED");
    var event = onlyEvent();
    assertThat(event.aggregateType()).isEqualTo("transfer");
    assertThat(event.aggregateId()).isEqualTo(id.toString());
    assertThat(event.type()).isEqualTo("TransferFinished");
    var message = event.message();
    assertThat(message.getTransferId()).isEqualTo(id.toString());
    assertThat(message.getSenderIban()).isEqualTo(SENDER);
    assertThat(message.getReceiverIban()).isEqualTo(RECEIVER);
    assertThat(message.getAmount()).isEqualTo("1234.50");
    assertThat(message.getOutcome()).isEqualTo(Outcome.COMPLETED);
    assertThat(message.getFailureCode()).isEqualTo(FAILURE_CODE_UNSPECIFIED);
    assertThat(Instant.ofEpochSecond(message.getOccurredAt().getSeconds()))
        .isBetween(Instant.now().minus(Duration.ofMinutes(1)), Instant.now());
  }

  /** Hisse kodları yalnızca emrin olayında geçer. */
  @ParameterizedTest
  @EnumSource(
      mode = Mode.EXCLUDE,
      names = {"STOCK_REJECTED", "STOCK_UNAVAILABLE"})
  void ac38_everyFailureCodeIsInTheContract(FailureCode code) {
    transfers.reject(id, code);

    var event = onlyEvent();
    assertThat(event.message().getOutcome()).isEqualTo(Outcome.REJECTED);
    assertThat(event.message().getFailureCode().name()).isEqualTo(code.name());
  }

  @Test
  void ac38_failedTransferLeavesAnEventToo() {
    transfers.fail(id, FailureCode.FAST_UNAVAILABLE);

    var event = onlyEvent();
    assertThat(event.message().getOutcome()).isEqualTo(Outcome.FAILED);
    assertThat(event.message().getFailureCode().name()).isEqualTo("FAST_UNAVAILABLE");
  }

  @Test
  void ac53_statusStaysPendingWhenTheEventCannotBeWritten() {
    jdbc.sql("ALTER TABLE outbox ADD CONSTRAINT refuse_all CHECK (false) NOT VALID").update();
    try {
      assertRefused(() -> transfers.complete(id));
      assertRefused(() -> transfers.reject(id, FailureCode.INSUFFICIENT_FUNDS));
      assertRefused(() -> transfers.fail(id, FailureCode.INTERNAL_ERROR));
    } finally {
      jdbc.sql("ALTER TABLE outbox DROP CONSTRAINT refuse_all").update();
    }

    assertThat(events()).isEmpty();
  }

  /** Activity, kaydı yazdıktan sonra cevabı Temporal'a ulaşmadan ölürse yeniden çalışır. */
  @Test
  void ac53_repeatedOutcomeLeavesASingleUnchangedEvent() {
    transfers.complete(id);
    var first = onlyEvent();

    transfers.complete(id);

    assertThat(onlyEvent()).usingRecursiveComparison().isEqualTo(first);
  }

  /**
   * Sonucu {@code outbox}'tan önceki kodla yazılmış havalenin olayını eski bildirim adımı yazar.
   */
  @Test
  void ac60_oldNotificationStepWritesTheMissingEvent() {
    transfers.reject(id, FailureCode.FAST_REJECTED);
    jdbc.sql("DELETE FROM outbox WHERE aggregateid = :id").param("id", id.toString()).update();

    activities.notifyCustomer(id);

    var event = onlyEvent();
    assertThat(event.message().getOutcome()).isEqualTo(Outcome.REJECTED);
    assertThat(event.message().getFailureCode().name()).isEqualTo("FAST_REJECTED");
    activities.notifyCustomer(id);
    assertThat(onlyEvent()).usingRecursiveComparison().isEqualTo(event);
  }

  @Test
  void eventOfUntracedWorkHasNoTrace() {
    transfers.complete(id);

    assertThat(
            jdbc.sql("SELECT count(*) FROM outbox WHERE aggregateid = :id AND traceparent IS NULL")
                .param("id", id.toString())
                .query(Integer.class)
                .single())
        .isEqualTo(1);
  }

  @Test
  void ac60_oldNotificationMarksChangeNothing() {
    transfers.complete(id);
    var event = onlyEvent();
    var before = transfers.find(id);

    records.markNotified(id);
    records.markNotificationFailed(id);

    assertThat(transfers.find(id)).isEqualTo(before);
    assertThat(onlyEvent()).usingRecursiveComparison().isEqualTo(event);
  }

  /**
   * Debezium yalnızca olayları görür; müşteri tablosu Kafka'ya açılmaz. Buradaki PostgreSQL {@code
   * wal_level=replica} ile çalışır, migration yine de geçmiştir.
   */
  @Test
  void onlyNewOutboxRowsArePublished() {
    assertThat(jdbc.sql("SHOW wal_level").query(String.class).single()).isEqualTo("replica");
    assertThat(
            jdbc.sql(
                    "SELECT tablename FROM pg_publication_tables WHERE pubname = 'transfer_outbox'")
                .query(String.class)
                .list())
        .asInstanceOf(InstanceOfAssertFactories.LIST)
        .containsExactly("outbox");
    assertThat(
            jdbc.sql(
                    """
                    SELECT concat_ws(' ', pubinsert, pubupdate, pubdelete, pubtruncate)
                    FROM pg_publication WHERE pubname = 'transfer_outbox'
                    """)
                .query(String.class)
                .single())
        .isEqualTo("t f f f");
  }

  private void assertRefused(Runnable outcome) {
    assertThatThrownBy(outcome::run).isInstanceOf(DataIntegrityViolationException.class);
    assertThat(statusOf(id)).isEqualTo("PENDING");
  }

  private Event onlyEvent() {
    assertThat(events()).hasSize(1);
    return events().getFirst();
  }

  private List<Event> events() {
    return jdbc.sql(
            """
            SELECT aggregatetype, aggregateid, type, payload
            FROM outbox WHERE aggregateid = :id
            """)
        .param("id", id.toString())
        .query((row, number) ->
            new Event(row.getString(1), row.getString(2), row.getString(3), row.getBytes(4)))
        .list();
  }

  private String statusOf(UUID transferId) {
    return jdbc.sql("SELECT status FROM transfer WHERE id = :id")
        .param("id", transferId)
        .query(String.class)
        .single();
  }
}
