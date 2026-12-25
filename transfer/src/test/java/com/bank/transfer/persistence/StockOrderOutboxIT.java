package com.bank.transfer.persistence;

import static com.bank.stockorder.events.v1.FailureCode.FAILURE_CODE_UNSPECIFIED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bank.stockorder.events.v1.Outcome;
import com.bank.stockorder.events.v1.StockOrderFinished;
import com.bank.transfer.InfrastructureTestConfiguration;
import com.bank.transfer.ProtobufPayload;
import com.bank.transfer.domain.Amount;
import com.bank.transfer.domain.FailureCode;
import com.bank.transfer.domain.Iban;
import com.bank.transfer.domain.IdempotencyKey;
import com.bank.transfer.domain.StockPurchase;
import com.bank.transfer.domain.Symbol;
import com.bank.transfer.domain.TransferStatus;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Hisse emrinin sonucu ile olayı birlikte yazılır (SPEC-hisse 4.4). */
@SpringBootTest(
    webEnvironment = WebEnvironment.RANDOM_PORT,
    properties = "transfer.worker-enabled=false")
@Import(InfrastructureTestConfiguration.class)
class StockOrderOutboxIT {

  @Autowired StockOrderRepository orders;
  @Autowired JdbcClient jdbc;

  private final UUID id = UUID.randomUUID();

  private record Event(String aggregateType, String type, byte[] payload) {

    StockOrderFinished message() {
      try {
        return StockOrderFinished.parseFrom(ProtobufPayload.messageOf(payload));
      } catch (InvalidProtocolBufferException e) {
        throw new AssertionError(e);
      }
    }
  }

  @BeforeEach
  void savePendingOrder() {
    var purchase =
        new StockPurchase(
            new Iban("TR060006200000000000001001"),
            new Symbol("THYAO"),
            3L,
            Amount.parse("123.45"));
    orders.saveIfKeyIsNew(new IdempotencyKey(id.toString()), id, purchase);
  }

  @Test
  void completedOrderLeavesAnEventThatMatchesTheContract() {
    orders.complete(id);

    assertThat(statusOf(id)).isEqualTo(TransferStatus.COMPLETED);
    var event = onlyEvent();
    assertThat(event.aggregateType()).isEqualTo("stock-order");
    assertThat(event.type()).isEqualTo("StockOrderFinished");
    var message = event.message();
    assertThat(message.getOrderId()).isEqualTo(id.toString());
    assertThat(message.getSenderIban()).isEqualTo("TR060006200000000000001001");
    assertThat(message.getSymbol()).isEqualTo("THYAO");
    assertThat(message.getQuantity()).isEqualTo(3);
    assertThat(message.getPrice()).isEqualTo("123.45");
    assertThat(message.getAmount()).isEqualTo("370.35");
    assertThat(message.getOutcome()).isEqualTo(Outcome.COMPLETED);
    assertThat(message.getFailureCode()).isEqualTo(FAILURE_CODE_UNSPECIFIED);
  }

  @ParameterizedTest
  @EnumSource(
      names = {
        "INSUFFICIENT_FUNDS",
        "ACCOUNT_NOT_FOUND",
        "ACCOUNT_UNAVAILABLE",
        "STOCK_REJECTED",
        "STOCK_UNAVAILABLE",
        "INTERNAL_ERROR"
      })
  void everyFailureCodeOfAnOrderIsInTheContract(FailureCode code) {
    orders.reject(id, code);

    var event = onlyEvent();
    assertThat(event.message().getOutcome()).isEqualTo(Outcome.REJECTED);
    assertThat(event.message().getFailureCode().name()).isEqualTo(code.name());
  }

  @Test
  void failedOrderLeavesAnEventToo() {
    orders.fail(id, FailureCode.STOCK_UNAVAILABLE);

    assertThat(onlyEvent().message().getOutcome()).isEqualTo(Outcome.FAILED);
  }

  @Test
  void statusStaysPendingWhenTheEventCannotBeWritten() {
    jdbc.sql("ALTER TABLE outbox ADD CONSTRAINT refuse_all CHECK (false) NOT VALID").update();
    try {
      assertRefused(() -> orders.complete(id));
      assertRefused(() -> orders.reject(id, FailureCode.STOCK_REJECTED));
      assertRefused(() -> orders.fail(id, FailureCode.INTERNAL_ERROR));
    } finally {
      jdbc.sql("ALTER TABLE outbox DROP CONSTRAINT refuse_all").update();
    }
    assertThat(events()).isEmpty();
  }

  /** Activity, kaydı yazdıktan sonra cevabı Temporal'a ulaşmadan ölürse yeniden çalışır. */
  @Test
  void repeatedOutcomeLeavesASingleUnchangedEvent() {
    orders.complete(id);
    var first = onlyEvent();

    orders.complete(id);

    assertThat(onlyEvent()).usingRecursiveComparison().isEqualTo(first);
  }

  private void assertRefused(Runnable outcome) {
    assertThatThrownBy(outcome::run).isInstanceOf(DataIntegrityViolationException.class);
    assertThat(statusOf(id)).isEqualTo(TransferStatus.PENDING);
  }

  private Event onlyEvent() {
    assertThat(events()).hasSize(1);
    return events().getFirst();
  }

  private List<Event> events() {
    return jdbc.sql("SELECT aggregatetype, type, payload FROM outbox WHERE aggregateid = :id")
        .param("id", id.toString())
        .query((row, number) -> new Event(row.getString(1), row.getString(2), row.getBytes(3)))
        .list();
  }

  private TransferStatus statusOf(UUID orderId) {
    return orders.find(orderId).orElseThrow().status();
  }
}
