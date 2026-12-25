package com.bank.notification.messaging;

import static com.bank.notification.messaging.ProtobufEventReader.instant;
import static com.bank.notification.messaging.ProtobufEventReader.named;
import static com.bank.notification.messaging.ProtobufEventReader.uuid;

import com.bank.notification.domain.Amount;
import com.bank.notification.domain.Iban;
import com.bank.notification.domain.Outcome;
import com.bank.notification.domain.StockOrderFailureCode;
import com.bank.notification.domain.StockOrderNotification;
import com.bank.notification.domain.Symbol;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/**
 * Sözleşmesi {@code contracts/stock_order_events.proto}, eski JSON mesajlarınki {@code
 * contracts/stock-order-events.schema.json}. Tanınmayan alanlar yok sayılır.
 */
record StockOrderFinished(
    UUID orderId,
    Iban senderIban,
    Symbol symbol,
    Long quantity,
    Amount price,
    Amount amount,
    Outcome outcome,
    @JsonProperty(required = true) StockOrderFailureCode failureCode,
    Instant occurredAt)
    implements FinishedEvent<StockOrderNotification> {

  StockOrderFinished {
    if (orderId == null
        || senderIban == null
        || symbol == null
        || quantity == null
        || price == null
        || amount == null
        || occurredAt == null) {
      throw new IllegalArgumentException(
          "orderId, senderIban, symbol, quantity, price, amount ve occurredAt zorunludur");
    }
  }

  static StockOrderFinished from(com.bank.stockorder.events.v1.StockOrderFinished event) {
    return new StockOrderFinished(
        uuid(event.getOrderId()),
        new Iban(event.getSenderIban()),
        new Symbol(event.getSymbol()),
        event.getQuantity(),
        Amount.parse(event.getPrice()),
        Amount.parse(event.getAmount()),
        named(Outcome.class, event.getOutcome()),
        named(StockOrderFailureCode.class, event.getFailureCode()),
        event.hasOccurredAt() ? instant(event.getOccurredAt()) : null);
  }

  @Override
  public StockOrderNotification toNotification() {
    return new StockOrderNotification(
        orderId, senderIban, symbol, quantity, price, amount, outcome, failureCode);
  }
}
