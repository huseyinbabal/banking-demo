package com.bank.notification.messaging;

import static com.bank.notification.messaging.ProtobufEventReader.instant;
import static com.bank.notification.messaging.ProtobufEventReader.named;
import static com.bank.notification.messaging.ProtobufEventReader.uuid;

import com.bank.notification.domain.Amount;
import com.bank.notification.domain.FailureCode;
import com.bank.notification.domain.Iban;
import com.bank.notification.domain.Notification;
import com.bank.notification.domain.Outcome;
import com.bank.notification.domain.TransferResult;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/**
 * Sözleşmesi {@code contracts/transfer_events.proto}, eski JSON mesajlarınki {@code
 * contracts/transfer-events.schema.json}. Tanınmayan alanlar yok sayılır.
 */
record TransferFinished(
    UUID transferId,
    Iban senderIban,
    Iban receiverIban,
    Amount amount,
    Outcome outcome,
    @JsonProperty(required = true) FailureCode failureCode,
    Instant occurredAt)
    implements FinishedEvent<Notification> {

  TransferFinished {
    if (transferId == null
        || senderIban == null
        || receiverIban == null
        || amount == null
        || occurredAt == null) {
      throw new IllegalArgumentException(
          "transferId, senderIban, receiverIban, amount ve occurredAt zorunludur");
    }
  }

  static TransferFinished from(com.bank.transfer.events.v1.TransferFinished event) {
    return new TransferFinished(
        uuid(event.getTransferId()),
        new Iban(event.getSenderIban()),
        new Iban(event.getReceiverIban()),
        Amount.parse(event.getAmount()),
        named(Outcome.class, event.getOutcome()),
        named(FailureCode.class, event.getFailureCode()),
        event.hasOccurredAt() ? instant(event.getOccurredAt()) : null);
  }

  @Override
  public Notification toNotification() {
    return new Notification(
        transferId, senderIban, receiverIban, amount, new TransferResult(outcome, failureCode));
  }
}
