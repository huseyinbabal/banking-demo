package com.bank.transfer.persistence;

import com.bank.stockorder.events.v1.StockOrderFinished;
import com.bank.transfer.domain.StockOrder;
import com.bank.transfer.domain.Transfer;
import com.bank.transfer.events.v1.FailureCode;
import com.bank.transfer.events.v1.Outcome;
import com.bank.transfer.events.v1.TransferFinished;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.SenderContext;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Kafka'ya gidecek olaylar. Kafka'ya buradan yazılmaz; satırları Debezium taşır. */
@Repository
class OutboxRepository {

  private final JdbcClient jdbc;
  private final OutboxEventSerializer serializer;
  private final ObservationRegistry observations;

  OutboxRepository(
      JdbcClient jdbc, OutboxEventSerializer serializer, ObservationRegistry observations) {
    this.jdbc = jdbc;
    this.serializer = serializer;
    this.observations = observations;
  }

  /**
   * Çağıranın transaction'ında yazar. Olayı zaten varsa bir şey yapmaz: sonucu yazan activity
   * yeniden çalışabilir.
   */
  void addFinished(Transfer transfer) {
    var order = transfer.order();
    var event =
        TransferFinished.newBuilder()
            .setTransferId(transfer.id().toString())
            .setSenderIban(order.senderIban().value())
            .setReceiverIban(order.receiverIban().value())
            .setAmount(order.amount().toString())
            .setOutcome(Outcome.valueOf(transfer.status().name()))
            .setOccurredAt(now());
    if (transfer.failureCode() != null) {
      event.setFailureCode(FailureCode.valueOf(transfer.failureCode().name()));
    }
    add("transfer", transfer.id(), "TransferFinished", event.build());
  }

  /** Havaleninki gibi, tekrarı etkisizdir. */
  void addFinished(StockOrder order) {
    var purchase = order.purchase();
    var event =
        StockOrderFinished.newBuilder()
            .setOrderId(order.id().toString())
            .setSenderIban(purchase.senderIban().value())
            .setSymbol(purchase.symbol().value())
            .setQuantity(purchase.quantity())
            .setPrice(purchase.price().toString())
            .setAmount(purchase.amount().toString())
            .setOutcome(com.bank.stockorder.events.v1.Outcome.valueOf(order.status().name()))
            .setOccurredAt(now());
    if (order.failureCode() != null) {
      event.setFailureCode(
          com.bank.stockorder.events.v1.FailureCode.valueOf(order.failureCode().name()));
    }
    add("stock-order", order.id(), "StockOrderFinished", event.build());
  }

  /**
   * @param aggregateType olayın topic'ini belirler: {@code <aggregateType>.events}
   */
  private void add(String aggregateType, UUID aggregateId, String type, Message event) {
    var traceparent = currentTraceparent();
    if (traceparent == null) {
      insert(aggregateType, aggregateId, type, event, null);
      return;
    }
    // Satıra bu span'in değil, çağıranın bağlamı yazılır: notification'ınkiyle eşleşseydi Tempo
    // service graph'ta Kafka'yı atlayıp transfer'i doğrudan ona bağlardı.
    var kafka = new SenderContext<Object>((carrier, key, value) -> {}, Kind.PRODUCER);
    Observation.createNotStarted("outbox.publish", () -> kafka, observations)
        .contextualName(aggregateType + ".events publish")
        .highCardinalityKeyValue("peer.service", "kafka")
        .observe(() -> insert(aggregateType, aggregateId, type, event, traceparent));
  }

  /** W3C biçiminde; izlenen bir işin içinde değilse {@code null}. */
  private static String currentTraceparent() {
    var headers = new HashMap<String, String>();
    W3CTraceContextPropagator.getInstance().inject(Context.current(), headers, Map::put);
    return headers.get("traceparent");
  }

  private void insert(
      String aggregateType, UUID aggregateId, String type, Message event, String traceparent) {
    jdbc.sql(
            """
            INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload, traceparent)
            VALUES (:id, :aggregateType, :aggregateId, :type, :payload, :traceparent)
            ON CONFLICT (aggregateid) DO NOTHING
            """)
        .param("id", UUID.randomUUID())
        .param("aggregateType", aggregateType)
        .param("aggregateId", aggregateId.toString())
        .param("type", type)
        .param("payload", serializer.serialize(aggregateType + ".events", event))
        .param("traceparent", traceparent)
        .update();
  }

  private static Timestamp now() {
    var now = Instant.now();
    return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
  }
}
