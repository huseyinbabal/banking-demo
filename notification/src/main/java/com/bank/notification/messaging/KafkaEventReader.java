package com.bank.notification.messaging;

import com.google.protobuf.Message;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.SenderContext;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/** Kafka mesajını olaya çevirir; sözleşmeye uymayan mesaj {@link InvalidEventException} olur. */
@Component
class KafkaEventReader {

  private static final Logger log = LoggerFactory.getLogger(KafkaEventReader.class);

  private final JsonMapper json;
  private final ProtobufEventReader protobufs;
  private final ObservationRegistry observations;

  KafkaEventReader(
      JsonMapper json, ProtobufEventReader protobufs, ObservationRegistry observations) {
    this.json = json;
    this.protobufs = protobufs;
    this.observations = observations;
  }

  /** Tanınmayan tür hata değildir: servisin henüz bilmediği yeni bir olay olabilir. */
  boolean isOfType(String expected, ConsumerRecord<String, byte[]> event) {
    var header = event.headers().lastHeader("eventType");
    if (header == null || header.value() == null) {
      throw new InvalidEventException("eventType header'ı yok");
    }
    var type = new String(header.value(), StandardCharsets.UTF_8);
    if (!type.equals(expected)) {
      log.warn(
          "Tanınmayan olay atlandı topic={} key={} eventType={}", event.topic(), event.key(), type);
      return false;
    }
    return true;
  }

  /**
   * Eski mesajlar JSON'dur, yeniler Protobuf; ikisi ilk bayttan ayrılır.
   *
   * <p>Okuma izde Kafka'ya yapılan bir çağrı olarak da görünür. Tempo, izi sürdüren mesaj
   * span'inden Kafka'ya bağlantı çıkarmaz; service graph'ta notification'ı Kafka'ya bu span bağlar.
   */
  <N, E extends FinishedEvent<N>, P extends Message> N read(
      ConsumerRecord<String, byte[]> event,
      Class<E> json,
      Class<P> protobuf,
      Function<P, E> fromProtobuf) {
    var kafka = new SenderContext<Object>((carrier, key, value) -> {}, Kind.CLIENT);
    return Observation.createNotStarted("event.read", () -> kafka, observations)
        .contextualName(event.topic() + " read")
        .highCardinalityKeyValue("peer.service", "kafka")
        .observe(() -> {
          var message = event.value();
          if (message == null) {
            throw new InvalidEventException("Mesaj boş");
          }
          return ProtobufEventReader.isProtobuf(message)
              ? toNotification(protobufs.read(event.topic(), message, protobuf), fromProtobuf)
              : toNotification(parse(message, json), Function.identity());
        });
  }

  private <E> E parse(byte[] message, Class<E> type) {
    try {
      var content = json.readValue(message, type);
      if (content == null) {
        throw new InvalidEventException("Mesaj boş");
      }
      return content;
    } catch (JacksonException e) {
      // Jackson'ın metni mesajdaki değeri de içerir; loga yalnızca alanın adı yazılır.
      throw new InvalidEventException("Mesaj okunamadı " + e.getPathReference());
    }
  }

  private static <N, C> N toNotification(C content, Function<C, ? extends FinishedEvent<N>> event) {
    try {
      return event.apply(content).toNotification();
    } catch (IllegalArgumentException | DateTimeException e) {
      throw new InvalidEventException(e.getMessage());
    }
  }
}
