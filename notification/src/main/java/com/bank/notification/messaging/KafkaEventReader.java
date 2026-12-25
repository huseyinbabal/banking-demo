package com.bank.notification.messaging;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.SenderContext;
import java.nio.charset.StandardCharsets;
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
  private final ObservationRegistry observations;

  KafkaEventReader(JsonMapper json, ObservationRegistry observations) {
    this.json = json;
    this.observations = observations;
  }

  /** Tanınmayan tür hata değildir: servisin henüz bilmediği yeni bir olay olabilir. */
  boolean isOfType(String expected, ConsumerRecord<String, String> event) {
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
   * Okuma izde Kafka'ya yapılan bir çağrı olarak da görünür. Tempo, izi sürdüren mesaj span'inden
   * Kafka'ya bağlantı çıkarmaz; service graph'ta notification'ı Kafka'ya bu span bağlar.
   */
  <E, N> N read(
      ConsumerRecord<String, String> event, Class<E> type, Function<E, N> toNotification) {
    var kafka = new SenderContext<Object>((carrier, key, value) -> {}, Kind.CLIENT);
    return Observation.createNotStarted("event.read", () -> kafka, observations)
        .contextualName(event.topic() + " read")
        .highCardinalityKeyValue("peer.service", "kafka")
        .observe(() -> parse(event, type, toNotification));
  }

  /**
   * Olayın alanları tek tek geçerli olup birlikte tutarsız da olabilir; o da {@code
   * toNotification}'da anlaşılır.
   */
  private <E, N> N parse(
      ConsumerRecord<String, String> event, Class<E> type, Function<E, N> toNotification) {
    if (event.value() == null) {
      throw new InvalidEventException("Mesaj boş");
    }
    try {
      var content = json.readValue(event.value(), type);
      if (content == null) {
        throw new InvalidEventException("Mesaj boş");
      }
      return toNotification.apply(content);
    } catch (JacksonException e) {
      // Jackson'ın metni mesajdaki değeri de içerir; loga yalnızca alanın adı yazılır.
      throw new InvalidEventException("Mesaj okunamadı " + e.getPathReference());
    } catch (IllegalArgumentException e) {
      throw new InvalidEventException(e.getMessage());
    }
  }
}
