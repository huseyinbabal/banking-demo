package com.bank.notification.messaging;

import com.bank.notification.domain.IdempotencyConflictException;
import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * İşlenemeyen olay (SPEC 18.3.4): düzelmeyecek olan DLT'ye gider, geri kalan her hata düzelene
 * kadar denenir. Beklenmeyen bir hata da mesaj atlatmaz.
 */
@Configuration(proxyBeanMethods = false)
class EventErrorConfiguration {

  private static final Logger log = LoggerFactory.getLogger(EventErrorConfiguration.class);

  @Bean
  DefaultErrorHandler eventErrorHandler(KafkaAdmin admin, ProducerFactory<?, ?> producers) {
    // Mesaj DLT'ye geldiği baytlarla yazılır.
    var kafka =
        new KafkaTemplate<>(
            producers,
            Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
    var deadLetters =
        new DeadLetterPublishingRecoverer(
            kafka, (event, e) -> new TopicPartition(dltOf(event), -1));
    var handler =
        new DefaultErrorHandler(
            (event, e) -> {
              // Broker topic'i kendiliğinden açmaz. Açılışta değil burada açılır: servis Kafka
              // kapalıyken de beklemeden başlar.
              admin.createOrModifyTopics(TopicBuilder.name(dltOf(event)).partitions(1).build());
              deadLetters.accept(event, e);
              log.error("Olay DLT'ye gönderildi {}", describe(event, e));
            },
            untilItWorks());
    handler.addNotRetryableExceptions(
        InvalidEventException.class, IdempotencyConflictException.class);
    handler.setRetryListeners((event, e, attempt) -> {
      if (!isPermanent(causeOf(e))) {
        log.warn("Olay işlenemedi, yeniden denenecek {}", describe(event, e));
      }
    });
    // Aynı hatayı bir de yığın iziyle yazar; yukarıdaki satırlar yeterlidir.
    handler.setLogLevel(KafkaException.Level.DEBUG);
    return handler;
  }

  private static String dltOf(ConsumerRecord<?, ?> event) {
    return event.topic() + ".notification.dlt";
  }

  private static boolean isPermanent(Throwable cause) {
    return cause instanceof InvalidEventException || cause instanceof IdempotencyConflictException;
  }

  /** Spring Kafka, listener'ın hatasını sarar. */
  private static Throwable causeOf(Exception e) {
    return e instanceof ListenerExecutionFailedException && e.getCause() != null ? e.getCause() : e;
  }

  private static ExponentialBackOff untilItWorks() {
    var backOff = new ExponentialBackOff(Duration.ofSeconds(1).toMillis(), 2);
    backOff.setMaxInterval(Duration.ofSeconds(30).toMillis());
    return backOff;
  }

  /** Mesajın içeriği yazılmaz; içinde maskesiz IBAN vardır. */
  private static String describe(ConsumerRecord<?, ?> event, Exception e) {
    return "topic=%s key=%s partition=%d offset=%d: %s"
        .formatted(event.topic(), event.key(), event.partition(), event.offset(), causeOf(e));
  }
}
