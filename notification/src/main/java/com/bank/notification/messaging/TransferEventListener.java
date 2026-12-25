package com.bank.notification.messaging;

import com.bank.notification.service.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Okuma konumu metot döndükten, yani bildirim yazıldıktan sonra ilerler. Arada kapanan uygulama
 * olayı yeniden okur; tekrarı {@link NotificationService} eler. Hataları {@link
 * EventErrorConfiguration} yönetir.
 */
@Component
class TransferEventListener {

  private final NotificationService service;
  private final KafkaEventReader reader;

  TransferEventListener(NotificationService service, KafkaEventReader reader) {
    this.service = service;
    this.reader = reader;
  }

  @KafkaListener(topics = "transfer.events")
  void on(ConsumerRecord<String, byte[]> event) {
    if (reader.isOfType("TransferFinished", event)) {
      service.send(
          reader.read(
              event,
              TransferFinished.class,
              com.bank.transfer.events.v1.TransferFinished.class,
              TransferFinished::from));
    }
  }
}
