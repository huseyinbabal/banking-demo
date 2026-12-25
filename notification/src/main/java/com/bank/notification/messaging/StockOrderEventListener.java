package com.bank.notification.messaging;

import com.bank.notification.service.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * {@link TransferEventListener} ile aynı kurallar, ayrı tüketici: birinde beklenen bir olay
 * diğerini bekletmez.
 */
@Component
class StockOrderEventListener {

  private final NotificationService service;
  private final KafkaEventReader reader;

  StockOrderEventListener(NotificationService service, KafkaEventReader reader) {
    this.service = service;
    this.reader = reader;
  }

  @KafkaListener(topics = "stock-order.events")
  void on(ConsumerRecord<String, byte[]> event) {
    if (reader.isOfType("StockOrderFinished", event)) {
      service.send(
          reader.read(
              event,
              StockOrderFinished.class,
              com.bank.stockorder.events.v1.StockOrderFinished.class,
              StockOrderFinished::from));
    }
  }
}
