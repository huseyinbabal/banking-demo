package com.bank.notification;

import static com.bank.notification.StockOrderEvents.SENDER;
import static com.bank.notification.StockOrderEvents.finished;
import static com.bank.notification.StockOrderEvents.message;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/** Hisse emrinin bildirimi {@code stock-order.events} topic'inden oluşur (SPEC-hisse 4.4). */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(InfrastructureTestConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class StockOrderEventsIT {

  private static final String DLT = "stock-order.events.notification.dlt";

  @Autowired JdbcClient jdbc;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired ConsumerFactory<String, String> consumers;

  private final UUID orderId = UUID.randomUUID();

  @Test
  void ac38_executedOrderIsRecordedAsACustomerMessage(CapturedOutput output) {
    publish(finished(orderId, "COMPLETED", null));
    awaitEverythingBeforeThisIsRead();

    assertThat(savedMessages(orderId))
        .containsExactly("2 adet THYAO alım emriniz gerçekleşti. Hesabınızdan 200,00 TL düşüldü.");
    assertThat(
            jdbc.sql(
                    """
                    SELECT concat_ws(' ', sender_iban, symbol, quantity, price, amount, outcome,
                        failure_code)
                    FROM stock_order_notification WHERE order_id = ?
                    """)
                .param(orderId)
                .query(String.class)
                .single())
        .isEqualTo(SENDER + " THYAO 2 100.00 200.00 COMPLETED");
    assertThat(linesAbout(orderId, output))
        .singleElement()
        .asString()
        .contains("INFO", "Bildirim gönderildi");
    assertThat(output.getAll()).doesNotContain(SENDER);
  }

  @ParameterizedTest
  @CsvSource({"REJECTED, STOCK_REJECTED", "FAILED, STOCK_UNAVAILABLE"})
  void ac38_failureIsRecordedWithItsReason(String outcome, String failureCode) {
    publish(finished(orderId, outcome, failureCode));
    awaitEverythingBeforeThisIsRead();

    assertThat(savedMessages(orderId))
        .singleElement()
        .asString()
        .contains("yapılamadı", "Hesabınızdan para düşmedi.");
    assertThat(
            jdbc.sql(
                    """
                    SELECT outcome || ' ' || failure_code
                    FROM stock_order_notification WHERE order_id = ?
                    """)
                .param(orderId)
                .query(String.class)
                .single())
        .isEqualTo(outcome + " " + failureCode);
  }

  @Test
  void ac55_repeatedEventLeavesASingleNotification(CapturedOutput output) {
    var event = finished(orderId, "COMPLETED", null);
    publish(event);
    publish(event);
    awaitEverythingBeforeThisIsRead();

    assertThat(savedMessages(orderId)).hasSize(1);
    assertThat(linesAbout(orderId, output)).hasSize(1);
    assertThat(deadLetters()).isEmpty();
  }

  @Test
  void sameOrderWithOtherContentKeepsTheFirstAndGoesToTheDlt(CapturedOutput output) {
    var first = finished(orderId, "COMPLETED", null);
    publish(first);
    var others =
        List.of(
            finished(orderId, "FAILED", "STOCK_UNAVAILABLE"),
            message(orderId, first.value().replace("THYAO", "ASELS")),
            message(orderId, first.value().replace("\"quantity\": 2", "\"quantity\": 3")),
            message(orderId, first.value().replace("\"100.00\"", "\"100.01\"")),
            message(orderId, first.value().replace("\"200.00\"", "\"200.01\"")),
            message(orderId, first.value().replace(SENDER, "TR330006100519786457841326")));
    others.forEach(this::publish);
    awaitEverythingBeforeThisIsRead();

    assertThat(savedMessages(orderId)).singleElement().asString().contains("2 adet THYAO");
    assertThat(deadLetters())
        .containsExactlyElementsOf(others.stream().map(ProducerRecord::value).toList());
    assertThat(linesAbout(orderId, output)).filteredOn(line -> line.contains(" ERROR ")).hasSize(6);
    assertThat(output.getAll()).doesNotContain(SENDER);
  }

  /** Her satır, geçerli bir olayda yapılan tek bir değişikliktir. */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      value = {
        "\"orderId\": \"[^\"]+\"| \"orderId\": null",
        "\"senderIban\": \"[^\"]+\",| ``",
        "\"THYAO\"| \"thyao\"",
        "\"symbol\": \"THYAO\",| ``",
        "\"quantity\": 2| \"quantity\": 0",
        "\"quantity\": 2| \"quantity\": 2.5",
        "\"quantity\": 2| \"quantity\": \"2\"",
        "\"quantity\": 2,| ``",
        "\"price\": \"100.00\"| \"price\": \"100\"",
        "\"amount\": \"200.00\",| ``",
        "\"COMPLETED\"| \"FAILED\"",
        "\"failureCode\": null,| ``",
        "\"COMPLETED\", \"failureCode\": null| \"REJECTED\", \"failureCode\": \"FAST_REJECTED\"",
        ", *\"occurredAt\": \"[^\"]+\"| ``",
        "^.*$| null",
      })
  void ac57_messageOutsideTheContractGoesToTheDlt(String part, String replacement) {
    var valid = finished(orderId, "COMPLETED", null).value();
    var value = valid.replaceFirst(part, replacement);
    assertThat(value).isNotEqualTo(valid);

    publish(message(orderId, value));
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).containsExactly(value);
    assertThat(savedMessages(orderId)).isEmpty();
  }

  /** Havale ile emrin kimliği aynı olsa bile iki ayrı bildirim oluşur. */
  @Test
  void orderAndTransferWithTheSameIdAreNotifiedSeparately() {
    publish(TransferEvents.finished(orderId, "100.00", "COMPLETED", null));
    publish(finished(orderId, "COMPLETED", null));

    await()
        .atMost(Duration.ofSeconds(20))
        .untilAsserted(() -> {
          assertThat(savedMessages(orderId)).hasSize(1);
          assertThat(
                  jdbc.sql("SELECT count(*) FROM notification WHERE transfer_id = ?")
                      .param(orderId)
                      .query(Integer.class)
                      .single())
              .isEqualTo(1);
        });
  }

  private void publish(ProducerRecord<String, String> event) {
    kafka.send(event).join();
  }

  /** Mesajlar sırayla okunur: sonradan yazılan işlendiyse öncekiler de işlenmiştir. */
  private void awaitEverythingBeforeThisIsRead() {
    var last = UUID.randomUUID();
    publish(finished(last, "COMPLETED", null));
    await()
        .atMost(Duration.ofSeconds(20))
        .untilAsserted(() -> assertThat(savedMessages(last)).hasSize(1));
  }

  private static List<String> linesAbout(UUID id, CapturedOutput output) {
    return output
        .getAll()
        .lines()
        .filter(line -> line.contains(" c.b.n.") && line.contains(id.toString()))
        .toList();
  }

  private List<String> savedMessages(UUID id) {
    return jdbc.sql("SELECT message FROM stock_order_notification WHERE order_id = ?")
        .param(id)
        .query(String.class)
        .list();
  }

  /** Bu testin emrine ait DLT mesajları; topic'in bugünkü sonuna kadar okunur. */
  private List<String> deadLetters() {
    var letters = new ArrayList<ConsumerRecord<String, String>>();
    try (var consumer = consumers.createConsumer("dlt-reader", null, null, asText())) {
      if (consumer.listTopics().containsKey(DLT)) {
        var partition = List.of(new TopicPartition(DLT, 0));
        consumer.assign(partition);
        consumer.seekToBeginning(partition);
        var end = consumer.endOffsets(partition).get(partition.getFirst());
        while (consumer.position(partition.getFirst()) < end) {
          consumer.poll(Duration.ofMillis(200)).forEach(letters::add);
        }
      }
    }
    return letters.stream()
        .filter(letter -> orderId.toString().equals(letter.key()))
        .map(ConsumerRecord::value)
        .toList();
  }

  private static Properties asText() {
    var properties = new Properties();
    properties.put("value.deserializer", StringDeserializer.class.getName());
    return properties;
  }
}
