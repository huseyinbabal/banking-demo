package com.bank.notification;

import static com.bank.notification.TransferEvents.RECEIVER;
import static com.bank.notification.TransferEvents.SENDER;
import static com.bank.notification.TransferEvents.finished;
import static com.bank.notification.TransferEvents.message;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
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

/** İşlenemeyen olaylar (SPEC 18.3.4). Veritabanı kesintisi {@link DatabaseDownIT} içindedir. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(InfrastructureTestConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class EventErrorsIT {

  private static final String DLT = "transfer.events.notification.dlt";

  @Autowired JdbcClient jdbc;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired ConsumerFactory<String, String> consumers;

  private final UUID transferId = UUID.randomUUID();

  @Test
  void ac57_unreadableMessageGoesToTheDltAndTheNextOneIsNotDelayed(CapturedOutput output) {
    var broken = message(transferId, "{\"outcome\": \"" + SENDER + "\"}");
    var next = UUID.randomUUID();
    publish(broken);
    publish(finished(next, "100.00", "COMPLETED", null));

    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(() -> assertThat(savedAmounts(next)).hasSize(1));

    assertThat(deadLetters())
        .singleElement()
        .satisfies(letter -> {
          assertThat(letter.value()).isEqualTo(broken.value());
          assertThat(header(letter, "id"))
              .isEqualTo(
                  new String(broken.headers().lastHeader("id").value(), StandardCharsets.UTF_8));
          assertThat(header(letter, "eventType")).isEqualTo("TransferFinished");
        });
    assertLogged(output, "ERROR", 1);
  }

  /** Her satır, geçerli bir olayda yapılan tek bir değişikliktir. */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      value = {
        "\"transferId\": \"[^\"]+\"| \"transferId\": \"7d0f5c3e2a4b4a539c1e0b8f6d1a2c34\"",
        "\"transferId\": \"[^\"]+\"| \"transferId\": null",
        "\"senderIban\": \"[^\"]+\",| ``",
        "TR540006400000000000002001| TR550006400000000000002001",
        "\"100.00\"| 100.00",
        "\"100.00\"| \"100\"",
        "\"100.00\"| \"0.00\"",
        "\"COMPLETED\"| \"DONE\"",
        "\"COMPLETED\"| 0",
        "\"COMPLETED\"| null",
        "\"COMPLETED\"| \"FAILED\"",
        "\"failureCode\": null,| ``",
        "\"failureCode\": null| \"failureCode\": \"INSUFFICIENT_FUNDS\"",
        ", \"occurredAt\": \"[^\"]+\"| ``",
        "\"occurredAt\": \"[^\"]+\"| \"occurredAt\": \"dün\"",
        "^.*$| null",
        "^.*$| []",
      })
  void ac57_messageOutsideTheContractGoesToTheDlt(String part, String replacement) {
    var valid = finished(transferId, "100.00", "COMPLETED", null).value().replace("\n", "");
    var value = valid.replaceFirst(part, replacement);
    assertThat(value).isNotEqualTo(valid);

    publish(message(transferId, value));
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).extracting(ConsumerRecord::value).containsExactly(value);
    assertThat(savedAmounts(transferId)).isEmpty();
  }

  @Test
  void messageWithoutAValueGoesToTheDlt() {
    publish(message(transferId, null));
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).hasSize(1);
  }

  @Test
  void messageWithoutAnEventTypeGoesToTheDlt() {
    var event = finished(transferId, "100.00", "COMPLETED", null);
    event.headers().remove("eventType");
    publish(event);
    awaitEverythingBeforeThisIsRead();

    assertThat(deadLetters()).hasSize(1);
    assertThat(savedAmounts(transferId)).isEmpty();
  }

  @Test
  void sameTransferWithOtherContentKeepsTheFirstAndGoesToTheDlt(CapturedOutput output) {
    var first = finished(transferId, "100.00", "COMPLETED", null);
    var content = first.value();
    publish(first);
    var others =
        List.of(
            finished(transferId, "200.00", "COMPLETED", null),
            finished(transferId, "100.00", "FAILED", "FAST_UNAVAILABLE"),
            message(transferId, content.replace(RECEIVER, "TR270006400000000000002002")),
            message(transferId, content.replace(SENDER, "TR330006100519786457841326")));
    others.forEach(this::publish);
    awaitEverythingBeforeThisIsRead();

    assertThat(savedAmounts(transferId)).containsExactly("100.00");
    assertThat(deadLetters())
        .extracting(ConsumerRecord::value)
        .containsExactlyElementsOf(others.stream().map(ProducerRecord::value).toList());
    assertLogged(output, "ERROR", 4);
  }

  @Test
  void unknownEventTypeIsSkippedWithAWarning(CapturedOutput output) {
    var event = finished(transferId, "100.00", "COMPLETED", null);
    event.headers().remove("eventType");
    event.headers().add("eventType", "TransferStarted".getBytes(StandardCharsets.UTF_8));
    publish(event);
    awaitEverythingBeforeThisIsRead();

    assertThat(savedAmounts(transferId)).isEmpty();
    assertThat(deadLetters()).isEmpty();
    assertLogged(output, "WARN", 1);
    assertThat(output.getAll()).contains("TransferStarted");
  }

  private void publish(ProducerRecord<String, String> event) {
    kafka.send(event).join();
  }

  /** Mesajlar sırayla okunur: sonradan yazılan işlendiyse öncekiler de işlenmiştir. */
  private void awaitEverythingBeforeThisIsRead() {
    var last = UUID.randomUUID();
    publish(finished(last, "1.00", "COMPLETED", null));
    await()
        .atMost(Duration.ofSeconds(20))
        .untilAsserted(() -> assertThat(savedAmounts(last)).hasSize(1));
  }

  /** Kafka istemcisinin kendi uyarıları sayılmaz. */
  private void assertLogged(CapturedOutput output, String level, int times) {
    assertThat(
            output
                .getAll()
                .lines()
                .filter(line -> line.contains(" " + level + " ") && line.contains(" c.b.n.")))
        .hasSize(times)
        .allMatch(line -> line.contains(transferId.toString()));
    assertThat(output.getAll()).doesNotContain(SENDER, RECEIVER);
  }

  private List<String> savedAmounts(UUID id) {
    return jdbc.sql("SELECT amount::text FROM notification WHERE transfer_id = ?")
        .param(id)
        .query(String.class)
        .list();
  }

  /** Bu testin havalesine ait DLT mesajları; topic'in bugünkü sonuna kadar okunur. */
  private List<ConsumerRecord<String, String>> deadLetters() {
    var letters = new ArrayList<ConsumerRecord<String, String>>();
    try (var consumer = consumers.createConsumer("dlt-reader", null, null, asText())) {
      if (!consumer.listTopics().containsKey(DLT)) {
        return letters;
      }
      var partitions =
          consumer.partitionsFor(DLT).stream()
              .map(p -> new TopicPartition(p.topic(), p.partition()))
              .toList();
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      var end = consumer.endOffsets(partitions);
      while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
        consumer.poll(Duration.ofMillis(200)).forEach(letters::add);
      }
    }
    letters.removeIf(letter -> !transferId.toString().equals(letter.key()));
    return letters;
  }

  private static Properties asText() {
    var properties = new Properties();
    properties.put("value.deserializer", StringDeserializer.class.getName());
    return properties;
  }

  private static String header(ConsumerRecord<String, String> letter, String name) {
    return new String(letter.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }
}
