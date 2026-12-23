package com.bank.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class HappyPathIT {

  private static final String RECEIVER = "TR540006400000000000002001";

  private final BankingEnvironment bank = BankingEnvironment.shared();
  private final String key = UUID.randomUUID().toString();

  @Test
  void ac01_moneyLeavesTheAccountOnceAndTheCustomerIsNotified() {
    var sender = bank.openAccount("1000.00");

    var created = bank.transfer.createTransfer(key, sender, RECEIVER, "100.00");

    assertThat(created.status()).isEqualTo(202);
    var id = created.json("/transferId");
    awaitCompleted(id);
    // Kimliği transfer gönderir, fraud her log satırının başına yazar.
    assertThat(bank.fraud.logs()).contains("[deneme" + id + "]");
    assertBalance(sender, "900.00");
    assertThat(bank.fastGateway.get("/payments/" + id).json("/status")).isEqualTo("ACCEPTED");
    assertThat(paymentsFrom(sender)).isEqualTo("1");
    // Bildirim, müşteri COMPLETED gördükten sonra Kafka üzerinden gider.
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(() ->
            assertThat(
                    bank.notification.query(
                        "SELECT outcome FROM notification WHERE sender_iban = '%s'"
                            .formatted(sender)))
                .containsExactly("COMPLETED"));
  }

  @Test
  void ac25_repeatedRequestMovesTheMoneyOnce() {
    var sender = bank.openAccount("1000.00");

    var first = bank.transfer.createTransfer(key, sender, RECEIVER, "100.00");
    var second = bank.transfer.createTransfer(key, sender, RECEIVER, "100.00");
    awaitCompleted(first.json("/transferId"));
    var afterCompletion = bank.transfer.createTransfer(key, sender, RECEIVER, "100.00");

    assertThat(second.json("/transferId")).isEqualTo(first.json("/transferId"));
    assertThat(afterCompletion.json("/transferId")).isEqualTo(first.json("/transferId"));
    assertThat(afterCompletion.json("/status")).isEqualTo("COMPLETED");
    assertThat(
            bank.transfer.query(
                "SELECT count(*) FROM transfer WHERE sender_iban = '%s'".formatted(sender)))
        .containsExactly("1");
    assertBalance(sender, "900.00");
    assertThat(paymentsFrom(sender)).isEqualTo("1");
  }

  /** Aynı DNS adının arkasında iki {@code account} örneği var; ikisi de iş yapmalı. */
  @Test
  void ac66_callsAreSpreadOverBothAccountInstances() {
    var sender = bank.openAccount("1000.00");
    var ids = new ArrayList<String>();
    for (var i = 0; i < 3; i++) {
      var created =
          bank.transfer.createTransfer(UUID.randomUUID().toString(), sender, RECEIVER, "100.00");
      ids.add(created.json("/transferId"));
      awaitCompleted(ids.getLast());
    }

    assertBalance(sender, "700.00");
    for (var logs : List.of(bank.account.logs(), bank.secondAccount.getLogs())) {
      assertThat(ids).anySatisfy(id -> assertThat(logs).contains("[" + id + "]"));
    }
  }

  private void awaitCompleted(String transferId) {
    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(() ->
            assertThat(bank.transfer.get("/transfers/" + transferId).json("/status"))
                .isEqualTo("COMPLETED"));
  }

  private void assertBalance(String iban, String balance) {
    var account = bank.account.get("/accounts/" + iban);
    assertThat(account.json("/balance")).isEqualTo(balance);
    assertThat(account.json("/held")).isEqualTo("0.00");
  }

  private String paymentsFrom(String sender) {
    return bank.fastGateway
        .query("SELECT count(*) FROM payment WHERE sender_iban = '%s'".formatted(sender))
        .getFirst();
  }
}
