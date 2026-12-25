package com.bank.transfer.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.bank.transfer.domain.FailureCode;
import com.bank.transfer.domain.TransferStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class ResultCounterTest {

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final ResultCounter results = new ResultCounter(registry);

  @Test
  void resultsAreCountedByKindOutcomeAndReason() {
    results.transfer(TransferStatus.COMPLETED, null);
    results.transfer(TransferStatus.REJECTED, FailureCode.INSUFFICIENT_FUNDS);
    results.transfer(TransferStatus.REJECTED, FailureCode.INSUFFICIENT_FUNDS);
    results.stockOrder(TransferStatus.FAILED, FailureCode.STOCK_UNAVAILABLE);

    assertThat(count("transfer", "COMPLETED", "")).isEqualTo(1);
    assertThat(count("transfer", "REJECTED", "INSUFFICIENT_FUNDS")).isEqualTo(2);
    assertThat(count("stock-order", "FAILED", "STOCK_UNAVAILABLE")).isEqualTo(1);
  }

  /** İlk sonuçtan önce de seri vardır; yoksa Prometheus ilk artışı göremez. */
  @Test
  void everyOutcomeStartsAtZero() {
    assertThat(count("transfer", "COMPLETED", "")).isZero();
    assertThat(count("stock-order", "COMPLETED", "")).isZero();
  }

  private double count(String kind, String outcome, String failureCode) {
    return registry
        .get("bank.results")
        .tags("kind", kind, "outcome", outcome, "failure_code", failureCode)
        .counter()
        .count();
  }
}
