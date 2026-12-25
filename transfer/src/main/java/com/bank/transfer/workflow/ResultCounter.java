package com.bank.transfer.workflow;

import com.bank.transfer.domain.FailureCode;
import com.bank.transfer.domain.TransferStatus;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Sonuçlanan havaleleri ve hisse emirlerini sayar (SPEC 22.3.12). Activity yeniden denenirse aynı
 * sonuç iki kez sayılabilir; kesin sayı veritabanındadır.
 */
@Component
class ResultCounter {

  private static final String TRANSFER = "transfer";
  private static final String STOCK_ORDER = "stock-order";

  private final MeterRegistry registry;

  ResultCounter(MeterRegistry registry) {
    this.registry = registry;
    for (var kind : new String[] {TRANSFER, STOCK_ORDER}) {
      count(kind, TransferStatus.COMPLETED, null, 0);
      for (var code : FailureCode.values()) {
        count(kind, TransferStatus.REJECTED, code, 0);
        count(kind, TransferStatus.FAILED, code, 0);
      }
    }
  }

  void transfer(TransferStatus outcome, FailureCode failureCode) {
    count(TRANSFER, outcome, failureCode, 1);
  }

  void stockOrder(TransferStatus outcome, FailureCode failureCode) {
    count(STOCK_ORDER, outcome, failureCode, 1);
  }

  private void count(String kind, TransferStatus outcome, FailureCode failureCode, int amount) {
    var code = failureCode == null ? "" : failureCode.name();
    registry
        .counter("bank.results", "kind", kind, "outcome", outcome.name(), "failure_code", code)
        .increment(amount);
  }
}
