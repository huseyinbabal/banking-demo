package com.bank.transfer.workflow;

import com.bank.transfer.domain.FailureCode;
import com.bank.transfer.domain.TransferStatus;
import com.bank.transfer.persistence.StockOrderRepository;
import io.temporal.spring.boot.ActivityImpl;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
@ActivityImpl(taskQueues = TransferWorkflow.TASK_QUEUE)
class StockOrderRecordActivitiesImpl implements StockOrderRecordActivities {

  private static final Logger log = LoggerFactory.getLogger(StockOrderRecordActivitiesImpl.class);

  private final StockOrderRepository orders;
  private final ResultCounter results;

  StockOrderRecordActivitiesImpl(StockOrderRepository orders, ResultCounter results) {
    this.orders = orders;
    this.results = results;
  }

  @Override
  public void complete(UUID orderId) {
    orders.complete(orderId);
    results.stockOrder(TransferStatus.COMPLETED, null);
    log.info("Hisse emri tamamlandı orderId={}", orderId);
  }

  @Override
  public void reject(UUID orderId, FailureCode failureCode) {
    orders.reject(orderId, failureCode);
    results.stockOrder(TransferStatus.REJECTED, failureCode);
    log.info("Hisse emri reddedildi orderId={} failureCode={}", orderId, failureCode);
  }

  @Override
  public void fail(UUID orderId, FailureCode failureCode) {
    orders.fail(orderId, failureCode);
    results.stockOrder(TransferStatus.FAILED, failureCode);
    log.warn("Hisse emri yapılamadı orderId={} failureCode={}", orderId, failureCode);
  }

  @Override
  public void requireAttention(UUID orderId) {
    orders.requireAttention(orderId);
    log.error("Hisse emri incelenmeli, nedeni Temporal geçmişinde orderId={}", orderId);
  }
}
