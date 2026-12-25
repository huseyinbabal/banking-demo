package com.bank.transfer.workflow;

import com.bank.transfer.domain.FailureCode;
import com.bank.transfer.domain.TransferStatus;
import com.bank.transfer.persistence.TransferRepository;
import io.temporal.spring.boot.ActivityImpl;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
@ActivityImpl(taskQueues = TransferWorkflow.TASK_QUEUE)
class TransferRecordActivitiesImpl implements TransferRecordActivities {

  private static final Logger log = LoggerFactory.getLogger(TransferRecordActivitiesImpl.class);

  private final TransferRepository transfers;
  private final ResultCounter results;

  TransferRecordActivitiesImpl(TransferRepository transfers, ResultCounter results) {
    this.transfers = transfers;
    this.results = results;
  }

  @Override
  public void complete(UUID transferId) {
    transfers.complete(transferId);
    results.transfer(TransferStatus.COMPLETED, null);
    log.info("Havale tamamlandı transferId={}", transferId);
  }

  @Override
  public void reject(UUID transferId, FailureCode failureCode) {
    transfers.reject(transferId, failureCode);
    results.transfer(TransferStatus.REJECTED, failureCode);
    log.info("Havale reddedildi transferId={} failureCode={}", transferId, failureCode);
  }

  @Override
  public void fail(UUID transferId, FailureCode failureCode) {
    transfers.fail(transferId, failureCode);
    results.transfer(TransferStatus.FAILED, failureCode);
    log.warn("Havale yapılamadı transferId={} failureCode={}", transferId, failureCode);
  }

  @Override
  public void markNotified(UUID transferId) {}

  @Override
  public void markNotificationFailed(UUID transferId) {
    log.warn("Müşteri bilgilendirilemedi transferId={}", transferId);
  }

  @Override
  public void requireAttention(UUID transferId) {
    transfers.requireAttention(transferId);
    log.error("Havale incelenmeli, nedeni Temporal geçmişinde transferId={}", transferId);
  }
}
