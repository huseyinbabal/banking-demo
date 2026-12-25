package com.bank.transfer.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import com.bank.transfer.domain.FailureCode;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.client.WorkflowOptions;
import io.temporal.common.interceptors.WorkerInterceptorBase;
import io.temporal.common.interceptors.WorkflowInboundCallsInterceptor;
import io.temporal.common.interceptors.WorkflowInboundCallsInterceptorBase;
import io.temporal.opentracing.OpenTracingClientInterceptor;
import io.temporal.opentracing.OpenTracingOptions;
import io.temporal.opentracing.OpenTracingWorkerInterceptor;
import io.temporal.testing.TestEnvironmentOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactoryOptions;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Workflow kodu önbellekten atılınca baştan oynatılır (replay); pod'u silinen workflow'u başka bir
 * örnek devralırken de böyledir. İzde her adım yine bir kez görünmeli, sonraki adımlar aynı izde
 * kalmalıdır (#157).
 */
class WorkflowReplayTracingTest {

  private final InMemorySpanExporter spans = InMemorySpanExporter.create();
  private final OpenTracingOptions tracing =
      OpenTracingOptions.newBuilder()
          .setTracer(
              ReplayAwareTracing.tracer(
                  OpenTelemetrySdk.builder()
                      .setPropagators(
                          ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
                      .setTracerProvider(
                          SdkTracerProvider.builder()
                              .addSpanProcessor(SimpleSpanProcessor.create(spans))
                              .build())
                      .build()))
          .build();

  /** Workflow kodu çalışırken etkin olan span; sonraki activity'ler onun altında açılır. */
  private final List<SpanContext> activeDuringWorkflow = new CopyOnWriteArrayList<>();

  private final TestWorkflowEnvironment temporal =
      TestWorkflowEnvironment.newInstance(
          TestEnvironmentOptions.newBuilder()
              .setWorkflowClientOptions(
                  WorkflowClientOptions.newBuilder()
                      .setInterceptors(new OpenTracingClientInterceptor(tracing))
                      .build())
              .setWorkerFactoryOptions(
                  WorkerFactoryOptions.newBuilder()
                      .setWorkerInterceptors(
                          new ActiveSpanRecorder(), new OpenTracingWorkerInterceptor(tracing))
                      .build())
              .build());

  private Worker worker;

  @BeforeEach
  void startWorker() {
    worker = temporal.newWorker(TransferWorkflow.TASK_QUEUE);
    worker.registerWorkflowImplementationTypes(TransferWorkflowImpl.class);
    worker.registerActivitiesImplementations(new SucceedingActivities());
    temporal.start();
  }

  @AfterEach
  void stopTemporal() {
    temporal.close();
  }

  @Test
  void runningTransferHasOneSpanPerStep() {
    runTransfer();

    assertThat(spans.getFinishedSpanItems())
        .extracting(SpanData::getName)
        .containsExactlyInAnyOrder(
            "StartWorkflow:TransferWorkflow",
            "RunWorkflow:TransferWorkflow",
            "StartActivity:CheckFraud",
            "RunActivity:CheckFraud",
            "StartActivity:PlaceHold",
            "RunActivity:PlaceHold",
            "StartActivity:SendPayment",
            "RunActivity:SendPayment",
            "StartActivity:CaptureHold",
            "RunActivity:CaptureHold",
            "StartActivity:Complete",
            "RunActivity:Complete");
  }

  @Test
  void replayDoesNotRepeatSpans() throws Exception {
    var history = temporal.getWorkflowClient().fetchHistory(runTransfer());
    spans.reset();
    activeDuringWorkflow.clear();

    worker.replayWorkflowExecution(history);

    assertThat(activeDuringWorkflow).as("workflow kodu baştan oynatıldı").hasSize(1);
    assertThat(spans.getFinishedSpanItems()).extracting(SpanData::getName).isEmpty();
  }

  /** Replay'de yeni span açılmaz; onun yerine workflow'u başlatanın bağlamı etkindir. */
  @Test
  void stepsAfterReplayStayInTheSameTrace() throws Exception {
    var history = temporal.getWorkflowClient().fetchHistory(runTransfer());
    var start =
        spans.getFinishedSpanItems().stream()
            .filter(s -> s.getName().equals("StartWorkflow:TransferWorkflow"))
            .findFirst()
            .orElseThrow();
    activeDuringWorkflow.clear();

    worker.replayWorkflowExecution(history);

    assertThat(activeDuringWorkflow)
        .singleElement()
        .satisfies(active -> {
          assertThat(active.getTraceId()).isEqualTo(start.getTraceId());
          assertThat(active.getSpanId()).isEqualTo(start.getSpanId());
        });
  }

  private String runTransfer() {
    var workflowId = "transfer-" + UUID.randomUUID();
    temporal
        .getWorkflowClient()
        .newWorkflowStub(
            TransferWorkflow.class,
            WorkflowOptions.newBuilder()
                .setWorkflowId(workflowId)
                .setTaskQueue(TransferWorkflow.TASK_QUEUE)
                .setWorkflowRunTimeout(Duration.ofHours(1))
                .build())
        .run(UUID.randomUUID());
    return workflowId;
  }

  /**
   * Workflow kodunun gördüğü span. Temporal listede önce geleni içe koyar; bu, izleyicinin
   * içindedir.
   */
  private final class ActiveSpanRecorder extends WorkerInterceptorBase {
    @Override
    public WorkflowInboundCallsInterceptor interceptWorkflow(WorkflowInboundCallsInterceptor next) {
      return new WorkflowInboundCallsInterceptorBase(next) {
        @Override
        public WorkflowOutput execute(WorkflowInput input) {
          activeDuringWorkflow.add(Span.current().getSpanContext());
          return super.execute(input);
        }
      };
    }
  }

  private static final class SucceedingActivities
      implements ParticipantActivities, PaymentActivities, TransferRecordActivities {

    @Override
    public StepResult checkFraud(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public StepResult placeHold(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public StepResult sendPayment(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public StepResult resolvePayment(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public StepResult captureHold(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public StepResult releaseHold(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public StepResult notifyCustomer(UUID transferId) {
      return StepResult.success();
    }

    @Override
    public void complete(UUID transferId) {}

    @Override
    public void reject(UUID transferId, FailureCode failureCode) {}

    @Override
    public void fail(UUID transferId, FailureCode failureCode) {}

    @Override
    public void markNotified(UUID transferId) {}

    @Override
    public void markNotificationFailed(UUID transferId) {}

    @Override
    public void requireAttention(UUID transferId) {}
  }
}
