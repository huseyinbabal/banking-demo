package com.bank.transfer;

import com.bank.transfer.workflow.ReplayAwareTracing;
import io.micrometer.common.KeyValue;
import io.micrometer.core.instrument.binder.grpc.GrpcClientObservationContext;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import net.ttddyy.observation.tracing.DataSourceBaseContext;
import org.springframework.boot.micrometer.observation.autoconfigure.ObservationRegistryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.scheduling.support.ScheduledTaskObservationContext;

/** Nelerin izleneceği (SPEC 22.3.9). */
@Configuration(proxyBeanMethods = false)
class TracingConfiguration {

  @Bean
  ObservationRegistryCustomizer<ObservationRegistry> tracedWork() {
    return registry ->
        registry
            .observationConfig()
            .observationPredicate((name, context) -> isTraced(context, registry))
            .observationFilter(TracingConfiguration::nameTemporal);
  }

  /** Temporal starter'ının izleyicisi bu varken kurulmaz. */
  @Bean
  io.opentracing.Tracer temporalTracer(OpenTelemetry otel) {
    return ReplayAwareTracing.tracer(otel);
  }

  /**
   * Sağlık sorguları ve arka plan görevleri izlenmez; SQL yalnızca izlenen bir işin parçasıysa
   * izlenir.
   */
  private static boolean isTraced(Observation.Context context, ObservationRegistry registry) {
    return switch (context) {
      case ServerRequestObservationContext http ->
          !http.getCarrier().getRequestURI().startsWith("/actuator");
      case ScheduledTaskObservationContext task -> false;
      case DataSourceBaseContext sql -> isTracing(registry.getCurrentObservation());
      default -> true;
    };
  }

  /** Service graph'ta sunucunun adı. Sunucunun span'i Tempo'ya ulaşmazsa ad buradan gelir. */
  private static Observation.Context nameTemporal(Observation.Context context) {
    return context instanceof GrpcClientObservationContext call
            && call.getFullMethodName().startsWith("temporal.api.")
        ? context.addHighCardinalityKeyValue(KeyValue.of("peer.service", "temporal"))
        : context;
  }

  /**
   * Elenen iş de "şu anki gözlem" olarak kalır, ama boştur. Temporal activity'sinin span'ini
   * Micrometer değil OpenTelemetry açar; orada gözlem yoktur, span vardır.
   */
  private static boolean isTracing(Observation current) {
    if (current != null) {
      return !current.isNoop();
    }
    return Span.current().getSpanContext().isValid();
  }
}
