package com.bank.notification;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import net.ttddyy.observation.tracing.DataSourceBaseContext;
import org.springframework.boot.micrometer.observation.autoconfigure.ObservationRegistryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.kafka.support.micrometer.KafkaRecordReceiverContext;

/** Nelerin izleneceği (SPEC 22.3.9). */
@Configuration(proxyBeanMethods = false)
class TracingConfiguration {

  @Bean
  ObservationRegistryCustomizer<ObservationRegistry> tracedWork() {
    return registry ->
        registry
            .observationConfig()
            .observationPredicate((name, context) -> isTraced(context, registry))
            .observationFilter(TracingConfiguration::nameKafka);
  }

  /** Sağlık sorguları izlenmez; SQL yalnızca izlenen bir işin parçasıysa izlenir. */
  private static boolean isTraced(Observation.Context context, ObservationRegistry registry) {
    return switch (context) {
      case ServerRequestObservationContext http ->
          !http.getCarrier().getRequestURI().startsWith("/actuator");
      case DataSourceBaseContext sql -> isTracing(registry.getCurrentObservation());
      default -> true;
    };
  }

  /**
   * Service graph'ta Kafka'nın adı. Spring küme kimliğini de ekler; transfer'in yazdığı düğümden
   * ayrı görünürdü.
   */
  private static Observation.Context nameKafka(Observation.Context context) {
    return context instanceof KafkaRecordReceiverContext
        ? context.addHighCardinalityKeyValue(KeyValue.of("peer.service", "kafka"))
        : context;
  }

  /** Elenen iş de "şu anki gözlem" olarak kalır, ama boştur. */
  private static boolean isTracing(Observation current) {
    return current != null && !current.isNoop();
  }
}
