package com.bank.transfer;

import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Gerçek PostgreSQL, Temporal ve Schema Registry. Aynı ayarlı testler tek uygulama bağlamını
 * paylaşır.
 *
 * <p>Yalnızca {@code @Import} ile kullanılır. {@code @TestConfiguration} taşımaz; yoksa uygulamayı
 * kendisi açan testlerde (WorkflowStarterIT) paket taramasına takılır.
 */
public class InfrastructureTestConfiguration {

  private static final int TEMPORAL_PORT = 7233;

  @Bean
  @ServiceConnection
  PostgreSQLContainer postgres() {
    return new PostgreSQLContainer("postgres:18-alpine");
  }

  @Bean
  GenericContainer<?> temporal() {
    return new GenericContainer<>("temporalio/temporal:1.11.0")
        .withCommand("server", "start-dev", "--ip", "0.0.0.0", "--headless")
        .withExposedPorts(TEMPORAL_PORT)
        .waitingFor(Wait.forSuccessfulCommand("temporal operator cluster health"));
  }

  @Bean
  SchemaRegistryContainer schemaRegistry() {
    return new SchemaRegistryContainer();
  }

  @Bean
  DynamicPropertyRegistrar schemaRegistryAddress(SchemaRegistryContainer schemaRegistry) {
    return properties -> properties.add("schema-registry.url", schemaRegistry::url);
  }

  @Bean
  DynamicPropertyRegistrar temporalAddress(GenericContainer<?> temporal) {
    return registry ->
        registry.add(
            "spring.temporal.connection.target",
            () -> temporal.getHost() + ":" + temporal.getMappedPort(TEMPORAL_PORT));
  }
}
