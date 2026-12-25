package com.bank.fastgateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@AutoConfigureMetrics
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(PostgresTestConfiguration.class)
class FastGatewayApplicationIT {

  @LocalServerPort int port;
  @Autowired JdbcClient jdbc;

  @Test
  void healthIsUpWhenDatabaseIsReachable() {
    var health = new FastGatewayClient(port).health();

    assertThat(health.status()).isEqualTo(200);
    assertThat(health.json("/status")).isEqualTo("UP");
    assertThat(health.json("/components/db/status")).isEqualTo("UP");
  }

  @Test
  void flywayManagesTheSchema() {
    var historyTables =
        jdbc.sql("SELECT count(*) FROM pg_tables WHERE tablename = 'flyway_schema_history'")
            .query(Integer.class)
            .single();

    assertThat(historyTables).isEqualTo(1);
  }

  /** Bu işler yalnızca gRPC'den yapılır (SPEC 19.3.6). */
  @ParameterizedTest
  @CsvSource({
    "PUT, /payments/7d0f5c3e-2a4b-4a53-9c1e-0b8f6d1a2c34",
    "GET, /payments/7d0f5c3e-2a4b-4a53-9c1e-0b8f6d1a2c34"
  })
  void ac61_movedOperationsAreGoneFromRest(String method, String path) {
    assertThat(new FastGatewayClient(port).statusOf(method, path)).isEqualTo(404);
  }

  /** Prometheus bu adresi okur; panolar bu üç ölçüme dayanır (SPEC 22.3.12). */
  @Test
  void metricsAreServedForPrometheus() throws Exception {
    var health = URI.create("http://localhost:" + port + "/actuator/health");
    var metrics = URI.create("http://localhost:" + port + "/actuator/prometheus");
    try (var http = HttpClient.newHttpClient()) {
      http.send(HttpRequest.newBuilder(health).build(), BodyHandlers.discarding());
      var response = http.send(HttpRequest.newBuilder(metrics).build(), BodyHandlers.ofString());

      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.body())
          .contains(
              "jvm_memory_used_bytes{", "hikaricp_connections_active{pool=\"fast-gateway-db\"}");
    }
  }
}
