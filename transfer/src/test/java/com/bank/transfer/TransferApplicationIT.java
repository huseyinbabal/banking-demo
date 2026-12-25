package com.bank.transfer;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import org.junit.jupiter.api.Test;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;

@AutoConfigureMetrics
@SpringBootTest(
    webEnvironment = WebEnvironment.RANDOM_PORT,
    properties = "transfer.worker-enabled=false")
@Import(InfrastructureTestConfiguration.class)
class TransferApplicationIT {

  @LocalServerPort int port;

  @Test
  void healthIsUpWhenDatabaseIsReachable() {
    var health = new TransferClient(port).health();

    assertThat(health.status()).isEqualTo(200);
    assertThat(health.json("/status")).isEqualTo("UP");
    assertThat(health.json("/components/db/status")).isEqualTo("UP");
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
          .contains("jvm_memory_used_bytes{", "hikaricp_connections_active{pool=\"transfer-db\"}");
    }
  }
}
