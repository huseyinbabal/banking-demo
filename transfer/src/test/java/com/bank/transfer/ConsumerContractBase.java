package com.bank.transfer;

import io.restassured.RestAssured;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * {@code contracts/consumers/} altındaki sözleşmelerden üretilen {@code *ContractIT} testlerinin
 * üst sınıfı (SPEC 21.3). Workflow çalıştırılmaz.
 */
@SpringBootTest(
    webEnvironment = WebEnvironment.RANDOM_PORT,
    properties = "transfer.worker-enabled=false")
@Import(InfrastructureTestConfiguration.class)
public abstract class ConsumerContractBase {

  @LocalServerPort int port;
  @Autowired JdbcClient jdbc;

  @BeforeEach
  void setUp() {
    RestAssured.port = port;
    jdbc.sql("DELETE FROM transfer").update();
  }
}
