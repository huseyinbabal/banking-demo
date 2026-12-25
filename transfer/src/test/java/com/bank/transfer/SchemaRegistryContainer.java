package com.bank.transfer;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** Boş, kümedeki gibi uyumsuz şemayı reddeden Schema Registry. */
public final class SchemaRegistryContainer extends GenericContainer<SchemaRegistryContainer> {

  public SchemaRegistryContainer() {
    super("quay.io/apicurio/apicurio-registry:3.4.0");
    withEnv("APICURIO_RULES_GLOBAL_COMPATIBILITY", "BACKWARD");
    withExposedPorts(8080);
    waitingFor(Wait.forHttp("/apis/registry/v3/system/info"));
  }

  public String url() {
    return "http://%s:%d/apis/registry/v3".formatted(getHost(), getMappedPort(8080));
  }
}
