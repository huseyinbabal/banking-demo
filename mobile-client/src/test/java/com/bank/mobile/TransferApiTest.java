package com.bank.mobile;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.cloud.contract.stubrunner.junit.StubRunnerExtension;
import org.springframework.cloud.contract.stubrunner.spring.StubRunnerProperties.StubsMode;

/**
 * Uygulamanın kodunu, kendi sözleşmelerinden üretilen sahte {@code transfer}'e karşı sınar. Aynı
 * sözleşmeleri gerçek serviste {@code transfer}'in {@code *ContractIT} testleri doğrular (SPEC 21).
 */
class TransferApiTest {

  private static final Path CONTRACTS =
      Path.of("..", "contracts", "consumers", "mobile-client").toAbsolutePath().normalize();

  @RegisterExtension
  static final StubRunnerExtension TRANSFER =
      new StubRunnerExtension()
          .downloadStub("com.bank", "transfer")
          .repoRoot("stubs://file://" + CONTRACTS)
          .stubsMode(StubsMode.LOCAL)
          .withGenerateStubs(true);

  private TransferApi api;

  @BeforeEach
  void setUp() {
    api = new TransferApi(URI.create(TRANSFER.findStubUrl("com.bank", "transfer").toString()));
  }

  @Test
  void ac80_transferIsAccepted() {
    var transfer =
        api.createTransfer(
            "mobile-transfer-1",
            "TR060006200000000000001001",
            "TR540006400000000000002001",
            "100.00");

    assertThat(transfer)
        .isEqualTo(
            new Transfer(UUID.fromString("7d0f5c3e-2a4b-4a53-9c1e-0b8f6d1a2c34"), Status.PENDING));
  }
}
