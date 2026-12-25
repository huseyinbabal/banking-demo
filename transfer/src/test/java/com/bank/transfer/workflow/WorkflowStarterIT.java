package com.bank.transfer.workflow;

import static com.bank.transfer.workflow.FakeParticipants.CAPTURE;
import static com.bank.transfer.workflow.FakeParticipants.FRAUD_CHECK;
import static com.bank.transfer.workflow.FakeParticipants.HOLD;
import static com.bank.transfer.workflow.FakeParticipants.ORDER;
import static com.bank.transfer.workflow.FakeParticipants.PAYMENT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.bank.transfer.SchemaRegistryContainer;
import com.bank.transfer.TransferApplication;
import com.bank.transfer.TransferClient;
import io.temporal.client.WorkflowClient;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Havale kaydı ile workflow ayrı sistemlerdedir (SPEC-temporal 3.2). Temporal ya da uygulama arada
 * kapansa da her havale tam bir kez yürütülmelidir. Uygulamayı ve Temporal'ı testler açıp kapatır.
 */
class WorkflowStarterIT {

  private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine");
  private static final SchemaRegistryContainer REGISTRY = new SchemaRegistryContainer();
  private static final FakeParticipants PARTICIPANTS = new FakeParticipants();

  private static JdbcClient jdbc;

  private final List<ConfigurableApplicationContext> applications = new ArrayList<>();
  private int temporalPort;
  private GenericContainer<?> temporal;

  @BeforeAll
  static void startDatabase() {
    POSTGRES.start();
    REGISTRY.start();
    jdbc =
        JdbcClient.create(
            new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
  }

  @AfterAll
  static void stopSharedServers() {
    PARTICIPANTS.shutdown();
    POSTGRES.stop();
    REGISTRY.stop();
  }

  @BeforeEach
  void setUp() {
    PARTICIPANTS.reset();
    temporalPort = freePort();
    temporal =
        new GenericContainer<>("temporalio/temporal:1.11.0")
            .withCommand("server", "start-dev", "--ip", "0.0.0.0", "--headless")
            .withExposedPorts(7233)
            .waitingFor(Wait.forSuccessfulCommand("temporal operator cluster health"));
    temporal.setPortBindings(List.of(temporalPort + ":7233"));
  }

  @AfterEach
  void stopApplications() {
    applications.forEach(ConfigurableApplicationContext::close);
    temporal.stop();
    jdbc.sql("DELETE FROM transfer").update();
    jdbc.sql("DELETE FROM stock_order").update();
  }

  @Test
  void ac39_transferAcceptedWhileTemporalIsDownCompletesOnceItIsUp() {
    var transfers = clientOf(startApplication());

    var id = createWithinFiveSeconds(transfers);

    assertThat(transfers.get(id.toString()).json("/status")).isEqualTo("PENDING");
    temporal.start();
    awaitCompleted(id);
    assertEachStepRanOnce(id);
  }

  @Test
  void ac39_stockOrderAcceptedWhileTemporalIsDownCompletesOnceItIsUp() {
    var orders = clientOf(startApplication());

    var response =
        orders.createStockOrder(
            UUID.randomUUID().toString(), "TR060006200000000000001001", "THYAO", 2, "100.00");

    assertThat(response.status()).isEqualTo(202);
    var id = UUID.fromString(response.json("/orderId"));
    assertThat(orders.getStockOrder(id.toString()).json("/status")).isEqualTo("PENDING");

    temporal.start();

    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> orders.getStockOrder(id.toString()).json("/status").equals("COMPLETED"));
    assertThat(PARTICIPANTS.callsFor(id)).containsExactly(HOLD, ORDER, CAPTURE);
  }

  /** Bağlantı kabul edilir ama cevap gelmez; reddedilen bağlantıdan daha uzun bekletir. */
  @Test
  void ac39_transferIsAcceptedWhileTemporalDoesNotAnswer() {
    temporal.start();
    var transfers = clientOf(startApplication());
    awaitCompleted(createWithinFiveSeconds(transfers));
    var docker = DockerClientFactory.instance().client();

    docker.pauseContainerCmd(temporal.getContainerId()).exec();
    UUID id;
    try {
      id = createWithinFiveSeconds(transfers);
      assertThat(transfers.get(id.toString()).json("/status")).isEqualTo("PENDING");
    } finally {
      docker.unpauseContainerCmd(temporal.getContainerId()).exec();
    }

    awaitCompleted(id);
    assertEachStepRanOnce(id);
  }

  @Test
  void ac40_transferSavedJustBeforeACrashIsCompletedAfterRestart() {
    temporal.start();
    startApplication().close();
    var id = saveWithoutStarting();

    startApplication();

    awaitCompleted(id);
    assertEachStepRanOnce(id);
  }

  /** Uygulama workflow'u başlatıp bunu yazamadan ölmüş, workflow bu arada bitmiştir. */
  @Test
  void ac40_finishedTransferIsNotRunAgain() {
    temporal.start();
    var application = startApplication();
    var id = createWithinFiveSeconds(clientOf(application));
    awaitCompleted(id);
    var firstRun = runId(application, id);

    jdbc.sql("UPDATE transfer SET workflow_started = false").update();

    awaitWorkflowStarted(id);
    assertThat(runId(application, id)).isEqualTo(firstRun);
    assertEachStepRanOnce(id);
  }

  @Test
  void twoInstancesRunEachTransferOnce() {
    temporal.start();
    startApplication();
    startApplication();

    var ids = Stream.generate(WorkflowStarterIT::saveWithoutStarting).limit(20).toList();

    ids.forEach(this::awaitCompleted);
    ids.forEach(this::awaitWorkflowStarted);
    ids.forEach(this::assertEachStepRanOnce);
  }

  private ConfigurableApplicationContext startApplication() {
    var arguments = new ArrayList<String>();
    PARTICIPANTS.register((name, value) -> arguments.add("--" + name + "=" + value.get()));
    arguments.add("--server.port=0");
    arguments.add("--spring.datasource.url=" + POSTGRES.getJdbcUrl());
    arguments.add("--spring.datasource.username=" + POSTGRES.getUsername());
    arguments.add("--spring.datasource.password=" + POSTGRES.getPassword());
    arguments.add("--schema-registry.url=" + REGISTRY.url());
    arguments.add("--spring.temporal.connection.target=localhost:" + temporalPort);
    var application =
        SpringApplication.run(TransferApplication.class, arguments.toArray(String[]::new));
    applications.add(application);
    return application;
  }

  /**
   * Adres Temporal açılmadan önce bilinmelidir. İşletim sisteminin verdiği port ({@code 0}) olmaz;
   * o aralıktan giden bağlantılara da port dağıtılır ve arada kapılabilir.
   */
  private static int freePort() {
    return ThreadLocalRandom.current()
        .ints(20_000, 30_000)
        .limit(100)
        .filter(WorkflowStarterIT::isFree)
        .findFirst()
        .orElseThrow();
  }

  private static boolean isFree(int port) {
    try (var socket = new ServerSocket(port)) {
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  private static TransferClient clientOf(ConfigurableApplicationContext application) {
    return new TransferClient(
        application.getEnvironment().getRequiredProperty("local.server.port", Integer.class));
  }

  private static UUID createWithinFiveSeconds(TransferClient transfers) {
    var startedAt = System.nanoTime();
    var response =
        transfers.create(
            UUID.randomUUID().toString(),
            "TR060006200000000000001001",
            "TR540006400000000000002001",
            "100.00");
    assertThat(Duration.ofNanos(System.nanoTime() - startedAt)).isLessThan(Duration.ofSeconds(5));
    assertThat(response.status()).isEqualTo(202);
    return UUID.fromString(response.json("/transferId"));
  }

  private static UUID saveWithoutStarting() {
    var id = UUID.randomUUID();
    jdbc.sql(
            """
            INSERT INTO transfer (id, idempotency_key, sender_iban, receiver_iban, amount, status)
            VALUES (:id, :key, 'TR060006200000000000001001', 'TR540006400000000000002001', 100,
                    'PENDING')
            """)
        .param("id", id)
        .param("key", id.toString())
        .update();
    return id;
  }

  private void awaitCompleted(UUID id) {
    awaitTrue("status = 'COMPLETED'", id);
  }

  private void awaitWorkflowStarted(UUID id) {
    awaitTrue("workflow_started", id);
  }

  private static void awaitTrue(String condition, UUID id) {
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() ->
            jdbc.sql("SELECT " + condition + " FROM transfer WHERE id = :id")
                .param("id", id)
                .query(Boolean.class)
                .single());
  }

  private void assertEachStepRanOnce(UUID id) {
    assertThat(PARTICIPANTS.callsFor(id)).containsExactly(FRAUD_CHECK, HOLD, PAYMENT, CAPTURE);
  }

  private static String runId(ConfigurableApplicationContext application, UUID id) {
    return application
        .getBean(WorkflowClient.class)
        .newUntypedWorkflowStub("transfer-" + id)
        .describe()
        .getExecution()
        .getRunId();
  }
}
