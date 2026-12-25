package com.bank.transfer.workflow;

import static org.awaitility.Awaitility.await;

import com.bank.transfer.SchemaRegistryContainer;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Paketlenmiş uygulamayı ayrı süreçlerde açar; hepsi aynı veritabanını ve aynı Temporal'ı kullanır.
 * Uygulamanın kapanmasını ya da ölmesini sınayan testler içindir: aynı JVM'de kapatılan uygulamadan
 * geriye çalışan iş parçacıkları kalabilir.
 */
final class TransferProcesses {

  private static final Pattern PORT = Pattern.compile("Tomcat started on port (\\d+)");

  private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");
  private final GenericContainer<?> temporal =
      new GenericContainer<>("temporalio/temporal:1.11.0")
          .withCommand("server", "start-dev", "--ip", "0.0.0.0", "--headless")
          .withExposedPorts(7233)
          .waitingFor(Wait.forSuccessfulCommand("temporal operator cluster health"));
  private final SchemaRegistryContainer registry = new SchemaRegistryContainer();
  private final List<Process> processes = new ArrayList<>();
  private final List<String> command = new ArrayList<>();
  private JdbcClient jdbc;

  record Instance(Process process, int port, Path log) {

    void awaitLog(String text) {
      await().atMost(Duration.ofSeconds(60)).until(() -> Files.readString(log).contains(text));
    }
  }

  void startInfrastructure(FakeParticipants participants, String... arguments) throws IOException {
    postgres.start();
    temporal.start();
    registry.start();
    jdbc =
        JdbcClient.create(
            new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));

    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-jar");
    try (var jars = Files.newDirectoryStream(Path.of("target"), "transfer-*.jar")) {
      command.add(jars.iterator().next().toString());
    }
    participants.register((name, value) -> command.add("--" + name + "=" + value.get()));
    command.add("--server.port=0");
    command.add("--spring.datasource.url=" + postgres.getJdbcUrl());
    command.add("--spring.datasource.username=" + postgres.getUsername());
    command.add("--spring.datasource.password=" + postgres.getPassword());
    command.add("--schema-registry.url=" + registry.url());
    command.add("--spring.temporal.connection.target=" + temporalAddress());
    command.addAll(List.of(arguments));
  }

  /**
   * @param name {@code target} altındaki log dosyasının adı
   */
  Instance start(String name) throws IOException {
    var log = Path.of("target", name + ".log");
    var process =
        new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    processes.add(process);
    await()
        .atMost(Duration.ofSeconds(60))
        .until(() -> Files.readString(log).contains("Started TransferApplication"));
    var port = PORT.matcher(Files.readString(log));
    if (!port.find()) {
      throw new IllegalStateException("Port logda bulunamadı: " + log);
    }
    return new Instance(process, Integer.parseInt(port.group(1)), log);
  }

  void stop() {
    processes.forEach(Process::destroyForcibly);
    temporal.stop();
    registry.stop();
    postgres.stop();
  }

  String temporalAddress() {
    return temporal.getHost() + ":" + temporal.getMappedPort(7233);
  }

  /** Havaleyi kaydeder; workflow'unu uygulamanın düzenli görevi başlatır. */
  void save(UUID id) {
    jdbc.sql(
            """
            INSERT INTO transfer (id, idempotency_key, sender_iban, receiver_iban, amount, status)
            VALUES (:id, :key, 'TR060006200000000000001001', 'TR540006400000000000002001', 100,
                    'PENDING')
            """)
        .param("id", id)
        .param("key", id.toString())
        .update();
  }

  /** Bağlantı kapanana kadar havalenin sonucu yazılamaz; yazmaya çalışan bekler. */
  Connection blockOutcomeOf(UUID id) throws SQLException {
    // İşaret de aynı satıra yazılır; kilitlenirse uygulama başka havale başlatamaz.
    await()
        .until(() ->
            jdbc.sql("SELECT workflow_started FROM transfer WHERE id = :id")
                .param("id", id)
                .query(Boolean.class)
                .single());
    var connection = postgres.createConnection("");
    connection.setAutoCommit(false);
    try (var lock = connection.prepareStatement("SELECT 1 FROM transfer WHERE id = ? FOR UPDATE")) {
      lock.setObject(1, id);
      lock.execute();
    }
    return connection;
  }

  boolean isWaitingToWrite() {
    return jdbc.sql("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock')")
        .query(Boolean.class)
        .single();
  }

  /** {@code COMPLETED - 1 olay} gibi: durum, hata kodu, {@code outbox}'taki olay sayısı. */
  String stateOf(UUID id) {
    return jdbc.sql(
            """
            SELECT concat_ws(' ', status, coalesce(failure_code, '-'),
                             (SELECT count(*) FROM outbox WHERE aggregateid = :id::text), 'olay')
            FROM transfer WHERE id = :id
            """)
        .param("id", id)
        .query(String.class)
        .single();
  }
}
