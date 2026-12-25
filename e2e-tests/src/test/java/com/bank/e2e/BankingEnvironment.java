package com.bank.e2e;

import static org.awaitility.Awaitility.await;

import com.github.dockerjava.api.DockerClient;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.output.OutputFrame;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.json.JsonMapper;

/**
 * Altı gerçek servis, altı veritabanı, Temporal, Kafka, Debezium ve Schema Registry; hepsi ayrı
 * konteynerde ve rastgele portlarda. {@code transfer} ve {@code account} Compose'daki gibi üçer
 * örnektir. Testler tek ortamı paylaşır, her test kendi hesabını açar.
 */
final class BankingEnvironment {

  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private static final String REGISTRY_URL = "http://registry:8080/apis/registry/v3";
  private static final AtomicInteger ACCOUNT_NUMBERS = new AtomicInteger(5000);
  private static final AtomicInteger SYMBOL_NUMBERS = new AtomicInteger(100);
  // Ortam açılırken yukarıdaki alanları kullanır; en sonda durmalıdır.
  private static final BankingEnvironment SHARED = new BankingEnvironment();

  private final Network network = Network.newNetwork();
  private final GenericContainer<?> temporal =
      new GenericContainer<>("temporalio/temporal:1.11.0")
          .withNetwork(network)
          .withNetworkAliases("temporal")
          // Veri dosyada: durdurulup başlatılınca süren havaleler kaybolmaz.
          .withCommand(
              "server",
              "start-dev",
              "--ip",
              "0.0.0.0",
              "--headless",
              "--db-filename",
              "/home/temporal/temporal.db")
          .waitingFor(Wait.forSuccessfulCommand("temporal operator cluster health"));

  final Kafka kafka = new Kafka();
  private final GenericContainer<?> debezium =
      new GenericContainer<>("quay.io/debezium/connect:3.8.0.Final")
          .withNetwork(network)
          .withEnv("BOOTSTRAP_SERVERS", "kafka:9092")
          .withEnv("GROUP_ID", "debezium")
          .withEnv("CONFIG_STORAGE_TOPIC", "debezium-configs")
          .withEnv("OFFSET_STORAGE_TOPIC", "debezium-offsets")
          .withEnv("STATUS_STORAGE_TOPIC", "debezium-status")
          .withEnv("CONNECT_PLUGIN_DISCOVERY", "SERVICE_LOAD")
          .withCopyFileToContainer(
              MountableFile.forHostPath("../debezium/transfer-outbox.json"), "/connector.json")
          .dependsOn(kafka.container)
          .waitingFor(
              Wait.forSuccessfulCommand("curl -sf localhost:8083/connectors")
                  .withStartupTimeout(Duration.ofMinutes(3)));

  private final GenericContainer<?> registry =
      new GenericContainer<>("quay.io/apicurio/apicurio-registry:3.4.0")
          .withNetwork(network)
          .withNetworkAliases("registry")
          .withEnv("APICURIO_RULES_GLOBAL_COMPATIBILITY", "BACKWARD")
          .withExposedPorts(8080)
          .waitingFor(Wait.forHttp("/apis/registry/v3/system/info"));

  final Service account = new Service("account", 8182, 3);
  final Service fraud = new Service("fraud", 8282, 1);
  final Service fastGateway = new Service("fast-gateway", 8382, 1);
  final Service stock = new Service("stock", 8582, 1);
  final Service notification = new Service("notification", 8482, 1);
  final Service transfer = new Service("transfer", 8082, 3);

  /** Connector kurulmadan önce tamamlanmış havale (AC-59). */
  final String transferBeforeConnector;

  private BankingEnvironment() {
    transfer.database.setCommand(
        "postgres",
        "-c",
        "fsync=off",
        "-c",
        "wal_level=logical",
        "-c",
        "max_slot_wal_keep_size=1GB");
    for (var instance : transfer.instances) {
      instance
          .dependsOn(temporal, registry)
          .withEnv("SCHEMA_REGISTRY_URL", REGISTRY_URL)
          .withEnv("SPRING_TEMPORAL_CONNECTION_TARGET", "temporal:7233")
          .withEnv("SPRING_GRPC_CLIENT_CHANNEL_ACCOUNT_TARGET", "dns:///account:9182")
          .withEnv("SPRING_GRPC_CLIENT_CHANNEL_FRAUD_TARGET", "dns:///fraud:9282")
          .withEnv("SPRING_GRPC_CLIENT_CHANNEL_FASTGATEWAY_TARGET", "dns:///fast-gateway:9382")
          .withEnv("SPRING_GRPC_CLIENT_CHANNEL_STOCK_TARGET", "dns:///stock:9582");
    }
    for (var instance : notification.instances) {
      instance
          .dependsOn(kafka.container, registry)
          .withEnv("SCHEMA_REGISTRY_URL", REGISTRY_URL)
          .withEnv("SPRING_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
    }
    // Örnekler birbirini beklemez: boş veritabanında migration'ları aynı anda çalıştırmak isterler.
    Startables.deepStart(
            Stream.concat(
                services().stream().flatMap(service -> service.instances.stream()),
                Stream.of(debezium)))
        .join();
    transferBeforeConnector = completeTransfer();
    installConnector();
  }

  private List<Service> services() {
    return List.of(account, fraud, fastGateway, stock, notification, transfer);
  }

  static BankingEnvironment shared() {
    return SHARED;
  }

  /**
   * @return verilen bakiyeyle açılmış yeni hesabın IBAN'ı
   */
  String openAccount(String balance) {
    var iban = iban("0006200000%012d".formatted(ACCOUNT_NUMBERS.getAndIncrement()));
    account.execute(
        "INSERT INTO account (iban, balance) VALUES ('%s', %s)".formatted(iban, balance));
    return iban;
  }

  /**
   * Hesabın satırını kilitler, {@code requests} çalışır ve {@code waiting} işlem kilitte beklemeye
   * başlayınca hepsini birden bırakır. İstekler kendi hallerine bırakılırsa {@code account}'a
   * birbirinden milisaniyeler sonra ulaşır ve gerçekte yarışmazlar.
   */
  void releaseTogether(String iban, int waiting, Callable<?> requests) throws Exception {
    try (var connection = account.database.createConnection("");
        var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      statement.execute("SELECT 1 FROM account WHERE iban = '" + iban + "' FOR UPDATE");
      requests.call();
      await()
          .pollInterval(Duration.ofMillis(10))
          .atMost(Duration.ofSeconds(10))
          .until(() ->
              account.query("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock'").size()
                  >= waiting);
      connection.rollback();
    }
  }

  /**
   * @param behavior karşı bankanın bu alıcıya vereceği cevap, {@code contracts/fast-gateway.yaml}
   * @return karşı bankadaki yeni alıcının IBAN'ı
   */
  String receiverThat(String behavior) {
    var iban = iban("0006400000%012d".formatted(ACCOUNT_NUMBERS.getAndIncrement()));
    setBehavior(iban, behavior);
    return iban;
  }

  void setBehavior(String receiver, String behavior) {
    var response = fastGateway.put("/simulator/behaviors/" + receiver, behavior);
    if (response.status() != 204) {
      throw new AssertionError(response);
    }
  }

  /**
   * @param behavior hisse servisinin bu hisseye vereceği cevap, {@code contracts/stock.yaml}
   * @return yalnızca bu testin kullandığı hisse kodu
   */
  String symbolThat(String behavior) {
    var symbol = "TST" + SYMBOL_NUMBERS.getAndIncrement();
    var response = stock.put("/simulator/behaviors/" + symbol, behavior);
    if (response.status() != 204) {
      throw new AssertionError(response);
    }
    return symbol;
  }

  void stopTemporal() {
    stop(temporal);
  }

  void stopKafka() {
    stop(kafka.container);
  }

  void stopDebezium() {
    stop(debezium);
  }

  /** Testin durdurduğu ne varsa, verisi ve portu değişmeden açar. */
  void startStopped() {
    for (var container : List.of(temporal, kafka.container, debezium)) {
      startIfStopped(container);
    }
    for (var service : services()) {
      var started = service.instances.stream().filter(BankingEnvironment::startIfStopped).toList();
      for (var instance : started) {
        await()
            .atMost(Duration.ofSeconds(90))
            .ignoreExceptionsMatching(e -> true)
            .until(() -> service.isHealthy(instance));
      }
    }
  }

  private static void stop(GenericContainer<?> container) {
    docker().stopContainerCmd(container.getContainerId()).exec();
  }

  private static boolean startIfStopped(GenericContainer<?> container) {
    if (container.getCurrentContainerInfo().getState().getRunning()) {
      return false;
    }
    docker().startContainerCmd(container.getContainerId()).exec();
    return true;
  }

  private static DockerClient docker() {
    return DockerClientFactory.instance().client();
  }

  private String completeTransfer() {
    var id =
        transfer
            .createTransfer(
                UUID.randomUUID().toString(),
                openAccount("1000.00"),
                "TR540006400000000000002001",
                "100.00")
            .json("/transferId");
    // Ortam sınıf yüklenirken açılır; başka bir iş parçacığı yüklemenin bitmesini beklerdi.
    await()
        .pollInSameThread()
        .atMost(Duration.ofSeconds(15))
        .until(() -> transfer.get("/transfers/" + id).json("/status").equals("COMPLETED"));
    return id;
  }

  private void installConnector() {
    run(
        debezium,
        "curl -sS --fail-with-body -X PUT -H 'Content-Type: application/json'"
            + " --data-binary @/connector.json"
            + " localhost:8083/connectors/transfer-outbox/config");
  }

  private static String run(GenericContainer<?> container, String command) {
    try {
      var result = container.execInContainer("sh", "-c", command);
      if (result.getExitCode() != 0) {
        throw new AssertionError(command + "\n" + result.getStdout() + result.getStderr());
      }
      return result.getStdout();
    } catch (IOException e) {
      throw new AssertionError(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  /** Türkiye IBAN'ının kontrol basamakları: "TR00" sona, harfler sayıya (T=29, R=27) çevrilir. */
  private static String iban(String accountPart) {
    var remainder = new BigInteger(accountPart + "292700").mod(BigInteger.valueOf(97)).intValue();
    return "TR%02d%s".formatted(98 - remainder, accountPart);
  }

  /** Komutlar konteynerin içinde çalışır; broker'ın bu makineye port açması gerekmez. */
  final class Kafka {

    private static final String BIN = "/opt/kafka/bin/";

    private final GenericContainer<?> container =
        new GenericContainer<>("apache/kafka:4.4.0")
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withEnv(
                Map.ofEntries(
                    Map.entry("KAFKA_NODE_ID", "1"),
                    Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                    Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093"),
                    Map.entry("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093"),
                    Map.entry("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://kafka:9092"),
                    Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                    Map.entry(
                        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                        "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"),
                    Map.entry("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
                    Map.entry("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")))
            .waitingFor(
                Wait.forSuccessfulCommand(
                    BIN + "kafka-topics.sh --bootstrap-server localhost:9092 --list"));

    /**
     * Topic'teki bütün olaylar; son olaydan sonra 5 sn yenisi gelmeyince döner. Mesajın yazı
     * olmayan baytları {@code \x0A} gibi görünür, yoksa satır sonu sanılırlardı.
     */
    List<Event> events(String topic) {
      var output =
          run(
              container,
              BIN
                  + "kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "
                  + topic
                  + " --from-beginning --timeout-ms 5000"
                  + " --formatter-property print.headers=true"
                  + " --formatter-property print.key=true"
                  + " --formatter-property value.deserializer="
                  + "org.apache.kafka.common.serialization.BytesDeserializer 2>/dev/null");
      return output.lines().map(Event::parse).toList();
    }

    String describe(String topic) {
      return run(
          container,
          BIN + "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic " + topic);
    }
  }

  record Event(List<String> headers, String key, String value) {

    private static Event parse(String line) {
      var parts = line.split("\t", 3);
      return new Event(List.of(parts[0].split(",")), parts[1], parts[2]);
    }
  }

  private GenericContainer<?> application(String name, int port, String logName) {
    var application =
        new GenericContainer<>("eclipse-temurin:25-jre-alpine")
            .withNetwork(network)
            .withNetworkAliases(name)
            .withCopyFileToContainer(MountableFile.forHostPath(jarOf(name)), "/app.jar")
            .withCommand("java", "-jar", "/app.jar")
            .withEnv("SPRING_DATASOURCE_URL", "jdbc:postgresql://" + name + "-db:5432/" + name)
            .withEnv("SPRING_DATASOURCE_USERNAME", name)
            .withEnv("SPRING_DATASOURCE_PASSWORD", name)
            .withExposedPorts(port)
            .withLogConsumer(writeTo(Path.of("target", logName + ".log")))
            .waitingFor(Wait.forHttp("/actuator/health").withStartupTimeout(Duration.ofMinutes(3)));
    publishOnFreePort(application, port);
    return application;
  }

  /**
   * Bir servisin aynı DNS adını paylaşan örnekleri ve yalnızca bu servisin kullandığı veritabanı.
   * İstekler örneklere sırayla gider.
   */
  final class Service {

    private final int port;
    private final PostgreSQLContainer database;
    private final List<GenericContainer<?>> instances;
    private final AtomicInteger requests = new AtomicInteger();

    private Service(String name, int port, int instanceCount) {
      this.port = port;
      this.database =
          new PostgreSQLContainer("postgres:18-alpine")
              .withNetwork(network)
              .withNetworkAliases(name + "-db")
              .withDatabaseName(name)
              .withUsername(name)
              .withPassword(name);
      this.instances =
          IntStream.rangeClosed(1, instanceCount)
              .<GenericContainer<?>>mapToObj(
                  number -> application(name, port, name + "-" + number).dependsOn(database))
              .toList();
      publishOnFreePort(database, PostgreSQLContainer.POSTGRESQL_PORT);
    }

    Response get(String path) {
      return exchange(HttpRequest.newBuilder(uri(path)).build());
    }

    /** Bütün örnekler kapanır. */
    void stop() {
      instances.forEach(BankingEnvironment::stop);
    }

    /** {@code SIGKILL}: bütün örnekler o anda ölür. */
    void kill() {
      instances.forEach(instance -> docker().killContainerCmd(instance.getContainerId()).exec());
    }

    /** {@code SIGKILL}, yalnızca bir örneğe; ötekiler çalışmayı sürdürür. */
    void killOneInstance() {
      docker().killContainerCmd(instances.getFirst().getContainerId()).exec();
    }

    private boolean isHealthy(GenericContainer<?> instance) {
      return exchange(HttpRequest.newBuilder(uri(instance, "/actuator/health")).build()).status()
          == 200;
    }

    long countInLog(String text) {
      return logs().lines().filter(line -> line.contains(text)).count();
    }

    String logs() {
      return String.join("\n", logsOfInstances());
    }

    List<String> logsOfInstances() {
      return instances.stream().map(GenericContainer::getLogs).toList();
    }

    private Response put(String path, String body) {
      return exchange(
          HttpRequest.newBuilder(uri(path))
              .header("Content-Type", "application/json")
              .PUT(BodyPublishers.ofString(body))
              .build());
    }

    Response createTransfer(String key, String sender, String receiver, String amount) {
      return exchange(
          HttpRequest.newBuilder(uri("/transfers"))
              .header("Content-Type", "application/json")
              .header("Idempotency-Key", key)
              .POST(
                  BodyPublishers.ofString(
                      "{\"senderIban\":\"%s\",\"receiverIban\":\"%s\",\"amount\":\"%s\"}"
                          .formatted(sender, receiver, amount)))
              .build());
    }

    Response createStockOrder(
        String key, String sender, String symbol, int quantity, String price) {
      return exchange(
          HttpRequest.newBuilder(uri("/stock-orders"))
              .header("Content-Type", "application/json")
              .header("Idempotency-Key", key)
              .POST(
                  BodyPublishers.ofString(
                      "{\"senderIban\":\"%s\",\"symbol\":\"%s\",\"quantity\":%d,\"price\":\"%s\"}"
                          .formatted(sender, symbol, quantity, price)))
              .build());
    }

    /** Sorgunun ilk sütunu. */
    List<String> query(String sql) {
      try (var connection = database.createConnection("");
          var rows = connection.createStatement().executeQuery(sql)) {
        var values = new ArrayList<String>();
        while (rows.next()) {
          values.add(rows.getString(1));
        }
        return values;
      } catch (SQLException e) {
        throw new AssertionError(e);
      }
    }

    void execute(String sql) {
      try (var connection = database.createConnection("");
          var statement = connection.createStatement()) {
        statement.executeUpdate(sql);
      } catch (SQLException e) {
        throw new AssertionError(e);
      }
    }

    private URI uri(String path) {
      return uri(instances.get(requests.getAndIncrement() % instances.size()), path);
    }

    private URI uri(GenericContainer<?> instance, String path) {
      return URI.create(
          "http://%s:%d%s".formatted(instance.getHost(), instance.getMappedPort(port), path));
    }
  }

  /**
   * Docker'ın rastgele seçtiği port, bu makinede yalnızca 127.0.0.1'i dinleyen başka bir programda
   * olabilir; o zaman testler konteyner yerine o programa bağlanır. Port bu yüzden burada seçilir.
   */
  private static void publishOnFreePort(GenericContainer<?> container, int port) {
    try (var free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      container.setPortBindings(List.of("127.0.0.1:%d:%d".formatted(free.getLocalPort(), port)));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Konteynerler testten sonra silinir; düşen testin logları dosyada kalır. */
  private static Consumer<OutputFrame> writeTo(Path file) {
    try {
      var log = Files.newOutputStream(file);
      return frame -> {
        try {
          if (frame.getBytes() != null) {
            log.write(frame.getBytes());
          }
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      };
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Path jarOf(String service) {
    var target = Path.of("..", service, "target");
    try (var jars = Files.newDirectoryStream(target, service + "-*.jar")) {
      return jars.iterator().next();
    } catch (IOException | RuntimeException e) {
      throw new IllegalStateException(
          service + " jar'ı yok; ./mvnw -pl e2e-tests -am verify ile çalıştırın", e);
    }
  }

  private static Response exchange(HttpRequest request) {
    try {
      var response = HTTP.send(request, BodyHandlers.ofString());
      return new Response(response.statusCode(), response.body());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  record Response(int status, String body) {
    String json(String pointer) {
      return JsonMapper.shared().readTree(body).at(pointer).asString();
    }
  }
}
