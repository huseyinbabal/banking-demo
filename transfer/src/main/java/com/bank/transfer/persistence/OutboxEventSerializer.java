package com.bank.transfer.persistence;

import com.bank.stockorder.events.v1.StockOrderFinished;
import com.bank.transfer.events.v1.TransferFinished;
import com.google.protobuf.Message;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.apicurio.registry.serde.protobuf.ProtobufSerializer;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.flyway.autoconfigure.FlywayConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

/**
 * Olayı Kafka'ya gidecek baytlara çevirir: şema kimliği ve Protobuf mesajı (SPEC-schema-registry
 * 3.2).
 *
 * <p>Şemalar açılışta kaydedilir ve kimlikleri bellekte kalır; registry sonradan kapansa da olay
 * yazılır. Registry kapalıysa ya da şemayı uyumsuz bulursa uygulama açılmaz.
 */
@Component
class OutboxEventSerializer {

  private final ProtobufSerializer<Message> serializer = new ProtobufSerializer<>();

  OutboxEventSerializer(@Value("${schema-registry.url}") String registryUrl) {
    serializer.configure(
        new SerdeConfig(
            Map.of(
                "apicurio.registry.url",
                registryUrl,
                // Vert.x'in iş parçacıkları açılamayan uygulamanın kapanmasını engellerdi.
                "apicurio.registry.http.adapter",
                "JDK",
                "apicurio.registry.auto-register",
                true)),
        false);
    serialize("transfer.events", TransferFinished.getDefaultInstance());
    serialize("stock-order.events", StockOrderFinished.getDefaultInstance());
  }

  byte[] serialize(String topic, Message event) {
    return serializer.serializeData(topic, event);
  }

  @Configuration
  static class BeforeMigrations {

    /**
     * Şemalar migration'lardan önce kaydedilir. Yoksa açılamayan yeni sürüm tabloyu değiştirir,
     * çalışan eski sürüm de artık olay yazamazdı.
     */
    @Bean
    FlywayConfigurationCustomizer registerSchemasFirst(OutboxEventSerializer serializer) {
      return flyway -> {};
    }
  }
}
