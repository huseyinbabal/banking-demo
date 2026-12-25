package com.bank.notification.messaging;

import com.google.protobuf.Message;
import com.google.protobuf.ProtocolMessageEnum;
import com.google.protobuf.Timestamp;
import com.microsoft.kiota.ApiException;
import io.apicurio.registry.resolver.strategy.ArtifactReference;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaDeserializer;
import jakarta.annotation.PreDestroy;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Şeması Schema Registry'de duran Protobuf mesajları çözer (SPEC-schema-registry 3.4). Mesaj {@code
 * 0x00} ve dört baytlık şema kimliğiyle başlar.
 */
@Component
class ProtobufEventReader {

  private static final int HEADER_LENGTH = 1 + Integer.BYTES;
  private static final int NOT_FOUND = 404;

  private final String registryUrl;
  private final Map<Class<?>, ProtobufKafkaDeserializer<?>> deserializers =
      new ConcurrentHashMap<>();
  private final Set<LoadedSchema> loadedSchemas = ConcurrentHashMap.newKeySet();

  /** Her tipin deserializer'ı şemaları kendi belleğinde tutar. */
  private record LoadedSchema(Class<?> type, int id) {}

  ProtobufEventReader(@Value("${schema-registry.url}") String registryUrl) {
    this.registryUrl = registryUrl;
  }

  static boolean isProtobuf(byte[] message) {
    return message.length > 0 && message[0] == 0;
  }

  /**
   * Registry'ye ulaşılamazsa hatası olduğu gibi çıkar, olay yeniden denenir. Şeması bilinen bir
   * mesaj yine de çözülemiyorsa bozuktur.
   */
  <P extends Message> P read(String topic, byte[] message, Class<P> type) {
    if (message.length < HEADER_LENGTH) {
      throw new InvalidEventException("Mesaj yarım");
    }
    var deserializer = deserializerOf(type);
    var schema = new LoadedSchema(type, ByteBuffer.wrap(message, 1, Integer.BYTES).getInt());
    requireSchema(deserializer, schema);
    try {
      return type.cast(deserializer.deserialize(topic, message));
    } catch (RuntimeException e) {
      // Kütüphanenin metni mesajdaki değerleri içerebilir; loga yazılmaz.
      throw new InvalidEventException("Protobuf mesajı okunamadı");
    }
  }

  /** Deserializer şemayı bir kez alır ve hep bellekten kullanır; kimliğin içeriği değişmez. */
  private void requireSchema(ProtobufKafkaDeserializer<?> deserializer, LoadedSchema schema) {
    if (loadedSchemas.contains(schema)) {
      return;
    }
    try {
      deserializer
          .getSchemaResolver()
          .resolveSchemaByArtifactReference(
              ArtifactReference.builder().contentId((long) schema.id()).build());
    } catch (RuntimeException e) {
      if (isNotFound(e)) {
        throw new InvalidEventException("Şema kimliği bilinmiyor: " + schema.id());
      }
      throw e;
    }
    loadedSchemas.add(schema);
  }

  private static boolean isNotFound(Throwable e) {
    for (var cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof ApiException api) {
        return api.getResponseStatusCode() == NOT_FOUND;
      }
    }
    return false;
  }

  private ProtobufKafkaDeserializer<?> deserializerOf(Class<? extends Message> type) {
    return deserializers.computeIfAbsent(
        type,
        t -> {
          var deserializer = new ProtobufKafkaDeserializer<>();
          deserializer.configure(
              Map.of(
                  "apicurio.registry.url",
                  registryUrl,
                  "apicurio.registry.deserializer.value.return-class",
                  t.getName()),
              false);
          return deserializer;
        });
  }

  @PreDestroy
  void close() {
    deserializers.values().forEach(ProtobufKafkaDeserializer::close);
  }

  /** {@link UUID#fromString} kısaltılmış kimliği de kabul eder; sözleşme etmez. */
  static UUID uuid(String text) {
    var id = UUID.fromString(text);
    if (!id.toString().equalsIgnoreCase(text)) {
      throw new IllegalArgumentException("Geçersiz kimlik");
    }
    return id;
  }

  /** Sıfır numaralı değer "verilmedi" demektir ve {@code null} olur. */
  static <E extends Enum<E>> E named(Class<E> type, ProtocolMessageEnum value) {
    return value.getNumber() == 0 ? null : Enum.valueOf(type, ((Enum<?>) value).name());
  }

  static Instant instant(Timestamp time) {
    return Instant.ofEpochSecond(time.getSeconds(), time.getNanos());
  }
}
