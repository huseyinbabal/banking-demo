-- Olaylar Protobuf olur (SPEC-schema-registry 3.2). Kolon Kafka'ya gidecek baytları taşır; eski
-- satırların JSON metni aynen kalır, notification onu da okur.
ALTER TABLE outbox ALTER COLUMN payload TYPE BYTEA USING convert_to(payload::text, 'UTF8');
