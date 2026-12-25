-- Olayı doğuran isteğin izi (SPEC 18.3.1). Debezium bunu Kafka mesajının başlığına yazar.
-- Bu göçten önceki ve izlenmeyen işlerin satırlarında boştur.
ALTER TABLE outbox ADD COLUMN traceparent VARCHAR(55);
