-- Minimal STATEFUL Flink SQL job for the CP Flink DR demo (Avro + Schema Registry).
--
-- Reads Avro `events` from Kafka (schema in Schema Registry), keeps a running
-- per-user count + sum (keyed state in RocksDB, captured by every checkpoint),
-- and writes the aggregates back as Avro to an upsert-Kafka topic.
--
-- Avro puts Schema Registry on the CRITICAL DR path: after failover the secondary
-- can only deserialize the mirrored `events` if `events-value` was replicated to
-- its Schema Registry (by Schema Linking) with the SAME schema id. That dependency
-- is the whole point of the schema half of the demo (design weakness W3).
--
-- Plaintext everywhere, so the connector options stay short (no truststores).

CREATE TABLE events (
  `userid` STRING,
  `amount` INT
) WITH (
  'connector' = 'kafka',
  'topic' = 'events',
  'properties.bootstrap.servers' = 'kafka.confluent.svc.cluster.local:9071',
  'properties.group.id' = 'flink-dr-job',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'http://schemaregistry.confluent.svc.cluster.local:8081'
);

CREATE TABLE event_aggregates (
  `userid` STRING,
  `event_count` BIGINT,
  `total_amount` BIGINT,
  PRIMARY KEY (`userid`) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'event-aggregates',
  'properties.bootstrap.servers' = 'kafka.confluent.svc.cluster.local:9071',
  'key.format' = 'json',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = 'http://schemaregistry.confluent.svc.cluster.local:8081'
);

INSERT INTO event_aggregates
SELECT
  userid,
  COUNT(*)     AS event_count,
  SUM(amount)  AS total_amount
FROM events
GROUP BY userid;
