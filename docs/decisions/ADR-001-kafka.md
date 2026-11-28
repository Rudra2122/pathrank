# ADR-001: Kafka as the event log

**Problem.** Replay 65.5M OLX events as a stream, with per-user ordering, replay from any offset, and a durable buffer when the consumer is slower than the producer.

**Alternatives.** Kinesis or Pub/Sub (managed, but no local reproduction and different semantics); Redpanda (Kafka API, simpler ops, less ecosystem); RabbitMQ (no offset replay); writing files to a directory (no backpressure buffer, no partitions).

**Decision.** Kafka 3.9 in KRaft mode, keyed by user_id, idempotent producer with acks=all. Locally: 1 broker (the dev profile, no redundancy). Cluster profile: 3 brokers, RF 3, min.insync.replicas 2, unclean leader election off.

**Evidence.** Producer: 1.49M events/s acked on the M3 (README). Replay and offset coverage are verified by the reconciliation tests.

**Disadvantages.** Operational weight (JVM, disks, retention tuning). With 1 broker, `acks=all` gives no broker-failure redundancy; that only exists in the cluster profile, and its failover test has not been run yet.

**When I'd change it.** A managed service when deploying for real; Redpanda if ops cost matters more than ecosystem.
