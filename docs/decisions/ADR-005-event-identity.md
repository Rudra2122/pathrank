# ADR-005: Position-based event ids and two-level dedup

**Problem.** Kafka offsets change when a producer restarts, so offset-level duplicate checks miss logical duplicates. Payload hashes merge legitimate identical events (OLX has many same-second repeated clicks).

**Alternatives.** A hash of user+item+event+ts (wrong: it merges real events); a UUID per send (wrong: a new id on every replay); exactly-once Kafka transactions (they cover produce→consume, not replays of the source file).

**Decision.** `event_id = sha256(file)[:16]:row_index`, computed identically in Java and Python. Dedup happens in the sink (within the batch, plus an anti-join against committed bronze in an event-time horizon) and in the windowed queries (`dropDuplicatesWithinWatermark`).

**Evidence.** The Java/Python byte-parity test; replay and duplicate tests.

**Disadvantages.** The cross-batch anti-join reads the committed bronze that overlaps the horizon, and its cost grows with the horizon. In the container benchmark it dominated batch write time. Duplicates older than the horizon are found by reconciliation, not at ingest. The id is tied to the replay file; a live source would need its own stable id (for example a client-generated event uuid that is persisted before the first send).

**When I'd change it.** For a live source: a client-side id plus a keyed state store (RocksDB) with TTL instead of an anti-join.
