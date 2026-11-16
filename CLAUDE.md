# Orderbus — a Kafka-like message broker

## What this is
A distributed, durable, append-only message broker for a financial brokerage
handling bursty order flow. Built from scratch; no Kafka, no message-broker
libraries, no external consensus system.

Language: C++20. Platform: POSIX (Linux/macOS). Build: CMake + Ninja.
Tests: GoogleTest. No dependencies beyond the standard library, GoogleTest,
and (optionally) a small header-only flags parser.

## Hard requirements (from the client brief)
1. Topics are append-only logs. Records addressed by offset.
2. Multiple producers publish concurrently. Message batching. Idempotency.
3. Consumers read without consuming. Replay from any offset. Long polling.
   Multiple consumers read the same topic without affecting each other.
4. Runs as a cluster of 3+ broker processes. Survives termination of a
   process, and reconciles state when that process comes back.
5. Acknowledged messages survive the termination of a broker.

## Non-goals — do NOT build these
Consumer groups or rebalancing. Consumers manage their own offsets; the
brief only requires non-interference, which falls out of independent offsets.
Transactions / exactly-once. Log compaction. Compression. Changing partition
count at runtime. Rack awareness. Replication throttling. Tiered storage.
Authentication. A web UI. Prometheus/metrics exporters.

If a task seems to require one of these, stop and ask instead of building it.

## Invariants that must never break
I1. A record acknowledged to a producer is readable from some live replica,
    forever, until retention deletes it.
I2. Consumers never see a record above the partition high-water mark.
I3. Within one partition, records for one key appear in send order.
I4. All replicas of a partition agree byte-for-byte on every offset below
    the high-water mark.

The chaos test asserts all four after every scenario. They are the spec.

## Design decisions (settled — do not relitigate)
- Partition count fixed at topic creation. Configurable, never auto-scaled.
- Partitioner: murmur2 over the key, mod partition count. Null key uses
  sticky partitioning. NEVER std::hash — it is not stable across processes.
- Replication is PULL. Followers issue the same Fetch RPC consumers use.
- acks levels 0 / 1 / all. ONE response per produce request; acks decides
  when it is sent. Never two responses.
- "acks=all" means all members of the current ISR, gated by
  min.insync.replicas (default 2 with replication.factor 3).
- ISR membership is time-based lag (replica.lag.time.max.ms), never
  message-count lag.
- High-water mark = min(LEO) across the current ISR.
- Leader election picks only from the ISR. Unclean election is a config
  flag defaulting to false.
- On rejoin, a follower truncates using the LEADER EPOCH, by asking the
  leader for the end offset of its last epoch. NEVER truncate to the
  high-water mark — that is a known data-loss bug.
- Controller is the lowest live broker id, derived from heartbeat
  membership. Metadata persisted to local disk on every broker. No etcd,
  no ZooKeeper, no Raft library.
- Single writer thread per partition. Readers use pread against the page
  cache with no read lock; the writer publishes LEO with a release store
  and readers acquire-load it.
- Do not fsync per record. Durability comes from replication. fsync policy
  is configurable and defaults to OS flush.

## Record batch format (fixed layout, hand-rolled)
Little-endian. The broker patches baseOffset and leaderEpoch in place on
append and must never re-encode the rest.

  int64  baseOffset
  int32  batchLength       (bytes after this field)
  int32  leaderEpoch
  int8   magic             (= 1)
  uint32 crc32c            (over everything after this field)
  int16  attributes
  int32  lastOffsetDelta
  int64  baseTimestamp
  int64  producerId        (-1 if not idempotent)
  int16  producerEpoch     (-1 if not idempotent)
  int32  baseSequence      (-1 if not idempotent)
  int32  recordCount
  [records]

  record: int32 length, int32 offsetDelta, int32 keyLen, key bytes,
          int32 valueLen, value bytes

Max batch size 256 KiB, enforced on the batch not the record. The replica
fetch size must be >= max batch size; validate this relationship at startup
or an oversized batch wedges the partition forever.

## Layout
  src/log/        segments, index, recovery, retention
  src/proto/      framing, request and response types
  src/broker/     server, partition state, replication, controller
  src/client/     producer and consumer libraries
  src/demo/       demo driver and terminal renderer
  tests/          unit and integration tests

## Conventions
- Errors are return codes or std::expected. No exceptions in the IO path.
- Every syscall return value is checked. EINTR is retried.
- No sleeps in tests. Wait on a condition with a timeout.
- Every milestone ships with its acceptance test passing.
- Always go for the simplest, most consice way to implement each step.