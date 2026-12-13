# 0002. Redpanda as the broker; confluent-kafka and Quix Streams as clients

- **Status:** accepted (implemented in phase 3)
- **Date:** 2026-12-13

## Context

The local streaming stack must run on a Windows laptop under Docker, be quick
to start for a demo, and use skills that transfer to production Kafka. Every
Python dependency must ship wheels for Python 3.11-3.13 on Windows and Linux
(checked on 2026-12-13: confluent-kafka 2.16, quixstreams 3.28 and its
RocksDB binding rocksdict 0.3 all do).

## Decision

- **Broker: Redpanda**, single node, with Redpanda Console for inspecting
  topics. It speaks the Kafka protocol, so the code and concepts (topics,
  partitions, keys, consumer groups, offsets) are Kafka's.
- **Producer/consumer client: confluent-kafka**, the librdkafka-based client
  maintained by Confluent.
- **Windowing: Quix Streams**, a Python library for Kafka-native stream
  processing with event-time tumbling and hopping windows and a grace period
  for late events.

## Alternatives considered

- **Apache Kafka (KRaft mode).** The reference implementation, but a JVM
  service with more configuration to get right on a laptop. Because Redpanda
  is protocol-compatible, the client code would move to Kafka unchanged.
- **Redis Streams / NATS JetStream.** Lighter, but they are not Kafka, which is
  the skill this project means to show.
- **kafka-python.** Pure Python and easy to install, but slower and less
  complete than librdkafka (idempotent producer, delivery callbacks).
- **Bytewax.** A capable dataflow engine with a Python API. Quix Streams won
  because it is built around Kafka topics and consumer groups, which is
  exactly the model this project demonstrates, and keeps state in local
  RocksDB without extra services.
- **Apache Flink / PyFlink.** The industry heavyweight, but a JVM cluster is
  out of proportion for two small feeds and hard to run on a laptop.
- **Hand-written windows in the consumer.** Rejected: re-implementing state,
  watermarks and grace periods is where streaming bugs live.

## Consequences

- `make stream` needs Docker Desktop on Windows; everything else (tests, the
  micro-batch) runs without Docker.
- CI runs the integration test against a Redpanda service container on Linux
  only, since GitHub's Windows runners cannot run Linux containers.
