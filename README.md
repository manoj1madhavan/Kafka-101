# Kafka-101

**Author:** [Manoj Madhavan](https://github.com/manoj1madhavan)

Plain Java samples for Apache Kafka, from a first producer and consumer to retry patterns you can use in production. They use only the official `kafka-clients` library, with no framework.

| # | Sample | What it shows | Main class |
|---|---|---|---|
| 1 | Hello world | Send and receive messages | `basic.HelloProducer`, `basic.HelloConsumer` |
| 2 | Multiple consumers | Consumer groups: load sharing and fan-out, rebalancing | `multiconsumer.MultiConsumerDemo` |
| 3 | Retry with a dead-letter queue | Retry in place with exponential backoff, then a DLQ | `retry.BlockingRetryConsumer`, `retry.DlqReprocessor` |
| 4 | Seek-based retry | Retry through offsets: `seek` + `pause`, retry state kept in commit metadata | `seekretry.SeekRetryConsumer` |

All classes are in the `com.kafka101` package.

## Requirements

- Java 17 or later
- Maven 3.9 or later
- Docker, to run Kafka locally

## Start Kafka

This starts a single-node Kafka 4.4 broker in KRaft mode (no ZooKeeper) on `localhost:9092`. It also creates `hello-topic` and `hello-topic.DLQ`, each with 3 partitions.

```bash
docker compose up -d
```

To stop Kafka and delete all its data:

```bash
docker compose down -v
```

To use another broker, set `KAFKA_BOOTSTRAP_SERVERS`, for example `export KAFKA_BOOTSTRAP_SERVERS=broker:9092`.

## Build

```bash
mvn package
```

Each sample runs with `mvn -q compile exec:java -Dexec.mainClass=<class>`, as shown below. The consumers run until you press Ctrl+C, and then shut down cleanly.

---

## 1. Hello world

Start the consumer:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.HelloConsumer
```

Send 5 messages from a second terminal:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.HelloProducer
```

The consumer prints `Received key=key-1 value=Hello World 1 partition=... offset=...` for each message.

**Settings to know**
- **`acks=all`**: the producer waits until all in-sync replicas have the message.
- **`enable.idempotence=true`**: producer retries never write a duplicate.
- **`group.id`**: consumers that share a group ID split the partitions between them.
- **`auto.offset.reset=earliest`**: a new group starts from the beginning of the topic.
- **Auto-commit**: offsets are saved automatically about every 5 seconds. Samples 2-4 turn it off and commit by hand after processing.

## 2. Multiple consumers on one topic

| Pattern | `group.id` | Result |
|---|---|---|
| Load sharing (queue) | The same for each consumer | Each partition goes to one consumer, so each message is processed once by the group |
| Fan-out (pub/sub) | Different for each consumer | Each group gets every message |

`MultiConsumerDemo` starts N consumers in `group-A` (the argument, default 3) and 1 consumer in `group-B`. Each consumer runs on its own thread with its own `KafkaConsumer`, because the consumer is not thread-safe.

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.multiconsumer.MultiConsumerDemo -Dexec.args="3"
```

Send 30 messages from a second terminal. They use 6 keys, `order-0` to `order-5`, which spread evenly with 2 keys per partition:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.SampleDataProducer
```

**What you should see**

```
[groupA-c1] owns [hello-topic-0]
[groupA-c2] owns [hello-topic-1]
[groupA-c3] owns [hello-topic-2]
[groupB-c1] owns [hello-topic-0, hello-topic-1, hello-topic-2]
[groupA-c1] p0 off=0 key=order-2 value=Hello World 2
[groupA-c2] p1 off=0 key=order-1 value=Hello World 1
[groupA-c3] p2 off=0 key=order-4 value=Hello World 4
...
```

- `groupA-c1`, `c2` and `c3` each own one partition and process 10 messages each, so the group processes all 30 messages once.
- `groupB-c1` owns all 3 partitions and processes all 30 messages again on its own.

### More consumers than partitions: `-Dexec.args="4"`

A group can't use more consumers than the topic has partitions. Start 4 group-A consumers on the 3-partition topic:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.multiconsumer.MultiConsumerDemo -Dexec.args="4"
```

Send the messages again from a second terminal:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.SampleDataProducer
```

The output starts like this:

```
[groupA-c1] owns [hello-topic-0]
[groupA-c2] owns [hello-topic-1]
[groupA-c3] owns [hello-topic-2]
[groupA-c4] owns []
[groupB-c1] owns [hello-topic-0, hello-topic-1, hello-topic-2]
```

`groupA-c4` owns no partition, so it prints no messages. `c1`, `c2` and `c3` still process 10 messages each. The 4th consumer isn't wasted, though: it's a **standby** that takes over if another consumer in the group stops.

### Standby takeover: two terminals

Ctrl+C stops every consumer in one program at once, so use two programs in the same group to see the takeover.

In terminal 1, start 3 group-A consumers. They take all 3 partitions:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.multiconsumer.MultiConsumerDemo -Dexec.args="3"
```

In terminal 2, start 1 more group-A consumer. It's the standby:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.multiconsumer.MultiConsumerDemo -Dexec.args="1"
```

Terminal 2 shows `[groupA-c1] owns []`. Send 6 messages from a third terminal. Terminal 1 processes them all:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.SampleDataProducer -Dexec.args="6"
```

Now press **Ctrl+C in terminal 1**. Its consumers give up their partitions:

```
[groupA-c1] revoked  [hello-topic-0]
[groupA-c2] revoked  [hello-topic-1]
[groupA-c3] revoked  [hello-topic-2]
```

A few seconds later, the standby in terminal 2 takes over all 3 partitions:

```
[groupA-c1] owns []
[groupA-c1] owns [hello-topic-0, hello-topic-1, hello-topic-2]
```

Send 6 more messages from terminal 3. Terminal 2 now processes them, starting at `off=2` on each partition, right after the last message terminal 1 committed. No message is skipped or processed twice:

```
[groupA-c1] p1 off=2 key=order-1 value=Hello World 1
[groupA-c1] p0 off=2 key=order-2 value=Hello World 2
[groupA-c1] p2 off=2 key=order-4 value=Hello World 4
```

The offsets in the output depend on how many messages are already in the topic. To start from 0, delete and recreate it with `docker compose down -v` and then `docker compose up -d`.

Each consumer prints its full assignment after every rebalance. With the cooperative assignor, Kafka reports only the partitions added in that rebalance, which is often an empty list even for a busy consumer, so the full assignment is clearer.

### Check positions and lag

To check each group's position and lag:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group group-A
```

**Notes**
- `CooperativeStickyAssignor` moves only the affected partitions during a rebalance, instead of stopping the whole group.
- Messages with the same key always go to the same partition, so their order is kept for that key.
- In production, run each consumer as its own process or pod. Kafka treats processes and threads the same way.

## 3. Retry with a dead-letter queue (DLQ)

```
hello-topic → consumer → process()
                           │ success                           → commit
                           │ retryable error                   → sleep and retry (500ms, 1s, 2s)
                           │ non-retryable, or retries used up → hello-topic.DLQ → commit
                           │ DLQ write fails                   → don't commit; rewind and try again
```

`SampleDataProducer` mixes in failing messages. Every 5th message is `bad` and always fails with `NonRetryableException`. Every 3rd is `flaky` and fails 60% of the time with `RetryableException`. You can change the rate with `-Dflaky.failure.percent=N`.

Start the retrying consumer:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.retry.BlockingRetryConsumer
```

Send the test messages from a second terminal:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.SampleDataProducer
```

See what is in the DLQ and why. The program exits when it reaches the end:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.retry.DlqReprocessor
```

Once the cause is fixed, send the DLQ messages back to their original topic:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.retry.DlqReprocessor -Dexec.args="replay"
```

**What you should see**
- `[ok]` for good messages.
- `[retry]` lines for `flaky` messages, usually followed by `[ok]`. About 13% (0.6⁴) fail all 4 attempts and go to the DLQ.
- `[fail]` and `[dlq]` right away for `bad` messages, with no wasted retries.

Each DLQ message keeps the original key, value and headers, and adds headers describing the failure: `dlq.original.topic`, `dlq.original.partition`, `dlq.original.offset`, `dlq.exception.class`, `dlq.exception.message`, `dlq.attempts` and `dlq.failed.at`.

**Trade-off:** sleeping in the poll loop blocks every partition this consumer owns. The worst-case time for a batch must also stay under `max.poll.interval.ms` (5 minutes by default), or the group removes the consumer. That's why `max.poll.records` is limited to 50. For longer backoffs, use sample 4.

## 4. Seek-based retry with offset handling

Instead of sleeping, the consumer moves its position back to the failed message and pauses only that partition:

```
message at offset 42 fails (retryable)
  ├─ commit offset 42 + metadata "retry;offset=42;attempts=1;retryAt=<time>"
  ├─ seek(partition, 42)   → the message will be fetched again
  ├─ pause(partition)      → no new messages from this partition during the backoff
  └─ keep polling          → other partitions keep flowing; the consumer stays in the group
backoff ends → resume(partition) → offset 42 redelivered → attempt 2
5 attempts reached → DLQ → commit 43 (retry marker cleared)
```

Start the consumer:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.seekretry.SeekRetryConsumer
```

Send the test messages from a second terminal:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.kafka101.basic.SampleDataProducer
```

**What you should see**
- `[retry] hello-topic-1 off=2 attempt 1/5 failed ..., pausing 1000ms`, while the other partitions keep printing `[ok]`.
- `[resume] resumed hello-topic-1`, then another attempt. The pause doubles each time: 1s, 2s, 4s, 8s, up to 60s.
- After 5 failures, the message goes to the DLQ and the partition moves on.

**Check that the retry state survives a restart.** Add `-Dflaky.failure.percent=100` so `flaky` messages always fail. Stop the consumer with Ctrl+C during a pause, then start it again:

```
Assigned hello-topic-1 at offset 2, restored retry state: attempts=4, next try in 6716ms
```

The consumer continues from attempt 4 and waits out the rest of the backoff. The same happens when another consumer in the group takes over the partition.

### Manage offsets by hand

Stop all consumers in the group first. Use `--dry-run` instead of `--execute` to preview a change.

See the group's committed offsets and lag:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group seek-retry-group
```

Skip a stuck message on partition 1 by setting its offset directly:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group seek-retry-group --topic hello-topic:1 --reset-offsets --to-offset 5 --execute
```

Reprocess everything from the beginning:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group seek-retry-group --topic hello-topic --reset-offsets --to-earliest --execute
```

Reprocess everything since a point in time:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group seek-retry-group --topic hello-topic --reset-offsets --to-datetime 2026-12-17T09:00:00.000 --execute
```

Other options include `--shift-by -10` and `--to-latest`. A manual reset writes offsets without metadata, so any saved retry state is cleared.

### Comparing the two retry approaches

| | Sleep in the poll loop (sample 3) | Seek + pause (sample 4) |
|---|---|---|
| Backoff length | Seconds (limited by `max.poll.interval.ms`) | Minutes or longer |
| Effect on other partitions | All of this consumer's partitions wait | Only the failing partition waits |
| Order per partition | Kept | Kept |
| Retry state after a crash or rebalance | Lost (starts at 1 again) | Restored from commit metadata |
| Complexity | Low | Medium |

## Production notes

- **Delivery is at-least-once.** A message can be processed more than once, for example after a crash between processing and the commit. Make processing idempotent, for example by deduplicating on a business key.
- **The DLQ write is synchronous** and happens before the commit. If the DLQ can't be reached, the consumer rewinds and tries again later instead of losing the message.
- **Committing after every poll** keeps the samples simple. At high throughput, commit on a timer and in `onPartitionsRevoked` instead.
- **Non-blocking retry topics** (`topic.retry-5s → topic.retry-1m → topic.DLQ`) are another option when the main topic must never wait, but they lose order per key.
- **Spring Boot:** `spring-kafka` provides these patterns ready to use, with `DefaultErrorHandler` and `DeadLetterPublishingRecoverer` for retry with a DLQ, and `@RetryableTopic` for retry topics.

## Project layout

```
src/main/java/com/kafka101/
├── basic/          HelloProducer, HelloConsumer, SampleDataProducer
├── multiconsumer/  ConsumerWorker, MultiConsumerDemo
├── retry/          BlockingRetryConsumer, DlqReprocessor
├── seekretry/      SeekRetryConsumer, RetryMetadata
└── common/         KafkaConfig, DlqPublisher, MessageProcessor, exceptions
src/test/java/      unit tests for RetryMetadata and the backoff calculation
docker-compose.yml  single-node Kafka + topic setup
```
