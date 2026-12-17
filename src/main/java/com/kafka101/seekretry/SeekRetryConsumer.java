package com.kafka101.seekretry;

import com.kafka101.common.DlqPublisher;
import com.kafka101.common.KafkaConfig;
import com.kafka101.common.MessageProcessor;
import com.kafka101.common.NonRetryableException;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Sample 4: retry through offsets instead of sleeping.
 * <pre>
 * message at offset 42 fails (retryable)
 *   ├─ commit offset 42 (earlier messages are done) + metadata "retry;offset=42;attempts=1;retryAt=..."
 *   ├─ seek(partition, 42)   → the message will be fetched again
 *   ├─ pause(partition)      → no new messages from this partition during the backoff
 *   └─ keep polling          → other partitions keep flowing; the consumer stays in the group
 * backoff ends → resume(partition) → offset 42 redelivered → attempt 2
 * MAX_ATTEMPTS reached → DLQ → commit 43 (retry marker cleared)
 * </pre>
 * The attempt count and the next retry time live in the commit metadata, so after a crash or rebalance
 * the next owner of the partition carries on from there instead of starting again at attempt 1.
 */
public class SeekRetryConsumer {
    static final String GROUP = "seek-retry-group";
    static final int MAX_ATTEMPTS = 5;
    static final long INITIAL_BACKOFF_MS = 1_000;   // 1s, 2s, 4s, 8s, ...
    static final long MAX_BACKOFF_MS = 60_000;
    static final long DLQ_DOWN_PAUSE_MS = 5_000;

    private final KafkaConsumer<String, String> consumer;
    private final DlqPublisher dlq = new DlqPublisher(KafkaConfig.DLQ_TOPIC);
    private final MessageProcessor processor = new MessageProcessor();

    private final Map<TopicPartition, RetryMetadata> retries = new HashMap<>();   // in-progress retries
    private final Map<TopicPartition, Long> resumeAt = new HashMap<>();           // paused partition → resume time

    public SeekRetryConsumer() {
        Properties c = KafkaConfig.consumerProps(GROUP);
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // offsets are committed by this code only
        consumer = new KafkaConsumer<>(c);
    }

    public void run() {
        try {
            consumer.subscribe(List.of(KafkaConfig.TOPIC), new RebalanceHandler());

            while (true) {
                resumeDuePartitions();
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));

                Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
                for (TopicPartition tp : records.partitions()) {
                    toCommit.put(tp, processPartition(tp, records.records(tp)));
                }
                commit(toCommit);
            }
        } catch (WakeupException e) {
            // shutdown
        } finally {
            consumer.close();
            dlq.close();
            System.out.println("Consumer closed");
        }
    }

    /**
     * Processes one partition's batch in order and returns the offset to commit: the next unprocessed offset.
     * If a retry is pending, that's the failed message's offset, with the retry state in the metadata.
     */
    private OffsetAndMetadata processPartition(TopicPartition tp, List<ConsumerRecord<String, String>> recs) {
        long next = recs.get(0).offset();
        try {
            for (ConsumerRecord<String, String> r : recs) {
                try {
                    processor.process(r);
                } catch (NonRetryableException e) {
                    System.out.printf("  [fail]   %s off=%d non-retryable: %s%n", tp, r.offset(), e.getMessage());
                    dlq.send(r, e, attemptsSoFar(tp, r.offset()) + 1);
                } catch (Exception e) {
                    int attempts = attemptsSoFar(tp, r.offset()) + 1;
                    if (attempts >= MAX_ATTEMPTS) {
                        System.out.printf("  [fail]   %s off=%d failed %d times, sending to DLQ%n", tp, r.offset(), attempts);
                        dlq.send(r, e, attempts);
                    } else {
                        RetryMetadata retry = scheduleRetry(tp, r.offset(), attempts, e);
                        // Commit up to the failed message, with its retry state in the commit metadata
                        return new OffsetAndMetadata(r.offset(), retry.encode());
                    }
                }
                // Processed or written to the DLQ: move past it
                retries.remove(tp);
                next = r.offset() + 1;
            }
        } catch (DlqPublisher.DlqPublishException e) {
            // The DLQ is unreachable. Rewind to the message that couldn't be written and pause for a while.
            System.err.printf("  [warn]   DLQ unavailable, rewinding %s to %d: %s%n", tp, next, e.getCause());
            consumer.seek(tp, next);
            pause(tp, System.currentTimeMillis() + DLQ_DOWN_PAUSE_MS);
        }
        return new OffsetAndMetadata(next);   // no metadata, which clears any earlier retry marker
    }

    private RetryMetadata scheduleRetry(TopicPartition tp, long offset, int attempts, Exception e) {
        long backoff = backoffFor(attempts);
        RetryMetadata retry = new RetryMetadata(offset, attempts, System.currentTimeMillis() + backoff);
        retries.put(tp, retry);
        consumer.seek(tp, offset);      // fetch this message again; any later fetched messages are discarded
        pause(tp, retry.retryAt());     // no fetches from this partition until the backoff ends
        System.out.printf("  [retry]  %s off=%d attempt %d/%d failed (%s), pausing %dms%n",
                tp, offset, attempts, MAX_ATTEMPTS, e.getMessage(), backoff);
        return retry;
    }

    /** Exponential backoff after the given number of failed attempts, capped at MAX_BACKOFF_MS. */
    static long backoffFor(int attempts) {
        int shift = Math.min(attempts - 1, 30);     // avoid overflow for large attempt counts
        return Math.min(INITIAL_BACKOFF_MS << shift, MAX_BACKOFF_MS);
    }

    private int attemptsSoFar(TopicPartition tp, long offset) {
        RetryMetadata s = retries.get(tp);
        return (s != null && s.offset() == offset) ? s.attempts() : 0;
    }

    private void pause(TopicPartition tp, long untilEpochMs) {
        consumer.pause(List.of(tp));
        resumeAt.put(tp, untilEpochMs);
    }

    private void resumeDuePartitions() {
        long now = System.currentTimeMillis();
        Iterator<Map.Entry<TopicPartition, Long>> it = resumeAt.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<TopicPartition, Long> e = it.next();
            if (now >= e.getValue()) {
                consumer.resume(List.of(e.getKey()));
                it.remove();
                System.out.printf("  [resume] resumed %s%n", e.getKey());
            }
        }
    }

    private void commit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (offsets.isEmpty()) return;
        try {
            consumer.commitSync(offsets);
        } catch (CommitFailedException e) {
            // Partitions were reassigned before the commit went through. The new owner
            // redelivers these messages (at-least-once), so log it and keep going.
            System.err.println("Commit failed after rebalance: " + e.getMessage());
        }
    }

    /** Keeps the local retry state in step with which partitions this consumer owns. */
    class RebalanceHandler implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> parts) {
            // Offsets are committed synchronously after every poll, so nothing is waiting to be committed.
            // Drop the local state: the new owner restores it from the commit metadata.
            forget(parts);
            if (!parts.isEmpty()) System.out.println("Revoked " + parts);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> parts) {
            // Lost without a clean handover (for example, a session timeout). Committing isn't possible.
            forget(parts);
            System.out.println("Lost " + parts);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> parts) {
            if (parts.isEmpty()) return;
            Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(new HashSet<>(parts));
            long now = System.currentTimeMillis();
            for (TopicPartition tp : parts) {
                OffsetAndMetadata om = committed.get(tp);
                if (om == null) {
                    System.out.printf("Assigned %s (no committed offset, using auto.offset.reset)%n", tp);
                    continue;
                }
                RetryMetadata s = RetryMetadata.decode(om.offset(), om.metadata());
                if (s == null) {
                    System.out.printf("Assigned %s at offset %d%n", tp, om.offset());
                    continue;
                }
                retries.put(tp, s);
                if (s.retryAt() > now) {
                    pause(tp, s.retryAt());     // finish the backoff the previous owner started
                }
                System.out.printf("Assigned %s at offset %d, restored retry state: attempts=%d, next try in %dms%n",
                        tp, om.offset(), s.attempts(), Math.max(0, s.retryAt() - now));
            }
        }

        private void forget(Collection<TopicPartition> parts) {
            parts.forEach(tp -> {
                retries.remove(tp);
                resumeAt.remove(tp);
            });
        }
    }

    public void shutdown() {
        consumer.wakeup();
    }

    public static void main(String[] args) {
        SeekRetryConsumer app = new SeekRetryConsumer();
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            app.shutdown();
            try {
                main.join();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));
        app.run();
    }
}
