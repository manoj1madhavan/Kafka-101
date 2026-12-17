package com.kafka101.retry;

import com.kafka101.common.DlqPublisher;
import com.kafka101.common.KafkaConfig;
import com.kafka101.common.MessageProcessor;
import com.kafka101.common.NonRetryableException;
import com.kafka101.common.Sleeper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Sample 3: retry in place with exponential backoff, then send to the DLQ.
 * <pre>
 * success                          → commit
 * retryable error                  → sleep and retry (500ms, 1s, 2s), up to MAX_ATTEMPTS
 * non-retryable or out of retries  → write to DLQ → commit
 * DLQ write fails                  → don't commit; rewind and try again
 * </pre>
 * Simple, but the sleep blocks every partition this consumer owns, and the backoff must stay short
 * (see max.poll.records below). For long backoffs use {@link com.kafka101.seekretry.SeekRetryConsumer}.
 */
public class BlockingRetryConsumer {
    static final int MAX_ATTEMPTS = 4;              // 1 first try + 3 retries
    static final long INITIAL_BACKOFF_MS = 500;

    private final KafkaConsumer<String, String> consumer;
    private final DlqPublisher dlq = new DlqPublisher(KafkaConfig.DLQ_TOPIC);
    private final MessageProcessor processor = new MessageProcessor();

    public BlockingRetryConsumer() {
        Properties c = KafkaConfig.consumerProps("retry-group");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Worst case per message is about 3.5s of backoff. 50 messages x 3.5s = 175s, which stays under
        // max.poll.interval.ms (300s by default), so the group won't remove this consumer.
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "50");
        consumer = new KafkaConsumer<>(c);
    }

    public void run() {
        try {
            consumer.subscribe(List.of(KafkaConfig.TOPIC));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

                for (TopicPartition tp : records.partitions()) {
                    List<ConsumerRecord<String, String>> partRecords = records.records(tp);
                    long firstOffset = partRecords.get(0).offset();
                    long nextOffset = firstOffset;          // next offset to commit for this partition

                    try {
                        for (ConsumerRecord<String, String> r : partRecords) {
                            handle(r);                      // processed, or written to the DLQ
                            nextOffset = r.offset() + 1;
                        }
                    } catch (DlqPublisher.DlqPublishException e) {
                        // The DLQ is unreachable. Don't skip the message: rewind so the next poll redelivers it.
                        System.err.printf("DLQ unavailable, rewinding %s to %d: %s%n", tp, nextOffset, e.getCause());
                        consumer.seek(tp, nextOffset);
                        Sleeper.sleep(1000);
                    }

                    if (nextOffset > firstOffset) {
                        consumer.commitSync(Map.of(tp, new OffsetAndMetadata(nextOffset)));
                    }
                }
            }
        } catch (WakeupException e) {
            // shutdown
        } finally {
            consumer.close();
            dlq.close();
            System.out.println("Consumer closed");
        }
    }

    /** Processes one message, retrying with backoff. Sends it to the DLQ if it can't be processed. */
    private void handle(ConsumerRecord<String, String> r) {
        long backoff = INITIAL_BACKOFF_MS;
        for (int attempt = 1; ; attempt++) {
            try {
                processor.process(r);
                return;
            } catch (NonRetryableException e) {
                System.out.printf("  [fail]   non-retryable (p%d off=%d): %s%n", r.partition(), r.offset(), e.getMessage());
                dlq.send(r, e, attempt);
                return;
            } catch (Exception e) {             // RetryableException, or any unexpected error
                if (attempt >= MAX_ATTEMPTS) {
                    System.out.printf("  [fail]   giving up after %d attempts (p%d off=%d): %s%n",
                            attempt, r.partition(), r.offset(), e.getMessage());
                    dlq.send(r, e, attempt);
                    return;
                }
                System.out.printf("  [retry]  attempt %d failed (p%d off=%d), retrying in %dms: %s%n",
                        attempt, r.partition(), r.offset(), backoff, e.getMessage());
                Sleeper.sleep(backoff);
                backoff *= 2;
            }
        }
    }

    public void shutdown() {
        consumer.wakeup();
    }

    public static void main(String[] args) {
        BlockingRetryConsumer app = new BlockingRetryConsumer();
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
