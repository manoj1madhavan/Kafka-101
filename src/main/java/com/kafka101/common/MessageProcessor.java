package com.kafka101.common;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Random;

/**
 * Simulated business logic for the retry samples.
 * <ul>
 *   <li>Values starting with {@code bad} always fail with a {@link NonRetryableException}.</li>
 *   <li>Values starting with {@code flaky} fail with a {@link RetryableException} part of the time
 *       (60% by default; set with {@code -Dflaky.failure.percent=N}).</li>
 *   <li>Everything else succeeds.</li>
 * </ul>
 */
public class MessageProcessor {

    private final Random random = new Random();
    private final int flakyFailurePercent = Integer.getInteger("flaky.failure.percent", 60);

    public void process(ConsumerRecord<String, String> r) {
        String v = r.value() == null ? "" : r.value();
        if (v.startsWith("bad")) {
            throw new NonRetryableException("Invalid payload: " + v);
        }
        if (v.startsWith("flaky") && random.nextInt(100) < flakyFailurePercent) {
            throw new RetryableException("Downstream timeout for " + v);
        }
        System.out.printf("  [ok]     processed p%d off=%d key=%s value=%s%n",
                r.partition(), r.offset(), r.key(), v);
    }
}
