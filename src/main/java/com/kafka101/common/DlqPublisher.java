package com.kafka101.common;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Writes failed messages to the dead-letter topic, keeping the original key, value and headers
 * and adding {@code dlq.*} headers that say where the message came from and why it failed.
 */
public class DlqPublisher implements AutoCloseable {

    public static final String H_ORIGINAL_TOPIC = "dlq.original.topic";
    public static final String H_ORIGINAL_PARTITION = "dlq.original.partition";
    public static final String H_ORIGINAL_OFFSET = "dlq.original.offset";
    public static final String H_EXCEPTION_CLASS = "dlq.exception.class";
    public static final String H_EXCEPTION_MESSAGE = "dlq.exception.message";
    public static final String H_ATTEMPTS = "dlq.attempts";
    public static final String H_FAILED_AT = "dlq.failed.at";

    /** The DLQ write failed. The caller must NOT commit past this message. */
    public static class DlqPublishException extends RuntimeException {
        DlqPublishException(Throwable cause) {
            super(cause);
        }
    }

    private final KafkaProducer<String, String> producer;
    private final String dlqTopic;

    public DlqPublisher(String dlqTopic) {
        this.dlqTopic = dlqTopic;
        this.producer = new KafkaProducer<>(KafkaConfig.producerProps());
    }

    /** Writes the message to the DLQ and waits for the broker to confirm it. */
    public void send(ConsumerRecord<String, String> r, Exception error, int attempts) {
        ProducerRecord<String, String> out = new ProducerRecord<>(dlqTopic, r.key(), r.value());
        r.headers().forEach(h -> out.headers().add(h));
        add(out, H_ORIGINAL_TOPIC, r.topic());
        add(out, H_ORIGINAL_PARTITION, String.valueOf(r.partition()));
        add(out, H_ORIGINAL_OFFSET, String.valueOf(r.offset()));
        add(out, H_EXCEPTION_CLASS, error.getClass().getName());
        add(out, H_EXCEPTION_MESSAGE, String.valueOf(error.getMessage()));
        add(out, H_ATTEMPTS, String.valueOf(attempts));
        add(out, H_FAILED_AT, Instant.now().toString());
        try {
            // Wait for the write: the offset must not be committed until the DLQ has the message.
            RecordMetadata md = producer.send(out).get(10, TimeUnit.SECONDS);
            System.out.printf("  [dlq]    sent to %s p%d off=%d%n", md.topic(), md.partition(), md.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DlqPublishException(e);
        } catch (Exception e) {
            throw new DlqPublishException(e);
        }
    }

    /** Reads a header as UTF-8 text, or returns null if it's missing. */
    public static String header(ConsumerRecord<?, ?> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static void add(ProducerRecord<?, ?> rec, String key, String value) {
        rec.headers().add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        producer.close();
    }
}
