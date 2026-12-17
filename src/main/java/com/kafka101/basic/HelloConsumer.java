package com.kafka101.basic;

import com.kafka101.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.List;

/**
 * Sample 1: reads and prints messages until stopped with Ctrl+C.
 * Offsets are committed automatically (every 5 seconds by default).
 */
public class HelloConsumer {
    public static void main(String[] args) {
        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(KafkaConfig.consumerProps("hello-group"))) {
            consumer.subscribe(List.of(KafkaConfig.TOPIC));

            // Ctrl+C: wakeup() makes poll() throw, so the loop exits and the consumer closes cleanly
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    mainThread.join();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    System.out.printf("Received key=%s value=%s partition=%d offset=%d%n",
                            r.key(), r.value(), r.partition(), r.offset());
                }
            }
        } catch (WakeupException e) {
            // expected on shutdown
        }
        System.out.println("Consumer closed");
    }
}
