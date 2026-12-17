package com.kafka101.multiconsumer;

import com.kafka101.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;

/**
 * One consumer in a group, run on its own thread.
 * A KafkaConsumer is not thread-safe, so each worker owns its own instance.
 */
public class ConsumerWorker implements Runnable {
    private final String name;
    private final String topic;
    private final KafkaConsumer<String, String> consumer;

    public ConsumerWorker(String name, String groupId, String topic) {
        this.name = name;
        this.topic = topic;

        Properties props = KafkaConfig.consumerProps(groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, name);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // commit manually after processing
        // Moves only the affected partitions during a rebalance, instead of stopping the whole group
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                    if (parts.isEmpty()) return;
                    System.out.printf("[%s] revoked  %s%n", name, parts);
                    consumer.commitSync();   // save progress before the partitions move away
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> parts) {
                    // With the cooperative assignor, 'parts' lists only partitions added in this rebalance
                    // (often empty), so print everything this consumer owns now. Empty means idle (standby).
                    System.out.printf("[%s] owns %s%n", name, sorted(consumer.assignment()));
                }
            });

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    System.out.printf("[%s] p%d off=%d key=%s value=%s%n",
                            name, r.partition(), r.offset(), r.key(), r.value());
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();   // at-least-once: commit only after processing
                }
            }
        } catch (WakeupException e) {
            // expected on shutdown
        } finally {
            consumer.close();
            System.out.printf("[%s] closed%n", name);
        }
    }

    private static List<String> sorted(Collection<TopicPartition> parts) {
        return parts.stream()
                .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .map(TopicPartition::toString)
                .toList();
    }

    /** Stops the worker. wakeup() is the only KafkaConsumer method that is safe to call from another thread. */
    public void shutdown() {
        consumer.wakeup();
    }
}
