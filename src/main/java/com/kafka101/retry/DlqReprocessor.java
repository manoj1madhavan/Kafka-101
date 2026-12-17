package com.kafka101.retry;

import com.kafka101.common.DlqPublisher;
import com.kafka101.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Reads the DLQ and prints why each message failed, then exits once the DLQ has been read to the end.
 * With the argument {@code replay}, it also sends each message back to its original topic.
 * Use that after fixing the bug or the downstream outage.
 */
public class DlqReprocessor {
    public static void main(String[] args) throws Exception {
        boolean replay = args.length > 0 && args[0].equals("replay");

        Properties c = KafkaConfig.consumerProps("dlq-reprocessor");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(c);
             KafkaProducer<String, String> producer = new KafkaProducer<>(KafkaConfig.producerProps())) {

            consumer.subscribe(List.of(KafkaConfig.DLQ_TOPIC));
            int count = 0;
            int emptyPolls = 0;
            while (emptyPolls < 5) {                      // stop after ~5s with nothing new
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> r : records) {
                    count++;
                    String origTopic = DlqPublisher.header(r, DlqPublisher.H_ORIGINAL_TOPIC);
                    System.out.printf("DLQ off=%d key=%s value=%s%n   from %s p%s off=%s | %s: %s | attempts=%s%n",
                            r.offset(), r.key(), r.value(),
                            origTopic,
                            DlqPublisher.header(r, DlqPublisher.H_ORIGINAL_PARTITION),
                            DlqPublisher.header(r, DlqPublisher.H_ORIGINAL_OFFSET),
                            DlqPublisher.header(r, DlqPublisher.H_EXCEPTION_CLASS),
                            DlqPublisher.header(r, DlqPublisher.H_EXCEPTION_MESSAGE),
                            DlqPublisher.header(r, DlqPublisher.H_ATTEMPTS));

                    if (replay && origTopic != null) {
                        ProducerRecord<String, String> out = new ProducerRecord<>(origTopic, r.key(), r.value());
                        out.headers().add("dlq.replayed", "true".getBytes(StandardCharsets.UTF_8));
                        producer.send(out).get();
                        System.out.println("   [replay] replayed to " + origTopic);
                    }
                }
                consumer.commitSync();
            }
            System.out.printf("Done: %d DLQ message(s) %s%n", count, replay ? "replayed" : "read");
        }
    }
}
