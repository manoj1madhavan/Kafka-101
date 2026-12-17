package com.kafka101.basic;

import com.kafka101.common.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Test data for samples 2-4: 30 messages (or the count given as the first argument) over 6 keys.
 * With the default partitioner and 3 partitions, the keys order-0 ... order-5 land 2 per partition
 * (order-2/3 → p0, order-0/1 → p1, order-4/5 → p2), so every partition gets 10 of the 30 messages.
 * Every 5th message is "bad" (always fails) and every 3rd is "flaky" (fails part of the time);
 * the rest always succeed.
 */
public class SampleDataProducer {
    public static void main(String[] args) {
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 30;

        try (Producer<String, String> producer = new KafkaProducer<>(KafkaConfig.producerProps())) {
            for (int i = 1; i <= count; i++) {
                String key = "order-" + (i % 6);           // same key → same partition → ordered
                String value = (i % 5 == 0) ? "bad message " + i
                             : (i % 3 == 0) ? "flaky message " + i
                             : "Hello World " + i;

                producer.send(new ProducerRecord<>(KafkaConfig.TOPIC, key, value), (md, ex) -> {
                    if (ex != null) {
                        ex.printStackTrace();
                    } else {
                        System.out.printf("Sent key=%s value=%s -> partition %d offset %d%n",
                                key, value, md.partition(), md.offset());
                    }
                });
            }
            producer.flush();
        }
    }
}
