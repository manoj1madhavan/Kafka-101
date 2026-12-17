package com.kafka101.basic;

import com.kafka101.common.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Sample 1: sends a few "Hello World" messages. Optional argument: how many to send (default 5). */
public class HelloProducer {
    public static void main(String[] args) {
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 5;

        try (Producer<String, String> producer = new KafkaProducer<>(KafkaConfig.producerProps())) {
            for (int i = 1; i <= count; i++) {
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(KafkaConfig.TOPIC, "key-" + i, "Hello World " + i);

                producer.send(record, (metadata, ex) -> {
                    if (ex != null) {
                        ex.printStackTrace();
                    } else {
                        System.out.printf("Sent to %s-%d @ offset %d%n",
                                metadata.topic(), metadata.partition(), metadata.offset());
                    }
                });
            }
            producer.flush();
        }
    }
}
