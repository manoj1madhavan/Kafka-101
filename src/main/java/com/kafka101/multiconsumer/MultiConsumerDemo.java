package com.kafka101.multiconsumer;

import com.kafka101.common.KafkaConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Sample 2: several consumers reading one topic.
 * <ul>
 *   <li>group-A has N consumers (first argument, default 3). They split the partitions, so each
 *       message is processed once by the group (load sharing).</li>
 *   <li>group-B has 1 consumer. It gets every message on its own (fan-out).</li>
 * </ul>
 * With more group-A consumers than partitions, the extra ones stay idle.
 */
public class MultiConsumerDemo {
    public static void main(String[] args) throws InterruptedException {
        int groupSize = args.length > 0 ? Integer.parseInt(args[0]) : 3;

        List<ConsumerWorker> workers = new ArrayList<>();
        for (int i = 1; i <= groupSize; i++) {
            workers.add(new ConsumerWorker("groupA-c" + i, "group-A", KafkaConfig.TOPIC));
        }
        workers.add(new ConsumerWorker("groupB-c1", "group-B", KafkaConfig.TOPIC));

        ExecutorService pool = Executors.newFixedThreadPool(workers.size());
        workers.forEach(pool::submit);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down...");
            workers.forEach(ConsumerWorker::shutdown);
            pool.shutdown();
            try {
                pool.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        pool.shutdown();   // accept no new tasks; the workers keep running until they are woken up
        pool.awaitTermination(Long.MAX_VALUE, TimeUnit.DAYS);
    }
}
