package com.github.maxpesh;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.tools.consumer.OffsetsMessageFormatter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.List.of;
import static java.util.Map.entry;
import static java.util.concurrent.TimeUnit.SECONDS;

public class StandaloneOffsetsConsumer {
    private static final Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();
    private static boolean closing;
    private static KafkaConsumer<String, String> consumer;

    public static void main(String[] args) {
        var mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (consumer != null) {
                consumer.wakeup();
            }
            try {
                mainThread.join();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }));

        var configs = Map.ofEntries(
                entry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, of("localhost:29092", "localhost:39092", "localhost:49092")),
                entry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class),
                entry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class),
                entry(ConsumerConfig.GROUP_ID_CONFIG, "standalone_offsets_consumer"),
                entry(ConsumerConfig.CLIENT_ID_CONFIG, "StandaloneOffsetsConsumer"),
                // provide a consumer with static group membership
                // entry(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "Weather data consumer 1"),
                entry(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1),
                entry(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 52428800), // 50 mebibytes
                entry(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500),
                entry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100),
                entry(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, (int) SECONDS.toMillis(1)),
                entry(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, (int) SECONDS.toMillis(10)),
                entry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) SECONDS.toMillis(120)),
                entry(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) SECONDS.toMillis(45)),
                entry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
                entry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
//                entry(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, SECONDS.toMillis(5)),
                entry(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, List.of(
                        org.apache.kafka.clients.consumer.RoundRobinAssignor.class,
                        org.apache.kafka.clients.consumer.StickyAssignor.class,
                        org.apache.kafka.clients.consumer.RangeAssignor.class,
                        org.apache.kafka.clients.consumer.CooperativeStickyAssignor.class
                ))
        );
        try {
            consumer = new KafkaConsumer<String, String>(configs);
            var partitionInfos = consumer.partitionsFor("__consumer_offsets");
            List<TopicPartition> partitions = new ArrayList<>();
            for (var partitionInfo : partitionInfos) {
                partitions.add(new TopicPartition(partitionInfo.topic(), partitionInfo.partition()));
            }
            consumer.assign(partitions);
            while (!closing) {
                var records = consumer.poll(Duration.ofSeconds(1));
                int count = 0;
                try (var formatter = new OffsetsMessageFormatter()) {
                    for (var record : records) {
                        // Process records
                        if (record.value() != null && record.key() != null) {
                            var valueBytes = record.value().getBytes();
                            var keyBytes = record.key().getBytes();
                            var rawRecord = new ConsumerRecord<byte[], byte[]>(record.topic(), record.partition(), record.offset(), keyBytes, valueBytes);
                            try {
                                formatter.writeTo(rawRecord, System.out);
                                System.out.println();
                            } catch (Exception e) {
                                // ignore
                            }
                        }
                        currentOffsets.put(
                                new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1, "")
                        );
                        if ((++count % 5) == 0) {
                            // if one commit fails, the next commit will serve as a retry.
                            consumer.commitAsync(currentOffsets, null);
                        }
                    }
                }
            }
            try {
                // There is going to be no “next commit”.
                // commitSync() will retry until it succeeds or suffers unrecoverable failure.
                consumer.commitSync();
            } catch (CommitFailedException e) {
                throw new RuntimeException("Commit failed", e);
            } finally {
                consumer.commitSync(currentOffsets);
            }
        } catch (WakeupException e) {
            // ignore for shutdown
        } catch (RuntimeException e) {
            throw new RuntimeException(e);
        } finally {
            consumer.close();
        }
    }
}
