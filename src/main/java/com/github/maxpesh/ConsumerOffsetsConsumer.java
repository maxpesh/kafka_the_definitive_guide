package com.github.maxpesh;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.tools.consumer.OffsetsMessageFormatter;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static java.util.List.of;
import static java.util.Map.entry;
import static java.util.concurrent.TimeUnit.SECONDS;

public class ConsumerOffsetsConsumer {
    public static void main(String[] args) {
        var configs = Map.ofEntries(
                entry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, of("localhost:29092", "localhost:39092", "localhost:49092")),
                entry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class),
                entry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class),
                // although you still need to configure group.id to commit offsets,
                // without calling subscribe the consumer won’t join any group
//                entry(ConsumerConfig.GROUP_ID_CONFIG, "consumer_offsets_standalone"),
                entry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        );
        try (var consumer = new KafkaConsumer<String, String>(configs)) {
            var partitionInfos = consumer.partitionsFor("__consumer_offsets");
            List<TopicPartition> partitions = new ArrayList<>();
            if (!partitionInfos.isEmpty()) {

                for (var partitionInfo : partitionInfos) {
                    partitions.add(new TopicPartition(partitionInfo.topic(), partitionInfo.partition()));
                }
                consumer.assign(partitions);
                while (true) {
                    var records = consumer.poll(Duration.ofSeconds(1));
                    try (var formatter = new OffsetsMessageFormatter()) {
                        for (var record : records) {
                            if (record.value() != null && record.key() != null) {
                                var valueBytes = record.value().getBytes();
                                var keyBytes = record.key().getBytes();
                                var rawRecord = new ConsumerRecord<byte[], byte[]>(record.topic(), record.partition(), record.offset(), keyBytes, valueBytes);
                                try {
                                    formatter.writeTo(rawRecord, System.out);
                                    System.out.println();
                                } catch (Exception e) {
                                }
                            }
//                        System.out.println("record.topic() = " + record.topic());
//                        System.out.println("record.partition() = " + record.partition());
//                        System.out.println("record.offset() = " + record.offset());
//                        System.out.println("record.headers() = " + record.headers());
//                        System.out.println("record.key() = " + record.key());
//                        System.out.println("record.value() = " + record.value());
//                        System.out.println();
                        }
                    }
                }
            }
        }
    }
}
