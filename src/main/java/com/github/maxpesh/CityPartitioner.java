package com.github.maxpesh;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.utils.Utils;

import java.util.Map;

public class CityPartitioner implements Partitioner {
    private String separatePartitionFor;

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        var numPartitions = cluster.partitionCountForTopic(topic);
        if (!(key instanceof String)) {
            throw new InvalidRecordException("We expect all messages to have city as key");
        }
        String keyStr = (String) key;
        if (keyStr.equals(separatePartitionFor)) {
            return numPartitions - 1; // San Francisco will always go to last partition
        }
        // Other records will get hashed to the rest of the partitions
        return Math.abs(Utils.murmur2(keyBytes)) % (numPartitions - 1);
    }

    @Override
    public void close() {

    }

    @Override
    public void configure(Map<String, ?> map) {
        separatePartitionFor = (String) map.get("separate_partition_for");
    }
}
