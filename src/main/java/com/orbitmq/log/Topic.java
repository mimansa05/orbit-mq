package com.orbitmq.log;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

public class Topic {
    private final String name;
    private final List<Partition> partitions;

    public Topic(String name, int numPartitions) {
        this.name = name;
        this.partitions = IntStream.range(0, numPartitions)
                .mapToObj(i -> new Partition())
                .toList();
    }

    public Partition partition(int index) {
        return partitions.get(index);
    }

    public int partitionCount() {
        return partitions.size();
    }

    public String name() { return name; }
}