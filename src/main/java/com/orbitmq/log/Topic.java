package com.orbitmq.log;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;

public class Topic {
    private final String name;
    private final List<Partition> partitions;

    public Topic(String name, int numPartitions, File dataDir) {
        this.name = name;
        this.partitions = IntStream.range(0, numPartitions)
                .mapToObj(i -> {
                    File partitionFile = new File(dataDir, name + "-partition-" + i + ".log");
                    try {
                        return new Partition(partitionFile);
                    } catch (IOException e) {
                        throw new RuntimeException("Failed to initialize partition " + i + " for topic " + name, e);
                    }
                })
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