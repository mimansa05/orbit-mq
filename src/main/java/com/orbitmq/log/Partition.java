package com.orbitmq.log;

import java.util.ArrayList;
import java.util.List;
import java.util.Collections;

public class Partition {
    private final List<Record> log = new ArrayList<>();
    private long nextOffset = 0;

    public synchronized long append(byte[] key, byte[] value) {
        long offset = nextOffset++;
        log.add(new Record(offset, key, value, System.currentTimeMillis()));
        return offset;
    }

    public synchronized List<Record> readFrom(long startOffset, int maxRecords) {
        if (startOffset >= nextOffset) return Collections.emptyList();
        int fromIndex = (int) startOffset;
        int toIndex = Math.min(log.size(), fromIndex + maxRecords);
        return new ArrayList<>(log.subList(fromIndex, toIndex));
    }

    public synchronized long currentOffset() {
        return nextOffset;
    }
}