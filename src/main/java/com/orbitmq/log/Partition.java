package com.orbitmq.log;

import java.io.*;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Partition {

    private final List<Record> log = new ArrayList<>();
    private long nextOffset = 0;

    private final File logFile;
    private DataOutputStream fileOut;

    public Partition(File logFile) throws IOException {
        this.logFile = logFile;
        loadFromDisk();
        this.fileOut = new DataOutputStream(
                new BufferedOutputStream(new FileOutputStream(logFile, true)) // append mode
        );
    }

    public synchronized long append(byte[] key, byte[] value) {
        long offset = nextOffset++;
        long timestamp = System.currentTimeMillis();
        Record record = new Record(offset, key, value, timestamp);
        log.add(record);

        try {
            writeRecordToDisk(record);
        } catch (IOException e) {
            throw new RuntimeException("Failed to persist record at offset " + offset, e);
        }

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

    public synchronized void close() throws IOException {
        fileOut.close();
    }

    // ---------- Disk I/O ----------

    private void writeRecordToDisk(Record record) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream body = new DataOutputStream(buf);

        body.writeLong(record.offset());
        body.writeLong(record.timestamp());
        body.writeInt(record.key().length);
        body.write(record.key());
        body.writeInt(record.value().length);
        body.write(record.value());

        byte[] bodyBytes = buf.toByteArray();
        fileOut.writeInt(bodyBytes.length);
        fileOut.write(bodyBytes);
        fileOut.flush(); // ensure durability on every append; batching can come later as an optimization
    }

    private void loadFromDisk() throws IOException {
        if (!logFile.exists()) return;

        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(logFile)))) {
            while (in.available() > 0) {
                int bodyLength = in.readInt();
                byte[] body = new byte[bodyLength];
                in.readFully(body);

                DataInputStream bodyIn = new DataInputStream(new ByteArrayInputStream(body));
                long offset = bodyIn.readLong();
                long timestamp = bodyIn.readLong();
                int keyLen = bodyIn.readInt();
                byte[] key = new byte[keyLen];
                bodyIn.readFully(key);
                int valueLen = bodyIn.readInt();
                byte[] value = new byte[valueLen];
                bodyIn.readFully(value);

                log.add(new Record(offset, key, value, timestamp));
                nextOffset = offset + 1;
            }
        }
    }
}